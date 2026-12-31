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
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "ExprBatchTestUtils.h"
#include "ExprIndexIntegrationTestUtils.h"
#include "common/FeatureBits.h"
#include "common/FieldData.h"
#include "common/Geometry.h"
#include "common/Types.h"
#include "exec/Driver.h"
#include "exec/ExplainRecorder.h"
#include "exec/Task.h"
#include "exec/expression/ConjunctExpr.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/LikeConjunctExpr.h"
#include "exec/expression/RawExprCacheAdapter.h"
#include "exec/expression/ValueLookupSource.h"
#include "exec/operator/FilterBitsNode.h"
#include "exec/expression/function/FunctionFactory.h"
#include "exec/operator/ElementFilterBitsNode.h"
#include "folly/ScopeGuard.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/synchronization/Baton.h"
#include "gtest/gtest.h"
#include "index/Meta.h"
#include "index/contracts/query/IIndexReaderBase.h"
#include "index/contracts/query/INgramReader.h"
#include "pb/explain.pb.h"
#include "pb/plan.pb.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/PlanImpl.h"
#include "query/PlanNode.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentSealed.h"
#include "segcore/Utils.h"
#include "segcore/indexing/FieldIndexCapability.h"
#include "segcore/segcore_init_c.h"
#include "storage/Util.h"
#include "test_utils/DataGen.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/storage_test_utils.h"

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
               int64_t row_count,
               std::shared_ptr<milvus::exec::ExplainRecorder> explain = nullptr,
               const milvus::query::PlanOptions& plan_options =
                   milvus::query::PlanOptions()) {
    auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                       filter_expr);
    return milvus::test::gen_filter_res(plan.get(),
                                        segment,
                                        row_count,
                                        MAX_TIMESTAMP,
                                        nullptr,
                                        explain,
                                        plan_options);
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
        EXPECT_EQ(pk_only_decision.fallback_reason,
                  exec::DeclineReason::NoIndexOnField);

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

        auto pk_snapshot = pk_seg->CaptureReadSnapshot();
        exec::ValueLookupSource pk_lookup(pk_seg.get(),
                                          nullptr,
                                          pk_fid,
                                          DataType::VARCHAR,
                                          n,
                                          pk_snapshot.get());
        EXPECT_FALSE(pk_lookup.HasReader());
        EXPECT_EQ(pk_lookup.FallbackReason(),
                  exec::DeclineReason::NoIndexOnField);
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

int
ConditionCount(const proto::explain::ExecutionExplain& node) {
    if (node.group().operators_size() == 0) {
        return 0;
    }
    return node.group().operators(0).conditions_size();
}

const proto::explain::ExplainConditionStats&
ConditionAt(const proto::explain::ExecutionExplain& node, int idx) {
    return node.group().operators(0).conditions(idx);
}

std::map<std::string, int64_t>
CountersOf(const proto::explain::ExplainConditionStats& cond) {
    return {
        {"rows_in", cond.rows_in()},
        {"rows_out", cond.rows_out()},
        {"idx_scan", cond.idx_scan()},
        {"raw_scan", cond.raw_scan()},
        {"element_hits", cond.element_hits()},
    };
}

std::map<std::string, std::string>
AttributesOf(const proto::explain::ExplainConditionStats& cond) {
    std::map<std::string, std::string> out;
    if (cond.expr_id() != 0) {
        out["expr_id"] = std::to_string(cond.expr_id());
    }
    if (cond.field_id() != 0) {
        out["field_id"] = std::to_string(cond.field_id());
    }
    if (cond.skipped_segments() > 0) {
        out["skipped"] = "true";
    }
    if (cond.used_size() == 1) {
        const auto& u = cond.used(0);
        if (u.index_id() != 0 || u.family() == "pk") {
            out["index_id"] = std::to_string(u.index_id());
        }
        if (!u.family().empty()) {
            out["family"] = u.family();
        }
        if (!u.path().empty()) {
            out["path"] = u.path();
        }
    }
    if (cond.reasons_size() == 1) {
        out["decline_reason"] = cond.reasons(0).reason();
    }
    return out;
}

// The explain payload answers "what did this filter do, per leaf": which index
// served it, or why the raw column did. One field, one filter, two segments --
// with and without an index -- so the two decision groups can be compared.
TEST(MultiScalarIndexExprTest, ExplainRecordsIndexAndRawDecisions) {
    constexpr int64_t kIndexId = 4201;

    auto schema = std::make_shared<Schema>();
    auto varchar_fid =
        schema->AddDebugField("varchar_field", DataType::VARCHAR);
    auto field_data = milvus::test::expr_index::StringField(kVarCharValues);

    proto::plan::GenericValue equal_value;
    equal_value.set_string_val("prefix_beta");
    auto equal_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::Equal,
        equal_value,
        std::vector<proto::plan::GenericValue>());
    equal_expr->SetExprId(43001);

    // No index: the leaf falls back to the raw column and says why.
    {
        RawFieldFiles files;
        auto segment = CreateSealedSegment(schema);
        segment->LoadFieldData(files.Prepare(varchar_fid, {field_data}));

        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(
            kVarCharValues.size());
        auto result = EvaluateFilter(
            equal_expr, segment.get(), kVarCharValues.size(), explain);
        ExpectHitRows(result, {2, 6}, "Equal \"prefix_beta\" without index");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        EXPECT_EQ(node.group().segments(), 1);
        EXPECT_EQ(node.group().sealed_segments(), 1);
        EXPECT_EQ(node.group().growing_segments(), 0);
        EXPECT_EQ(node.group().rows_total(),
                  static_cast<int64_t>(kVarCharValues.size()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto& group = ConditionAt(node, 0);
        EXPECT_EQ(group.raw_scan_segments(), 1);
        const auto attributes = AttributesOf(group);
        EXPECT_EQ(attributes.at("field_id"), std::to_string(varchar_fid.get()));
        EXPECT_EQ(attributes.at("decline_reason"), "no_index");
        const auto group_counters = CountersOf(group);
        EXPECT_EQ(group_counters.at("rows_in"),
                  static_cast<int64_t>(kVarCharValues.size()));
        EXPECT_EQ(group_counters.at("raw_scan"),
                  static_cast<int64_t>(kVarCharValues.size()))
            << "the raw leaf read every row once";
        EXPECT_EQ(group_counters.at("idx_scan"), 0);
        EXPECT_EQ(group_counters.at("rows_out"), 2);
    }

    // INVERTED serves the leaf: the group names the index and counts its rows.
    {
        RawFieldFiles files;
        auto segment = CreateSealedSegment(schema);
        segment->LoadFieldData(files.Prepare(varchar_fid, {field_data}));
        InstallIndexWithId(*segment,
                           varchar_fid,
                           DataType::VARCHAR,
                           kIndexId,
                           BuildIndex(varchar_fid,
                                      DataType::VARCHAR,
                                      milvus::index::INVERTED_INDEX_TYPE,
                                      {field_data}));

        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(
            kVarCharValues.size());
        auto result = EvaluateFilter(
            equal_expr, segment.get(), kVarCharValues.size(), explain);
        ExpectHitRows(result, {2, 6}, "Equal \"prefix_beta\" over INVERTED");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto& group = ConditionAt(node, 0);
        EXPECT_EQ(group.raw_scan_segments(), 0);
        const auto attributes = AttributesOf(group);
        EXPECT_EQ(attributes.at("index_id"), std::to_string(kIndexId));
        EXPECT_EQ(attributes.find("decline_reason"), attributes.end())
            << "an index leaf declined nothing";
        const auto group_counters = CountersOf(group);
        EXPECT_EQ(group_counters.at("rows_in"),
                  static_cast<int64_t>(kVarCharValues.size()));
        EXPECT_EQ(group_counters.at("idx_scan"),
                  static_cast<int64_t>(kVarCharValues.size()))
            << "the index handled every input row";
        EXPECT_EQ(group_counters.at("raw_scan"), 0)
            << "an exact index leaf reads no raw rows";
        EXPECT_EQ(group_counters.at("rows_out"), 2);
    }
}

// A pattern leaf tries the NGRAM pass first. With two hinted NGRAM indexes on
// one field, the first one may reject the literal (min_gram too long) while the
// second can serve it; the hint's order must not be read as "only the first
// hinted index counts", or the leaf drops a usable index and a strict hint
// fails the query.
TEST(MultiScalarIndexExprTest, HintedSecondNgramServesPattern) {
    constexpr int64_t kLongGramIndexId = 4301;
    constexpr int64_t kShortGramIndexId = 4302;

    auto schema = std::make_shared<Schema>();
    auto varchar_fid =
        schema->AddDebugField("varchar_field", DataType::VARCHAR);
    const std::vector<std::string> values = {
        "abc", "abd", "xab", "zzz", "abcd", "abc"};
    auto field_data = milvus::test::expr_index::StringField(values);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(varchar_fid, {field_data}));
    // min_gram 3 cannot answer a two-character literal; min_gram 2 can.
    InstallIndexWithId(*segment,
                       varchar_fid,
                       DataType::VARCHAR,
                       kLongGramIndexId,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {field_data},
                                  {{milvus::index::MIN_GRAM, 3},
                                   {milvus::index::MAX_GRAM, 4}}));
    InstallIndexWithId(*segment,
                       varchar_fid,
                       DataType::VARCHAR,
                       kShortGramIndexId,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {field_data},
                                  {{milvus::index::MIN_GRAM, 2},
                                   {milvus::index::MAX_GRAM, 3}}));

    proto::plan::GenericValue prefix_value;
    prefix_value.set_string_val("ab");
    auto like_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::PrefixMatch,
        prefix_value,
        std::vector<proto::plan::GenericValue>());

    milvus::query::PlanOptions options;
    options.index_hints = {{varchar_fid.get(), kLongGramIndexId},
                           {varchar_fid.get(), kShortGramIndexId}};
    options.index_hint_strict = true;

    auto explain =
        std::make_shared<milvus::exec::ExplainRecorder>(values.size());
    ColumnVectorPtr result;
    ASSERT_NO_THROW(
        result = EvaluateFilter(
            like_expr, segment.get(), values.size(), explain, options))
        << "the second hinted ngram index can serve the literal";

    ExpectHitRows(
        result, {0, 1, 4, 5}, "LIKE 'ab%' over two hinted ngram indexes");

    proto::explain::ExecutionExplain node;
    ASSERT_TRUE(node.ParseFromString(explain->Finish()));
    ASSERT_EQ(ConditionCount(node), 1);
    const auto attributes = AttributesOf(ConditionAt(node, 0));
    ASSERT_TRUE(attributes.count("index_id") == 1)
        << "the leaf served the pattern from an index";
    EXPECT_EQ(attributes.at("index_id"), std::to_string(kShortGramIndexId))
        << "the index that can handle a two-character literal must serve it";
}

// A conjunction evaluates its right leaf only on the rows the left leaf left
// alive. The right leaf's group must report the rows it really processed, not
// one batch per batch of the whole filter.
TEST(MultiScalarIndexExprTest, ExplainSkipsShortCircuitedLeaf) {
    auto schema = std::make_shared<Schema>();
    auto left_fid = schema->AddDebugField("left_varchar", DataType::VARCHAR);
    auto right_fid = schema->AddDebugField("right_varchar", DataType::VARCHAR);
    auto field_data = milvus::test::expr_index::StringField(kVarCharValues);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(left_fid, {field_data}));
    segment->LoadFieldData(files.Prepare(right_fid, {field_data}));

    // The left leaf matches nothing, so the right leaf has no row to evaluate.
    proto::plan::GenericValue never_value;
    never_value.set_string_val("no-such-prefix");
    auto left = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(left_fid, DataType::VARCHAR),
        proto::plan::OpType::PrefixMatch,
        never_value,
        std::vector<proto::plan::GenericValue>());
    left->SetExprId(45001);
    proto::plan::GenericValue prefix_value;
    prefix_value.set_string_val("prefix");
    auto right = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(right_fid, DataType::VARCHAR),
        proto::plan::OpType::PrefixMatch,
        prefix_value,
        std::vector<proto::plan::GenericValue>());
    right->SetExprId(45002);
    auto both = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, left, right);

    auto explain =
        std::make_shared<milvus::exec::ExplainRecorder>(kVarCharValues.size());
    auto result =
        EvaluateFilter(both, segment.get(), kVarCharValues.size(), explain);
    ExpectHitRows(result, {}, "AND that matches nothing");

    proto::explain::ExecutionExplain node;
    ASSERT_TRUE(node.ParseFromString(explain->Finish()));
    ASSERT_EQ(ConditionCount(node), 2);
    bool saw_left = false;
    bool saw_right = false;
    for (int i = 0; i < ConditionCount(node); ++i) {
        const auto attributes = AttributesOf(ConditionAt(node, i));
        const auto counters = CountersOf(ConditionAt(node, i));
        if (attributes.at("field_id") == std::to_string(left_fid.get())) {
            saw_left = true;
            EXPECT_EQ(attributes.count("skipped"), 0u);
            EXPECT_EQ(counters.at("rows_in"),
                      static_cast<int64_t>(kVarCharValues.size()))
                << "the left leaf evaluated every row";
            EXPECT_EQ(counters.at("raw_scan"),
                      static_cast<int64_t>(kVarCharValues.size()));
            EXPECT_EQ(counters.at("rows_out"), 0);
        } else {
            EXPECT_EQ(attributes.at("field_id"),
                      std::to_string(right_fid.get()));
            saw_right = true;
            EXPECT_EQ(attributes.at("skipped"), "true");
            EXPECT_EQ(counters.at("rows_in"), 0)
                << "the right leaf was handed no row to evaluate";
            EXPECT_EQ(counters.at("raw_scan"), 0);
            EXPECT_EQ(counters.at("rows_out"), 0);
        }
    }
    EXPECT_TRUE(saw_left && saw_right);
}

// A hint is scoped to the JSON path it names. With an NGRAM index on j/a and
// another on j/b, hinting the j/a index (even in strict mode) must not steer the
// j/b leaf away from its own index: the two-pass NGRAM/PatternMatch logic has to
// apply the same path check the selector does.
TEST(MultiScalarIndexExprTest, HintOnOneJsonPathKeepsOtherPathNgram) {
    constexpr int64_t kPathAIndexId = 4401;
    constexpr int64_t kPathBIndexId = 4402;

    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json_field", DataType::JSON);
    std::vector<std::string> rows = {
        R"({"a": "zzzabc", "b": "abcde"})",
        R"({"a": "abc", "b": "zzz"})",
        R"({"a": "q", "b": "xabcx"})",
        R"({"a": "abcabc", "b": "abc"})",
    };
    auto field_data = milvus::test::expr_index::JsonField(rows);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(json_fid, {field_data}));
    InstallIndexWithId(*segment,
                       json_fid,
                       DataType::JSON,
                       kPathAIndexId,
                       BuildIndex(json_fid,
                                  DataType::JSON,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {field_data},
                                  {{JSON_PATH, "/a"},
                                   {JSON_CAST_TYPE, "VARCHAR"},
                                   {milvus::index::MIN_GRAM, 2},
                                   {milvus::index::MAX_GRAM, 4}}),
                       {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "VARCHAR"}});
    InstallIndexWithId(*segment,
                       json_fid,
                       DataType::JSON,
                       kPathBIndexId,
                       BuildIndex(json_fid,
                                  DataType::JSON,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {field_data},
                                  {{JSON_PATH, "/b"},
                                   {JSON_CAST_TYPE, "VARCHAR"},
                                   {milvus::index::MIN_GRAM, 2},
                                   {milvus::index::MAX_GRAM, 4}}),
                       {{JSON_PATH, "/b"}, {JSON_CAST_TYPE, "VARCHAR"}});

    proto::plan::GenericValue inner_value;
    inner_value.set_string_val("abc");
    auto expr_b = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"b"}),
        proto::plan::OpType::InnerMatch,
        inner_value,
        std::vector<proto::plan::GenericValue>());

    // The hint names the j/a index, in strict mode, and must neither fail the
    // query nor stop the j/b index from serving its own path.
    milvus::query::PlanOptions options;
    options.index_hints = {
        {.field_id = json_fid.get(), .index_id = kPathAIndexId}};
    options.index_hint_strict = true;

    auto explain = std::make_shared<milvus::exec::ExplainRecorder>(rows.size());
    auto result =
        EvaluateFilter(expr_b, segment.get(), rows.size(), explain, options);
    ExpectHitRows(result, {0, 2, 3}, "JSON j[\"b\"] like \"%abc%\"");
    EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
        expr_b, segment.get(), rows.size()))
        << "the j/b ngram index must still serve its own path";

    proto::explain::ExecutionExplain node;
    ASSERT_TRUE(node.ParseFromString(explain->Finish()));
    ASSERT_EQ(ConditionCount(node), 1);
    const auto attributes = AttributesOf(ConditionAt(node, 0));
    const auto selected = attributes.find("index_id");
    ASSERT_NE(selected, attributes.end())
        << "the j/b ngram index must serve its own path";
    EXPECT_EQ(selected->second, std::to_string(kPathBIndexId));
}

// Two leaves on the same field can make the same decision. The plan assigns
// them different expr_ids, and the explain must keep them apart: the proxy folds
// decisions by expr_id to rebuild each condition, so merging them here would
// lose which leaf scanned what.
TEST(MultiScalarIndexExprTest, ExplainKeepsLeavesWithSameDecisionApart) {
    auto schema = std::make_shared<Schema>();
    auto int_fid = schema->AddDebugField("int64_field", DataType::INT64);

    std::vector<int64_t> values = {10, 20, 30, 40, 40, 50, 60, 70, 80, 90};
    auto int_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    int_field->FillFieldData(values.data(), values.size());

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(int_fid, {int_field}));
    InstallIndexWithId(*segment,
                       int_fid,
                       DataType::INT64,
                       7101,
                       BuildIndex(int_fid,
                                  DataType::INT64,
                                  milvus::index::ASCENDING_SORT,
                                  {int_field}));

    auto lower = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(int_fid, DataType::INT64),
        proto::plan::OpType::GreaterThan,
        Int64Literal(20),
        std::vector<proto::plan::GenericValue>());
    lower->SetExprId(71001);
    auto upper = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(int_fid, DataType::INT64),
        proto::plan::OpType::LessThan,
        Int64Literal(60),
        std::vector<proto::plan::GenericValue>());
    upper->SetExprId(71002);
    auto both = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, lower, upper);

    auto explain =
        std::make_shared<milvus::exec::ExplainRecorder>(values.size());
    auto result = EvaluateFilter(both, segment.get(), values.size(), explain);
    ExpectHitRows(result, {2, 3, 4, 5}, "int64 in (20, 60)");

    proto::explain::ExecutionExplain node;
    ASSERT_TRUE(node.ParseFromString(explain->Finish()));
    ASSERT_EQ(ConditionCount(node), 2)
        << "each expr_id keeps its own filter group";
    EXPECT_EQ(AttributesOf(ConditionAt(node, 0)).at("expr_id"), "71001");
    EXPECT_EQ(AttributesOf(ConditionAt(node, 1)).at("expr_id"), "71002");
    for (int i = 0; i < ConditionCount(node); ++i) {
        const auto attributes = AttributesOf(ConditionAt(node, i));
        EXPECT_EQ(attributes.at("field_id"), std::to_string(int_fid.get()));
        EXPECT_EQ(attributes.at("family"), "sort");
    }
}

// Non-exact NGRAM LIKE leaves still fuse into PhyLikeConjunctExpr when explain
// is active, reporting honest two-stage Phase 1 idx_scan and Phase 2 refinement
// rows_in / raw_scan / rows_out per leaf.
TEST(MultiScalarIndexExprTest, ExplainFusedNonExactNgramLikes) {
    constexpr int64_t kNgramIndexId = 7201;

    auto schema = std::make_shared<Schema>();
    auto varchar_fid =
        schema->AddDebugField("varchar_field", DataType::VARCHAR);
    const std::vector<std::string> values = {
        /* 0 */ "11abcd22wxyz33",
        /* 1 */ "11abczbcd22wxyz33",
        /* 2 */ "11abcd22wxyaxyz33",
        /* 3 */ "11abcd22none33",
        /* 4 */ "11none22wxyz33",
        /* 5 */ "none",
    };
    auto field_data = milvus::test::expr_index::StringField(values);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(varchar_fid, {field_data}));
    InstallIndexWithId(*segment,
                       varchar_fid,
                       DataType::VARCHAR,
                       kNgramIndexId,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {field_data},
                                  {{milvus::index::MIN_GRAM, 2},
                                   {milvus::index::MAX_GRAM, 3}}));

    proto::plan::GenericValue v1;
    v1.set_string_val("abcd");
    auto like1 = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::InnerMatch,
        v1,
        std::vector<proto::plan::GenericValue>());
    like1->SetExprId(72001);

    proto::plan::GenericValue v2;
    v2.set_string_val("wxyz");
    auto like2 = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::InnerMatch,
        v2,
        std::vector<proto::plan::GenericValue>());
    like2->SetExprId(72002);

    auto both = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, like1, like2);

    auto explain =
        std::make_shared<milvus::exec::ExplainRecorder>(values.size());
    auto result = EvaluateFilter(both, segment.get(), values.size(), explain);
    ExpectHitRows(result, {0}, "fused non-exact LIKE AND");

    proto::explain::ExecutionExplain node;
    ASSERT_TRUE(node.ParseFromString(explain->Finish()));
    ASSERT_EQ(ConditionCount(node), 2);

    std::map<std::string, const proto::explain::ExplainConditionStats*> by_id;
    for (int i = 0; i < ConditionCount(node); ++i) {
        const auto& child = ConditionAt(node, i);
        by_id[AttributesOf(child).at("expr_id")] = &child;
    }
    ASSERT_EQ(by_id.count("72001"), 1);
    ASSERT_EQ(by_id.count("72002"), 1);

    const auto attrs1 = AttributesOf(*by_id.at("72001"));
    const auto ctrs1 = CountersOf(*by_id.at("72001"));
    EXPECT_EQ(by_id.at("72001")->raw_scan_segments(), 0);
    EXPECT_EQ(attrs1.at("family"), "ngram");
    EXPECT_EQ(attrs1.at("index_id"), std::to_string(kNgramIndexId));
    EXPECT_EQ(ctrs1.at("rows_in"), 3);
    EXPECT_EQ(ctrs1.at("idx_scan"), 6);
    EXPECT_EQ(ctrs1.at("raw_scan"), 3);
    EXPECT_LE(ctrs1.at("raw_scan"), ctrs1.at("rows_in"));
    EXPECT_EQ(ctrs1.at("rows_out"), 2);

    const auto attrs2 = AttributesOf(*by_id.at("72002"));
    const auto ctrs2 = CountersOf(*by_id.at("72002"));
    EXPECT_EQ(by_id.at("72002")->raw_scan_segments(), 0);
    EXPECT_EQ(attrs2.at("family"), "ngram");
    EXPECT_EQ(attrs2.at("index_id"), std::to_string(kNgramIndexId));
    EXPECT_EQ(ctrs2.at("rows_in"), 2);
    EXPECT_EQ(ctrs2.at("idx_scan"), 4);
    EXPECT_EQ(ctrs2.at("raw_scan"), 2);
    EXPECT_LE(ctrs2.at("raw_scan"), ctrs2.at("rows_in"));
    EXPECT_EQ(ctrs2.at("rows_out"), 1);

    // When the first LIKE's Phase 2 rejects every candidate (e.g. "abczbcd" vs
    // "abcd_miss"), neither leaf may report positive hits or inverted rows_in.
    proto::plan::GenericValue miss_v1;
    miss_v1.set_string_val("abcz");
    auto only_row1 = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::InnerMatch,
        miss_v1,
        std::vector<proto::plan::GenericValue>());
    // "abcd" passes Phase 1 on row 1 ("abczbcd" has "abc"+"bcd") and fails Phase 2!
    auto zero_both = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, like1, only_row1);
    only_row1->SetExprId(72003);
    auto zero_explain =
        std::make_shared<milvus::exec::ExplainRecorder>(values.size());
    auto zero_res =
        EvaluateFilter(zero_both, segment.get(), values.size(), zero_explain);
    ExpectHitRows(zero_res, {}, "fused LIKE where Phase 2 rejects all");
    proto::explain::ExecutionExplain zero_node;
    ASSERT_TRUE(zero_node.ParseFromString(zero_explain->Finish()));
    ASSERT_EQ(ConditionCount(zero_node), 2);
    std::map<std::string, const proto::explain::ExplainConditionStats*> z_by_id;
    for (int i = 0; i < ConditionCount(zero_node); ++i) {
        const auto& child = ConditionAt(zero_node, i);
        z_by_id[AttributesOf(child).at("expr_id")] = &child;
    }
    EXPECT_EQ(CountersOf(*z_by_id.at("72001")).at("rows_out"), 0);
    EXPECT_EQ(CountersOf(*z_by_id.at("72003")).at("rows_in"), 0);
    EXPECT_EQ(CountersOf(*z_by_id.at("72003")).at("rows_out"), 0);
    EXPECT_GT(CountersOf(*z_by_id.at("72003")).at("idx_scan"), 0);
    EXPECT_EQ(CountersOf(*z_by_id.at("72003")).at("raw_scan"), 0);
    EXPECT_EQ(z_by_id.at("72003")->skipped_segments(), 0);
    EXPECT_EQ(AttributesOf(*z_by_id.at("72003")).at("family"), "ngram");
}

// GIS coarse/refine split-fusion preserves every original GIS leaf's expr_id
// and attributes both R-Tree and raw paths (including refinement false
// positives) without emitting spurious internal nodes.
TEST(MultiScalarIndexExprTest, ExplainGISSplitFusionIndexedAndRaw) {
    struct LocalGISSplitFusionGuard {
        bool saved;
        LocalGISSplitFusionGuard()
            : saved(SegcoreConfig::default_config()
                        .get_enable_gis_split_fusion()) {
            SegcoreConfig::default_config().set_enable_gis_split_fusion(true);
        }
        ~LocalGISSplitFusionGuard() {
            SegcoreConfig::default_config().set_enable_gis_split_fusion(saved);
        }
    } split_guard;

    auto schema = std::make_shared<Schema>();
    auto int_fid = schema->AddDebugField("int64_field", DataType::INT64);
    auto geo_fid = schema->AddDebugField("geo", DataType::GEOMETRY);

    const std::vector<int64_t> int_vals = {10, 20, 30, 40, 50, 60};
    auto int_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    int_field->FillFieldData(int_vals.data(), int_vals.size());

    auto make_wkb = [](const char* wkt) {
        return Geometry(GetThreadLocalGEOSContext(), wkt).to_wkb_string();
    };
    const std::vector<std::string> wkbs = {
        /* 0: inside box & inside diagonal triangle */ make_wkb("POINT(8 2)"),
        /* 1: inside coarse MBR of triangle, outside triangle */
        make_wkb("POINT(2 8)"),
        /* 2: inside first box only */ make_wkb("POINT(-3 -3)"),
        /* 3: inside both, rejected by int64 < 40 */ make_wkb("POINT(7 1)"),
        /* 4: outside */ make_wkb("POINT(50 50)"),
        /* 5: outside */ make_wkb("POINT(-50 -50)"),
    };
    auto geo_field =
        storage::CreateFieldData(DataType::GEOMETRY, DataType::NONE, false);
    geo_field->FillFieldData(wkbs.data(), wkbs.size());

    auto int_lt = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(int_fid, DataType::INT64),
        proto::plan::OpType::LessThan,
        Int64Literal(40),
        std::vector<proto::plan::GenericValue>());
    int_lt->SetExprId(73001);

    auto gis_1 = std::make_shared<expr::GISFunctionFilterExpr>(
        expr::ColumnInfo(geo_fid, DataType::GEOMETRY),
        proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
        "POLYGON((0 0, 10 0, 10 10, 0 0))");
    gis_1->SetExprId(73002);

    auto gis_2 = std::make_shared<expr::GISFunctionFilterExpr>(
        expr::ColumnInfo(geo_fid, DataType::GEOMETRY),
        proto::plan::GISFunctionFilterExpr_GISOp_Within,
        "POLYGON((-10 -10, 20 -10, 20 20, -10 20, -10 -10))");
    gis_2->SetExprId(73003);

    auto inner = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, int_lt, gis_1);
    auto all = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, inner, gis_2);

    // Case A: raw geometry column (no R-Tree).
    {
        RawFieldFiles files;
        auto segment = CreateSealedSegment(schema);
        segment->LoadFieldData(files.Prepare(int_fid, {int_field}));
        segment->LoadFieldData(files.Prepare(geo_fid, {geo_field}));

        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(wkbs.size());
        auto result = EvaluateFilter(all, segment.get(), wkbs.size(), explain);
        ExpectHitRows(result, {0}, "GIS split-fusion without R-Tree");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 3);

        std::map<std::string, const proto::explain::ExplainConditionStats*>
            by_id;
        for (int i = 0; i < ConditionCount(node); ++i) {
            const auto& child = ConditionAt(node, i);
            by_id[AttributesOf(child).at("expr_id")] = &child;
        }
        ASSERT_EQ(by_id.count("73001"), 1);
        ASSERT_EQ(by_id.count("73002"), 1);
        ASSERT_EQ(by_id.count("73003"), 1);

        EXPECT_EQ(CountersOf(*by_id.at("73001")).at("rows_out"), 3);

        const auto g1_attrs = AttributesOf(*by_id.at("73002"));
        const auto g1_ctrs = CountersOf(*by_id.at("73002"));
        EXPECT_EQ(g1_attrs.at("decline_reason"), "no_index");
        EXPECT_EQ(g1_ctrs.at("rows_in"), 3);
        EXPECT_EQ(g1_ctrs.at("raw_scan"), 3);
        EXPECT_EQ(g1_ctrs.at("rows_out"), 1);

        const auto g2_attrs = AttributesOf(*by_id.at("73003"));
        const auto g2_ctrs = CountersOf(*by_id.at("73003"));
        EXPECT_EQ(g2_attrs.at("decline_reason"), "no_index");
        EXPECT_EQ(g2_ctrs.at("rows_in"), 1);
        EXPECT_EQ(g2_ctrs.at("raw_scan"), 1);
        EXPECT_EQ(g2_ctrs.at("rows_out"), 1);
    }

    // Case B: with R-Tree index installed.
    {
        constexpr int64_t kRTreeIndexId = 7310;
        RawFieldFiles files;
        auto segment = CreateSealedSegment(schema);
        segment->LoadFieldData(files.Prepare(int_fid, {int_field}));
        segment->LoadFieldData(files.Prepare(geo_fid, {geo_field}));
        InstallIndexWithId(*segment,
                           geo_fid,
                           DataType::GEOMETRY,
                           kRTreeIndexId,
                           BuildIndex(geo_fid,
                                      DataType::GEOMETRY,
                                      milvus::index::RTREE_INDEX_TYPE,
                                      {geo_field}));

        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(wkbs.size());
        auto result = EvaluateFilter(all, segment.get(), wkbs.size(), explain);
        ExpectHitRows(result, {0}, "GIS split-fusion with R-Tree");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 3);

        std::map<std::string, const proto::explain::ExplainConditionStats*>
            by_id;
        for (int i = 0; i < ConditionCount(node); ++i) {
            const auto& child = ConditionAt(node, i);
            by_id[AttributesOf(child).at("expr_id")] = &child;
        }
        ASSERT_EQ(by_id.count("73001"), 1);
        ASSERT_EQ(by_id.count("73002"), 1);
        ASSERT_EQ(by_id.count("73003"), 1);

        const auto g1_attrs = AttributesOf(*by_id.at("73002"));
        const auto g1_ctrs = CountersOf(*by_id.at("73002"));
        EXPECT_EQ(by_id.at("73002")->raw_scan_segments(), 0);
        EXPECT_EQ(g1_attrs.at("index_id"), std::to_string(kRTreeIndexId));
        EXPECT_EQ(g1_attrs.at("family"), "rtree");
        EXPECT_EQ(g1_ctrs.at("rows_in"), 2);
        EXPECT_EQ(g1_ctrs.at("idx_scan"), 6);
        // Candidates after coarse + scalar filter for {0,1} intersecting triangle MBR: rows 0 & 1.
        EXPECT_EQ(g1_ctrs.at("raw_scan"), 2);
        EXPECT_LE(g1_ctrs.at("raw_scan"), g1_ctrs.at("rows_in"));
        EXPECT_EQ(g1_ctrs.at("rows_out"), 1);

        const auto g2_attrs = AttributesOf(*by_id.at("73003"));
        const auto g2_ctrs = CountersOf(*by_id.at("73003"));
        EXPECT_EQ(by_id.at("73003")->raw_scan_segments(), 0);
        EXPECT_EQ(g2_attrs.at("index_id"), std::to_string(kRTreeIndexId));
        EXPECT_EQ(g2_attrs.at("family"), "rtree");
        EXPECT_EQ(g2_ctrs.at("rows_in"), 1);
        EXPECT_EQ(g2_ctrs.at("idx_scan"), 6);
        // Only row 0 survived g1 exact refinement when g2 ran.
        EXPECT_EQ(g2_ctrs.at("raw_scan"), 1);
        EXPECT_LE(g2_ctrs.at("raw_scan"), g2_ctrs.at("rows_in"));
        EXPECT_EQ(g2_ctrs.at("rows_out"), 1);
    }

    // Case C1: POINT(2 8) falls inside both MBRs, outside gis_1 triangle.
    // Refine short-circuits at gis_1, and neither predicate may keep coarse
    // false positives in rows_out (nor may gis_2 report rows_in > gis_1.rows_out).
    {
        constexpr int64_t kRTreeIndexId = 7311;
        const std::vector<std::string> c1_wkbs = {
            make_wkb("POINT(2 8)"),
            make_wkb("POINT(50 50)"),
        };
        auto c1_geo =
            storage::CreateFieldData(DataType::GEOMETRY, DataType::NONE, false);
        c1_geo->FillFieldData(c1_wkbs.data(), c1_wkbs.size());

        RawFieldFiles files;
        auto segment = CreateSealedSegment(schema);
        segment->LoadFieldData(files.Prepare(geo_fid, {c1_geo}));
        InstallIndexWithId(*segment,
                           geo_fid,
                           DataType::GEOMETRY,
                           kRTreeIndexId,
                           BuildIndex(geo_fid,
                                      DataType::GEOMETRY,
                                      milvus::index::RTREE_INDEX_TYPE,
                                      {c1_geo}));

        auto c1_expr = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, gis_1, gis_2);
        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(c1_wkbs.size());
        auto result =
            EvaluateFilter(c1_expr, segment.get(), c1_wkbs.size(), explain);
        ExpectHitRows(result, {}, "GIS C1: zero exact hits inside both MBRs");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 2);
        std::map<std::string, const proto::explain::ExplainConditionStats*>
            c1_by_id;
        for (int i = 0; i < ConditionCount(node); ++i) {
            const auto& child = ConditionAt(node, i);
            c1_by_id[AttributesOf(child).at("expr_id")] = &child;
            EXPECT_EQ(CountersOf(child).at("rows_out"), 0);
        }
        EXPECT_EQ(CountersOf(*c1_by_id.at("73002")).at("rows_in"), 1);
        EXPECT_EQ(CountersOf(*c1_by_id.at("73002")).at("idx_scan"), 2);
        EXPECT_EQ(CountersOf(*c1_by_id.at("73002")).at("raw_scan"), 1);
        EXPECT_EQ(CountersOf(*c1_by_id.at("73003")).at("rows_in"), 0);
        EXPECT_EQ(CountersOf(*c1_by_id.at("73003")).at("idx_scan"), 2);
        EXPECT_EQ(CountersOf(*c1_by_id.at("73003")).at("raw_scan"), 0);
        EXPECT_EQ(c1_by_id.at("73003")->skipped_segments(), 0);
        EXPECT_EQ(AttributesOf(*c1_by_id.at("73003")).at("family"), "rtree");
    }

    // Case C2: gis_1 triangle MBR covers both {POINT(8 2), POINT(2 8)},
    // whereas a tight gis_2 box covers only POINT(8 2). POINT(2 8) is pruned by
    // gis_2's coarse MBR before refinement, so gis_1 must still report exact
    // rows_out=1 rather than coarse=2, and gis_tight receives rows_in=1.
    {
        constexpr int64_t kRTreeIndexId = 7312;
        const std::vector<std::string> c2_wkbs = {
            make_wkb("POINT(8 2)"),
            make_wkb("POINT(2 8)"),
        };
        auto c2_geo =
            storage::CreateFieldData(DataType::GEOMETRY, DataType::NONE, false);
        c2_geo->FillFieldData(c2_wkbs.data(), c2_wkbs.size());

        RawFieldFiles files;
        auto segment = CreateSealedSegment(schema);
        segment->LoadFieldData(files.Prepare(geo_fid, {c2_geo}));
        InstallIndexWithId(*segment,
                           geo_fid,
                           DataType::GEOMETRY,
                           kRTreeIndexId,
                           BuildIndex(geo_fid,
                                      DataType::GEOMETRY,
                                      milvus::index::RTREE_INDEX_TYPE,
                                      {c2_geo}));

        auto gis_tight = std::make_shared<expr::GISFunctionFilterExpr>(
            expr::ColumnInfo(geo_fid, DataType::GEOMETRY),
            proto::plan::GISFunctionFilterExpr_GISOp_Within,
            "POLYGON((5 0, 10 0, 10 5, 5 5, 5 0))");
        gis_tight->SetExprId(73004);
        auto c2_expr = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, gis_1, gis_tight);

        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(c2_wkbs.size());
        auto result =
            EvaluateFilter(c2_expr, segment.get(), c2_wkbs.size(), explain);
        ExpectHitRows(result, {0}, "GIS C2: sibling coarse prunes false MBR");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 2);
        std::map<std::string, const proto::explain::ExplainConditionStats*>
            by_id;
        for (int i = 0; i < ConditionCount(node); ++i) {
            const auto& child = ConditionAt(node, i);
            by_id[AttributesOf(child).at("expr_id")] = &child;
        }
        const auto g1_ctrs = CountersOf(*by_id.at("73002"));
        const auto gt_ctrs = CountersOf(*by_id.at("73004"));
        EXPECT_EQ(g1_ctrs.at("rows_in"), 1);
        EXPECT_EQ(g1_ctrs.at("idx_scan"), 2);
        EXPECT_EQ(g1_ctrs.at("raw_scan"), 1);
        EXPECT_EQ(g1_ctrs.at("rows_out"), 1);
        EXPECT_EQ(gt_ctrs.at("rows_in"), 1);
        EXPECT_EQ(gt_ctrs.at("idx_scan"), 2);
        EXPECT_EQ(gt_ctrs.at("raw_scan"), 1);
        EXPECT_EQ(gt_ctrs.at("rows_out"), 1);

        // Case C3a (top-level OR, not split-fused): gis_2 OR gis_1 on
        // {POINT(8 2), POINT(2 8)}. Without an AND parent, SplitFuseGISConjunct
        // leaves this as a regular OR conjunction; gis_2 satisfies 100% of rows
        // and short-circuits gis_1 before any R-Tree or Refine runs.
        auto or_expr = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::Or, gis_2, gis_1);
        auto or_explain =
            std::make_shared<milvus::exec::ExplainRecorder>(c2_wkbs.size());
        auto or_res =
            EvaluateFilter(or_expr, segment.get(), c2_wkbs.size(), or_explain);
        ExpectHitRows(or_res, {0, 1}, "GIS C3a: plain OR short-circuits");
        proto::explain::ExecutionExplain or_node;
        ASSERT_TRUE(or_node.ParseFromString(or_explain->Finish()));
        ASSERT_EQ(ConditionCount(or_node), 2);
        std::map<std::string, const proto::explain::ExplainConditionStats*>
            or_by_id;
        for (int i = 0; i < ConditionCount(or_node); ++i) {
            const auto& child = ConditionAt(or_node, i);
            or_by_id[AttributesOf(child).at("expr_id")] = &child;
        }
        EXPECT_EQ(CountersOf(*or_by_id.at("73003")).at("rows_in"), 2);
        EXPECT_EQ(CountersOf(*or_by_id.at("73003")).at("rows_out"), 2);
        EXPECT_EQ(CountersOf(*or_by_id.at("73002")).at("rows_in"), 0);
        EXPECT_EQ(CountersOf(*or_by_id.at("73002")).at("rows_out"), 0);
        EXPECT_EQ(or_by_id.at("73002")->skipped_segments(), 1);

        // Case C3b (OR child under AND, split-fused): int_lt AND (gis_2 OR gis_1).
        // SplitFuseGISConjunct hoists (gis_2 OR gis_1) into Coarse + Refine, so
        // gis_1 physically executes R-Tree Coarse (skipped_segments == 0,
        // idx_scan > 0, raw_scan == 0) even though gis_2 short-circuits Refine.
        const std::vector<int64_t> c3_ints = {10, 20};
        auto c3_int_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        c3_int_field->FillFieldData(c3_ints.data(), c3_ints.size());
        segment->LoadFieldData(files.Prepare(int_fid, {c3_int_field}));

        auto fused_or_expr = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, int_lt, or_expr);
        auto fused_or_explain =
            std::make_shared<milvus::exec::ExplainRecorder>(c2_wkbs.size());
        auto fused_or_res = EvaluateFilter(
            fused_or_expr, segment.get(), c2_wkbs.size(), fused_or_explain);
        ExpectHitRows(
            fused_or_res, {0, 1}, "GIS C3b: split-fused OR under AND");
        proto::explain::ExecutionExplain fused_or_node;
        ASSERT_TRUE(fused_or_node.ParseFromString(fused_or_explain->Finish()));
        ASSERT_EQ(ConditionCount(fused_or_node), 3);
        std::map<std::string, const proto::explain::ExplainConditionStats*>
            fo_by_id;
        for (int i = 0; i < ConditionCount(fused_or_node); ++i) {
            const auto& child = ConditionAt(fused_or_node, i);
            fo_by_id[AttributesOf(child).at("expr_id")] = &child;
        }
        EXPECT_EQ(CountersOf(*fo_by_id.at("73003")).at("rows_in"), 2);
        EXPECT_EQ(CountersOf(*fo_by_id.at("73003")).at("rows_out"), 2);
        EXPECT_EQ(CountersOf(*fo_by_id.at("73002")).at("rows_in"), 0);
        EXPECT_EQ(CountersOf(*fo_by_id.at("73002")).at("rows_out"), 0);
        EXPECT_GT(CountersOf(*fo_by_id.at("73002")).at("idx_scan"), 0);
        EXPECT_EQ(CountersOf(*fo_by_id.at("73002")).at("raw_scan"), 0);
        EXPECT_EQ(fo_by_id.at("73002")->skipped_segments(), 0);
        EXPECT_EQ(AttributesOf(*fo_by_id.at("73002")).at("family"), "rtree");
    }
}

// ReorderConjunctExpr puts numeric predicates ahead of varchar predicates;
// per-leaf rows_in -> rows_out directly reflects the reordered funnel.
TEST(MultiScalarIndexExprTest, ExplainRowsInFunnelReflectsOptimizerReorder) {
    auto schema = std::make_shared<Schema>();
    auto varchar_fid =
        schema->AddDebugField("varchar_field", DataType::VARCHAR);
    auto int_fid = schema->AddDebugField("int64_field", DataType::INT64);

    auto str_field = milvus::test::expr_index::StringField(kVarCharValues);
    auto int_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    int_field->FillFieldData(kInt64Values.data(), kInt64Values.size());

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(varchar_fid, {str_field}));
    segment->LoadFieldData(files.Prepare(int_fid, {int_field}));

    proto::plan::GenericValue beta_val;
    beta_val.set_string_val("prefix_beta");
    auto str_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::Equal,
        beta_val,
        std::vector<proto::plan::GenericValue>());
    str_eq->SetExprId(74001);  // AST first, executed second

    auto int_gt = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(int_fid, DataType::INT64),
        proto::plan::OpType::GreaterThan,
        Int64Literal(20),
        std::vector<proto::plan::GenericValue>());
    int_gt->SetExprId(74002);  // AST second, executed first

    auto both = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, str_eq, int_gt);

    auto explain =
        std::make_shared<milvus::exec::ExplainRecorder>(kVarCharValues.size());
    auto result =
        EvaluateFilter(both, segment.get(), kVarCharValues.size(), explain);
    ExpectHitRows(result, {2, 6}, "varchar == 'prefix_beta' AND int64 > 20");

    proto::explain::ExecutionExplain node;
    ASSERT_TRUE(node.ParseFromString(explain->Finish()));
    ASSERT_EQ(ConditionCount(node), 2);

    std::map<std::string, std::map<std::string, int64_t>> by_id;
    for (int i = 0; i < ConditionCount(node); ++i) {
        const auto& cond = ConditionAt(node, i);
        by_id[AttributesOf(cond).at("expr_id")] = CountersOf(cond);
    }
    EXPECT_EQ(by_id.at("74002").at("rows_in"),
              static_cast<int64_t>(kVarCharValues.size()));
    EXPECT_LT(by_id.at("74001").at("rows_in"), by_id.at("74002").at("rows_in"));
    EXPECT_EQ(by_id.at("74001").at("rows_in"),
              by_id.at("74002").at("rows_out"));
    EXPECT_EQ(by_id.at("74001").at("rows_out"), 2);
}

// PhyCallExpr (e.g. empty(varchar)) records a raw decision and counts so it
// survives ExplainRecorder::Finish() both standalone and in an AND.
TEST(MultiScalarIndexExprTest, ExplainCallExprSurvivesSerialization) {
    auto schema = std::make_shared<Schema>();
    auto varchar_fid =
        schema->AddDebugField("varchar_field", DataType::VARCHAR);
    auto int_fid = schema->AddDebugField("int64_field", DataType::INT64);

    const std::vector<std::string> str_vals = {
        "", "a", "", "b", "c", "d", "e", "f", "g", "h"};
    auto str_field = milvus::test::expr_index::StringField(str_vals);
    auto int_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    int_field->FillFieldData(kInt64Values.data(), kInt64Values.size());

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(varchar_fid, {str_field}));
    segment->LoadFieldData(files.Prepare(int_fid, {int_field}));

    auto& factory = milvus::exec::expression::FunctionFactory::Instance();
    factory.Initialize();
    auto empty_fn = factory.GetFilterFunction(
        milvus::exec::expression::FilterFunctionRegisterKey{
            "empty", {DataType::VARCHAR}});
    ASSERT_NE(empty_fn, nullptr);

    auto col_expr = std::make_shared<expr::ColumnExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR));
    auto call_expr = std::make_shared<expr::CallExpr>(
        "empty", std::vector<expr::TypedExprPtr>{col_expr}, empty_fn);
    call_expr->SetExprId(75001);

    // Standalone CallExpr.
    {
        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(str_vals.size());
        auto result =
            EvaluateFilter(call_expr, segment.get(), str_vals.size(), explain);
        ExpectHitRows(result, {0, 2}, "standalone empty(varchar)");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto attrs = AttributesOf(ConditionAt(node, 0));
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(attrs.at("expr_id"), "75001");
        EXPECT_EQ(attrs.at("field_id"), std::to_string(varchar_fid.get()));
        EXPECT_EQ(attrs.at("decline_reason"), "no_index");
        EXPECT_EQ(ctrs.at("rows_in"), 10);
        EXPECT_EQ(ctrs.at("raw_scan"), 10);
        EXPECT_EQ(ctrs.at("idx_scan"), 0);
        EXPECT_EQ(ctrs.at("rows_out"), 2);
    }

    // Combined under AND: int64 < 30 matches rows {0, 1}.
    {
        auto int_lt = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(int_fid, DataType::INT64),
            proto::plan::OpType::LessThan,
            Int64Literal(30),
            std::vector<proto::plan::GenericValue>());
        int_lt->SetExprId(75002);
        auto both = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, call_expr, int_lt);

        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(str_vals.size());
        auto result =
            EvaluateFilter(both, segment.get(), str_vals.size(), explain);
        ExpectHitRows(result, {0}, "int64 < 30 AND empty(varchar)");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 2);
        std::map<std::string, const proto::explain::ExplainConditionStats*>
            by_id;
        for (int i = 0; i < ConditionCount(node); ++i) {
            const auto& child = ConditionAt(node, i);
            by_id[AttributesOf(child).at("expr_id")] = &child;
        }
        ASSERT_EQ(by_id.count("75001"), 1);
        const auto call_ctrs = CountersOf(*by_id.at("75001"));
        EXPECT_EQ(call_ctrs.at("rows_in"), 2);
        EXPECT_EQ(call_ctrs.at("raw_scan"), 10);
        EXPECT_EQ(call_ctrs.at("rows_out"), 1);
    }

    // Indexed CallExpr via IScalarValueReader (MARISA): reports index decision
    // with idx_scan=rows_in and raw_scan=0.
    {
        constexpr int64_t kMarisaIndexId = 75010;
        RawFieldFiles indexed_files;
        auto indexed_segment = CreateSealedSegment(schema);
        indexed_segment->LoadFieldData(
            indexed_files.Prepare(varchar_fid, {str_field}));
        InstallIndexWithId(*indexed_segment,
                           varchar_fid,
                           DataType::VARCHAR,
                           kMarisaIndexId,
                           BuildIndex(varchar_fid,
                                      DataType::VARCHAR,
                                      milvus::index::MARISA_TRIE,
                                      {str_field}));

        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(str_vals.size());
        auto result = EvaluateFilter(
            call_expr, indexed_segment.get(), str_vals.size(), explain);
        ExpectHitRows(result, {0, 2}, "indexed empty(varchar) via MARISA");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto attrs = AttributesOf(ConditionAt(node, 0));
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(attrs.at("expr_id"), "75001");
        EXPECT_EQ(attrs.at("field_id"), std::to_string(varchar_fid.get()));
        EXPECT_EQ(attrs.at("index_id"), std::to_string(kMarisaIndexId));
        EXPECT_EQ(attrs.at("family"), "marisa");
        EXPECT_EQ(attrs.find("decline_reason"), attrs.end());
        EXPECT_EQ(ctrs.at("rows_in"), 10);
        EXPECT_EQ(ctrs.at("idx_scan"), 10);
        EXPECT_EQ(ctrs.at("raw_scan"), 0);
        EXPECT_EQ(ctrs.at("rows_out"), 2);
    }
}

// Offset-input raw evaluation via Take / chunk fallback must credit raw_scan,
// and must not falsely credit PkIndex or bypassed ScalarIndex with idx_scan.
TEST(MultiScalarIndexExprTest, ExplainOffsetInputTakeRecordsRawScan) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk_field", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto int_fid = schema->AddDebugField("int64_field", DataType::INT64);
    auto pk_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    pk_field->FillFieldData(kInt64Values.data(), kInt64Values.size());
    auto int_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    int_field->FillFieldData(kInt64Values.data(), kInt64Values.size());

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
    segment->LoadFieldData(files.Prepare(int_fid, {int_field}));

    auto int_gt = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(int_fid, DataType::INT64),
        proto::plan::OpType::GreaterThan,
        Int64Literal(20),
        std::vector<proto::plan::GenericValue>());
    int_gt->SetExprId(76001);

    // Offsets {0(10), 2(30), 4(40), 6(60)}: 3 hits.
    FixedVector<int32_t> offsets = {0, 2, 4, 6};
    {
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, int_gt);
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(
            kInt64Values.size());
        auto result = milvus::test::gen_filter_res(plan.get(),
                                                   segment.get(),
                                                   kInt64Values.size(),
                                                   MAX_TIMESTAMP,
                                                   &offsets,
                                                   explain);
        ExpectHitRows(result, {1, 2, 3}, "offset input unindexed int64 > 20");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto attrs = AttributesOf(ConditionAt(node, 0));
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(attrs.at("expr_id"), "76001");
        EXPECT_EQ(attrs.at("decline_reason"), "no_index");
        EXPECT_EQ(ctrs.at("rows_in"), 4);
        EXPECT_EQ(ctrs.at("idx_scan"), 0);
        EXPECT_EQ(ctrs.at("raw_scan"), 4);
        EXPECT_EQ(ctrs.at("rows_out"), 3);
    }

    // PK range under offset input bypasses PkIndex and scans raw data: idx_scan
    // must be 0, never double-counted with raw_scan.
    {
        auto pk_gt = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(pk_fid, DataType::INT64),
            proto::plan::OpType::GreaterThan,
            Int64Literal(20),
            std::vector<proto::plan::GenericValue>());
        pk_gt->SetExprId(76002);
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, pk_gt);
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(
            kInt64Values.size());
        auto result = milvus::test::gen_filter_res(plan.get(),
                                                   segment.get(),
                                                   kInt64Values.size(),
                                                   MAX_TIMESTAMP,
                                                   &offsets,
                                                   explain);
        ExpectHitRows(result, {1, 2, 3}, "offset input pk > 20");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto attrs = AttributesOf(ConditionAt(node, 0));
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(attrs.at("expr_id"), "76002");
        EXPECT_EQ(attrs.find("family"), attrs.end());
        EXPECT_EQ(attrs.at("decline_reason"), "unusable");
        EXPECT_EQ(ctrs.at("rows_in"), 4);
        EXPECT_EQ(ctrs.at("idx_scan"), 0);
        EXPECT_EQ(ctrs.at("raw_scan"), 4);
        EXPECT_EQ(ctrs.at("rows_out"), 3);
    }

    // ScalarIndex (INVERTED) with raw data still present also bypasses the
    // index under offset input.
    {
        InstallIndexWithId(*segment,
                           int_fid,
                           DataType::INT64,
                           76010,
                           BuildIndex(int_fid,
                                      DataType::INT64,
                                      milvus::index::INVERTED_INDEX_TYPE,
                                      {int_field}));
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, int_gt);
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(
            kInt64Values.size());
        auto result = milvus::test::gen_filter_res(plan.get(),
                                                   segment.get(),
                                                   kInt64Values.size(),
                                                   MAX_TIMESTAMP,
                                                   &offsets,
                                                   explain);
        ExpectHitRows(result, {1, 2, 3}, "offset input inverted int64 > 20");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto attrs = AttributesOf(ConditionAt(node, 0));
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(attrs.at("expr_id"), "76001");
        EXPECT_EQ(attrs.find("index_id"), attrs.end());
        EXPECT_EQ(attrs.at("decline_reason"), "unusable");
        EXPECT_EQ(ctrs.at("rows_in"), 4);
        EXPECT_EQ(ctrs.at("idx_scan"), 0);
        EXPECT_EQ(ctrs.at("raw_scan"), 4);
        EXPECT_EQ(ctrs.at("rows_out"), 3);
    }
}

// IS [NOT] NULL on a non-nullable field short-circuits from schema metadata in
// PreCheckNullable, so neither idx_scan nor raw_scan is credited.
TEST(MultiScalarIndexExprTest, ExplainNonNullableIsNotNullSkipsIndexCredit) {
    auto schema = std::make_shared<Schema>();
    auto varchar_fid =
        schema->AddDebugField("varchar_field", DataType::VARCHAR);
    auto str_field = milvus::test::expr_index::StringField(kVarCharValues);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(varchar_fid, {str_field}));
    InstallIndexWithId(*segment,
                       varchar_fid,
                       DataType::VARCHAR,
                       78010,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {str_field}));

    auto not_null = std::make_shared<expr::NullExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::NullExpr_NullOp_IsNotNull);
    not_null->SetExprId(78001);

    auto explain =
        std::make_shared<milvus::exec::ExplainRecorder>(kVarCharValues.size());
    auto result =
        EvaluateFilter(not_null, segment.get(), kVarCharValues.size(), explain);
    ExpectHitRows(result,
                  {0, 1, 2, 3, 4, 5, 6, 7, 8, 9},
                  "non-nullable varchar IS NOT NULL");

    proto::explain::ExecutionExplain node;
    ASSERT_TRUE(node.ParseFromString(explain->Finish()));
    ASSERT_EQ(ConditionCount(node), 1);
    EXPECT_EQ(ConditionAt(node, 0).raw_scan_segments(), 0);
    const auto attrs = AttributesOf(ConditionAt(node, 0));
    const auto ctrs = CountersOf(ConditionAt(node, 0));
    EXPECT_EQ(attrs.at("expr_id"), "78001");
    EXPECT_EQ(attrs.find("index_id"), attrs.end());
    EXPECT_EQ(attrs.at("decline_reason"), "not_nullable");
    EXPECT_EQ(ctrs.at("rows_in"), 10);
    EXPECT_EQ(ctrs.at("idx_scan"), 0);
    EXPECT_EQ(ctrs.at("raw_scan"), 0);
    EXPECT_EQ(ctrs.at("rows_out"), 10);
}

// A single leaf inside MatchExpr is evaluated directly without a parent
// conjunction; PhyMatchFilterExpr must attribute its element-domain counts.
TEST(MultiScalarIndexExprTest, ExplainMatchAnySingleLeafCreditsElementCounts) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto sub_int_fid = schema->AddDebugArrayField(
        "struct_array[sub_int]", DataType::INT32, true);

    constexpr int64_t row_count = 3;
    auto insert_data = std::make_unique<InsertRecordProto>();
    std::vector<int64_t> ids = {0, 1, 2};
    auto id_array =
        CreateDataArrayFrom(ids.data(), nullptr, row_count, (*schema)[pk_fid]);
    insert_data->mutable_fields_data()->AddAllocated(id_array.release());

    auto* sub_field = insert_data->add_fields_data();
    sub_field->set_field_id(sub_int_fid.get());
    sub_field->set_field_name("struct_array[sub_int]");
    sub_field->set_type(proto::schema::DataType::Array);
    auto* array_data = sub_field->mutable_scalars()->mutable_array_data();
    array_data->set_element_type(proto::schema::DataType::Int32);
    for (int64_t r = 0; r < row_count; ++r) {
        sub_field->mutable_scalars()->add_valid_data(true);
    }
    auto append_row = [array_data](std::initializer_list<int32_t> values) {
        auto* row = array_data->add_data();
        for (auto v : values) {
            row->mutable_int_data()->add_data(v);
        }
    };
    append_row({1, 2});
    append_row({9001});
    append_row({5});
    insert_data->set_num_rows(row_count);

    GeneratedData generated;
    generated.schema_ = schema;
    generated.raw_ = insert_data.release();
    generated.row_ids_ = {0, 1, 2};
    generated.timestamps_ = {0, 1, 2};
    auto segment = CreateSealedWithFieldDataLoaded(schema, generated);

    expr::ColumnInfo sub_col(
        sub_int_fid, DataType::INT32, DataType::INT32, {}, true);
    sub_col.element_level_ = true;
    auto sub_ge = std::make_shared<expr::UnaryRangeFilterExpr>(
        sub_col,
        proto::plan::OpType::GreaterEqual,
        Int64Literal(9000),
        std::vector<proto::plan::GenericValue>());
    sub_ge->SetExprId(77001);

    auto match_expr = std::make_shared<expr::MatchExpr>(
        "struct_array", expr::MatchType::MatchAny, 0, sub_ge);

    auto explain = std::make_shared<milvus::exec::ExplainRecorder>(row_count);
    auto result = EvaluateFilter(match_expr, segment.get(), row_count, explain);
    ExpectHitRows(result, {1}, "match_any(struct_array, $[sub_int] >= 9000)");

    proto::explain::ExecutionExplain node;
    ASSERT_TRUE(node.ParseFromString(explain->Finish()));
    ASSERT_EQ(ConditionCount(node), 1);
    const auto attrs = AttributesOf(ConditionAt(node, 0));
    const auto ctrs = CountersOf(ConditionAt(node, 0));
    EXPECT_EQ(attrs.at("expr_id"), "77001");
    EXPECT_EQ(attrs.at("field_id"), std::to_string(sub_int_fid.get()));
    EXPECT_EQ(ctrs.at("rows_in"), 4);
    EXPECT_EQ(ctrs.at("idx_scan"), 0);
    EXPECT_EQ(ctrs.at("raw_scan"), 4);
    EXPECT_EQ(ctrs.at("rows_out"), 1);
}

TEST(MultiScalarIndexExprTest, ExplainNotOperandRespectsCandidateMask) {
    auto schema = std::make_shared<Schema>();
    auto a_fid = schema->AddDebugField("a", DataType::INT64);
    auto b_fid = schema->AddDebugField("b", DataType::INT64);

    // Row 0 has a==1, b==4; rows 1..9 have a==2, b==2.
    std::vector<int64_t> a_vals(10, 2);
    a_vals[0] = 1;
    std::vector<int64_t> b_vals(10, 2);
    b_vals[0] = 4;

    auto a_field = std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    a_field->FillFieldData(a_vals.data(), a_vals.size());
    auto b_field = std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    b_field->FillFieldData(b_vals.data(), b_vals.size());

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(a_fid, {a_field}));
    segment->LoadFieldData(files.Prepare(b_fid, {b_field}));
    InstallIndexWithId(
        *segment,
        b_fid,
        DataType::INT64,
        78001,
        BuildIndex(
            b_fid, DataType::INT64, milvus::index::ASCENDING_SORT, {b_field}));

    auto a_eq_1 = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(a_fid, DataType::INT64),
        proto::plan::OpType::Equal,
        Int64Literal(1),
        std::vector<proto::plan::GenericValue>());
    a_eq_1->SetExprId(78101);

    auto b_in_2_3 = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(b_fid, DataType::INT64),
        std::vector<proto::plan::GenericValue>{Int64Literal(2),
                                               Int64Literal(3)});
    b_in_2_3->SetExprId(78102);

    auto not_b = std::make_shared<expr::LogicalUnaryExpr>(
        expr::LogicalUnaryExpr::OpType::LogicalNot, b_in_2_3);
    auto conj = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, a_eq_1, not_b);

    auto explain = std::make_shared<milvus::exec::ExplainRecorder>(10);
    auto result = EvaluateFilter(conj, segment.get(), 10, explain);
    ExpectHitRows(result, {0}, "a == 1 AND NOT (b IN [2, 3])");

    proto::explain::ExecutionExplain node;
    ASSERT_TRUE(node.ParseFromString(explain->Finish()));
    ASSERT_EQ(ConditionCount(node), 2);

    bool found_b = false;
    for (int i = 0; i < ConditionCount(node); ++i) {
        const auto attrs = AttributesOf(ConditionAt(node, i));
        const auto ctrs = CountersOf(ConditionAt(node, i));
        if (attrs.at("expr_id") == "78102") {
            found_b = true;
            EXPECT_EQ(ctrs.at("rows_in"), 1);
            EXPECT_EQ(ctrs.at("idx_scan"), 1);
            EXPECT_EQ(ctrs.at("raw_scan"), 0);
            EXPECT_EQ(ctrs.at("rows_out"), 0);
        }
    }
    EXPECT_TRUE(found_b);
}

TEST(MultiScalarIndexExprTest, ExplainNullableIsNullRecordsRawScan) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto opt_fid = schema->AddDebugField("opt", DataType::INT64, true);

    constexpr int64_t row_count = 6;
    std::vector<int64_t> ids = {0, 1, 2, 3, 4, 5};
    std::vector<int64_t> vals = {10, 20, 30, 40, 50, 60};
    bool valids[row_count] = {true, false, true, false, true, true};

    auto insert_data = std::make_unique<InsertRecordProto>();
    auto id_arr =
        CreateDataArrayFrom(ids.data(), nullptr, row_count, (*schema)[pk_fid]);
    insert_data->mutable_fields_data()->AddAllocated(id_arr.release());
    auto opt_arr =
        CreateDataArrayFrom(vals.data(), valids, row_count, (*schema)[opt_fid]);
    insert_data->mutable_fields_data()->AddAllocated(opt_arr.release());
    insert_data->set_num_rows(row_count);

    GeneratedData generated;
    generated.schema_ = schema;
    generated.raw_ = insert_data.release();
    generated.row_ids_ = {0, 1, 2, 3, 4, 5};
    generated.timestamps_ = {0, 1, 2, 3, 4, 5};
    auto segment = CreateSealedWithFieldDataLoaded(schema, generated);

    auto is_null = std::make_shared<expr::NullExpr>(
        expr::ColumnInfo(opt_fid, DataType::INT64, {}, true),
        proto::plan::NullExpr_NullOp_IsNull);
    is_null->SetExprId(78201);

    {
        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res = EvaluateFilter(is_null, segment.get(), row_count, explain);
        ExpectHitRows(res, {1, 3}, "nullable opt IS NULL");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto attrs = AttributesOf(ConditionAt(node, 0));
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(attrs.at("expr_id"), "78201");
        EXPECT_EQ(attrs.at("decline_reason"), "no_index");
        EXPECT_EQ(ctrs.at("rows_in"), row_count);
        EXPECT_EQ(ctrs.at("idx_scan"), 0);
        EXPECT_EQ(ctrs.at("raw_scan"), row_count);
        EXPECT_EQ(ctrs.at("rows_out"), 2);
    }

    // Offset-input validity check must also record raw_scan.
    {
        FixedVector<int32_t> offsets = {0, 1, 3, 5};
        auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           is_null);
        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res = milvus::test::gen_filter_res(plan.get(),
                                                segment.get(),
                                                row_count,
                                                MAX_TIMESTAMP,
                                                &offsets,
                                                explain);
        ExpectHitRows(res, {1, 2}, "nullable opt IS NULL by offsets");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(ctrs.at("rows_in"), 4);
        EXPECT_EQ(ctrs.at("idx_scan"), 0);
        EXPECT_EQ(ctrs.at("raw_scan"), 4);
        EXPECT_EQ(ctrs.at("rows_out"), 2);
    }
}

TEST(MultiScalarIndexExprTest,
     ExplainEntityTTLCollectionHidesInternalPredicates) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto ttl_fid = schema->AddDebugField("ttl_ts", DataType::TIMESTAMPTZ, true);
    schema->set_ttl_field_id(ttl_fid);
    auto val_fid = schema->AddDebugField("val", DataType::INT64);

    constexpr int64_t row_count = 4;
    // query_ts = (1000ULL << 18) => physical time 1,000,000 us.
    constexpr uint64_t query_ts = 1000ULL << 18;
    std::vector<int64_t> ids = {0, 1, 2, 3};
    std::vector<int64_t> ttls = {500000, 1500000, 2000000, 500000};
    bool ttl_valids[row_count] = {true, true, true, false};
    std::vector<int64_t> vals = {1, 1, 2, 1};

    auto insert_data = std::make_unique<InsertRecordProto>();
    insert_data->mutable_fields_data()->AddAllocated(
        CreateDataArrayFrom(ids.data(), nullptr, row_count, (*schema)[pk_fid])
            .release());
    insert_data->mutable_fields_data()->AddAllocated(
        CreateDataArrayFrom(
            ttls.data(), ttl_valids, row_count, (*schema)[ttl_fid])
            .release());
    insert_data->mutable_fields_data()->AddAllocated(
        CreateDataArrayFrom(vals.data(), nullptr, row_count, (*schema)[val_fid])
            .release());
    insert_data->set_num_rows(row_count);

    GeneratedData generated;
    generated.schema_ = schema;
    generated.raw_ = insert_data.release();
    generated.row_ids_ = {0, 1, 2, 3};
    generated.timestamps_ = {0, 1, 2, 3};
    auto segment = CreateSealedWithFieldDataLoaded(schema, generated);

    auto eval_on_sealed =
        [&](const expr::TypedExprPtr& filter_expr,
            std::shared_ptr<milvus::exec::ExplainRecorder> explain) {
            std::vector<milvus::expr::TypedExprPtr> filters{filter_expr};
            auto query_context = std::make_shared<milvus::exec::QueryContext>(
                DEAFULT_QUERY_ID, segment.get(), row_count, query_ts);
            query_context->set_read_schema(schema);
            query_context->set_read_snapshot(segment->CaptureReadSnapshot());
            query_context->set_explain(explain);
            milvus::exec::ExecContext exec_context(query_context.get());
            exec_context.set_explain(explain);
            milvus::exec::ExprSet exprs(
                filters, &exec_context, /*null_rejecting=*/true);
            std::vector<VectorPtr> results;
            milvus::exec::EvalCtx eval_ctx(&exec_context);
            exprs.Eval(0, 1, true, eval_ctx, results);
            return milvus::test::GetColumnVectorForTest(results[0]);
        };

    // 1. Unfiltered search on a TTL collection uses an untagged AlwaysTrueExpr:
    // TTL still filters expired row 0, and explain emits zero phantom groups.
    {
        auto always_true = std::make_shared<expr::AlwaysTrueExpr>();
        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res = eval_on_sealed(always_true, explain);
        ExpectHitRows(res, {1, 2, 3}, "unfiltered TTL collection");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        EXPECT_EQ(ConditionCount(node), 0);
    }

    // 2. Filtered search (val == 1) emits only the user leaf (78301), never
    // phantom field_<ttl_fid> groups.
    {
        auto val_eq_1 = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            Int64Literal(1),
            std::vector<proto::plan::GenericValue>());
        val_eq_1->SetExprId(78301);

        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res = eval_on_sealed(val_eq_1, explain);
        ExpectHitRows(res, {1, 3}, "val == 1 on TTL collection");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto attrs = AttributesOf(ConditionAt(node, 0));
        EXPECT_EQ(attrs.at("expr_id"), "78301");
        EXPECT_EQ(attrs.at("field_id"), std::to_string(val_fid.get()));
    }

    // 3. Top-level AND conjunction (id >= 0 AND val == 1) appends the TTL
    // filter into the existing PhyConjunctFilterExpr without emitting TTL
    // leaves.
    {
        auto id_ge_0 = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(pk_fid, DataType::INT64),
            proto::plan::OpType::GreaterEqual,
            Int64Literal(0),
            std::vector<proto::plan::GenericValue>());
        id_ge_0->SetExprId(78302);
        auto val_eq_1 = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            Int64Literal(1),
            std::vector<proto::plan::GenericValue>());
        val_eq_1->SetExprId(78303);
        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, id_ge_0, val_eq_1);

        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res = eval_on_sealed(conj, explain);
        ExpectHitRows(res, {1, 3}, "id >= 0 AND val == 1 on TTL collection");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 2);
        std::map<std::string, std::map<std::string, std::string>> by_id;
        for (int i = 0; i < ConditionCount(node); ++i) {
            auto attrs = AttributesOf(ConditionAt(node, i));
            by_id[attrs.at("expr_id")] = std::move(attrs);
        }
        ASSERT_EQ(by_id.count("78302"), 1u);
        ASSERT_EQ(by_id.count("78303"), 1u);
    }
}

TEST(MultiScalarIndexExprTest,
     ExplainTwoColumnCallAndShortCircuitedCompareLeaves) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto name_fid = schema->AddDebugField("name", DataType::VARCHAR);
    auto pfx_fid = schema->AddDebugField("pfx", DataType::VARCHAR);

    const std::vector<int64_t> ids = {0, 1, 2, 3};
    const std::vector<std::string> names = {
        "alpha_one", "beta_two", "alpha_three", "gamma"};
    const std::vector<std::string> pfxs = {"alpha", "alpha", "beta", "gamma"};
    const int64_t row_count = static_cast<int64_t>(ids.size());

    auto id_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    id_field->FillFieldData(ids.data(), row_count);
    auto name_field = milvus::test::expr_index::StringField(names);
    auto pfx_field = milvus::test::expr_index::StringField(pfxs);

    constexpr int64_t kNameMarisaIndexId = 78401;
    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(pk_fid, {id_field}));
    segment->LoadFieldData(files.Prepare(name_fid, {name_field}));
    segment->LoadFieldData(files.Prepare(pfx_fid, {pfx_field}));
    InstallIndexWithId(*segment,
                       name_fid,
                       DataType::VARCHAR,
                       kNameMarisaIndexId,
                       BuildIndex(name_fid,
                                  DataType::VARCHAR,
                                  milvus::index::MARISA_TRIE,
                                  {name_field}));

    // 1. Two-column CallExpr starts_with(name, pfx): name uses MARISA_TRIE
    // (raw_scan=0) and pfx falls back to raw scan (raw_scan=4).
    {
        auto& factory = milvus::exec::expression::FunctionFactory::Instance();
        factory.Initialize();
        auto starts_with_fn = factory.GetFilterFunction(
            milvus::exec::expression::FilterFunctionRegisterKey{
                "starts_with", {DataType::VARCHAR, DataType::VARCHAR}});
        ASSERT_NE(starts_with_fn, nullptr);

        auto name_col = std::make_shared<expr::ColumnExpr>(
            expr::ColumnInfo(name_fid, DataType::VARCHAR));
        auto pfx_col = std::make_shared<expr::ColumnExpr>(
            expr::ColumnInfo(pfx_fid, DataType::VARCHAR));
        auto call_expr = std::make_shared<expr::CallExpr>(
            "starts_with",
            std::vector<expr::TypedExprPtr>{name_col, pfx_col},
            starts_with_fn);
        call_expr->SetExprId(78410);

        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res = EvaluateFilter(call_expr, segment.get(), row_count, explain);
        ExpectHitRows(res, {0, 3}, "starts_with(name, pfx)");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto& cond = ConditionAt(node, 0);
        EXPECT_EQ(cond.expr_id(), 78410);
        EXPECT_EQ(cond.rows_in(), row_count);
        EXPECT_EQ(cond.idx_scan(), row_count);
        EXPECT_EQ(cond.raw_scan(), row_count);
        EXPECT_EQ(cond.rows_out(), 2);
        EXPECT_EQ(cond.raw_scan_segments(), 1);
        ASSERT_EQ(cond.used_size(), 1);
        EXPECT_EQ(cond.used(0).index_id(), kNameMarisaIndexId);
        EXPECT_EQ(cond.used(0).family(), "marisa");
        EXPECT_EQ(cond.used(0).idx_scan(), row_count);
        EXPECT_EQ(cond.used(0).raw_scan(), 0);
        ASSERT_EQ(cond.reasons_size(), 1);
        EXPECT_EQ(cond.reasons(0).reason(), "no_index");
        EXPECT_EQ(cond.reasons(0).raw_scan(), row_count);
    }

    // 2. Short-circuited CompareExpr (pfx == "nope" AND name < pfx) never
    // enters CompareExpr::Eval, yet Finish() emits its pre-registered skipped
    // condition for accurate cross-segment accounting.
    {
        proto::plan::GenericValue nope;
        nope.set_string_val("nope");
        auto never = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(pfx_fid, DataType::VARCHAR),
            proto::plan::OpType::Equal,
            nope,
            std::vector<proto::plan::GenericValue>());
        never->SetExprId(78421);
        auto cmp = std::make_shared<expr::CompareExpr>(name_fid,
                                                       pfx_fid,
                                                       DataType::VARCHAR,
                                                       DataType::VARCHAR,
                                                       OpType::LessThan);
        cmp->SetExprId(78422);
        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, never, cmp);

        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res = EvaluateFilter(conj, segment.get(), row_count, explain);
        ExpectHitRows(res, {}, "short-circuited compare");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 2);
        std::map<std::string, const proto::explain::ExplainConditionStats*>
            by_id;
        for (int i = 0; i < ConditionCount(node); ++i) {
            const auto& child = ConditionAt(node, i);
            by_id[AttributesOf(child).at("expr_id")] = &child;
        }
        ASSERT_EQ(by_id.count("78421"), 1u);
        ASSERT_EQ(by_id.count("78422"), 1u);
        const auto never_attrs = AttributesOf(*by_id.at("78421"));
        EXPECT_EQ(never_attrs.count("skipped"), 0u);

        const auto cmp_attrs = AttributesOf(*by_id.at("78422"));
        const auto cmp_ctrs = CountersOf(*by_id.at("78422"));
        EXPECT_EQ(cmp_attrs.at("skipped"), "true");
        EXPECT_EQ(cmp_ctrs.at("rows_in"), 0);
        EXPECT_EQ(cmp_ctrs.at("idx_scan"), 0);
        EXPECT_EQ(cmp_ctrs.at("raw_scan"), 0);
        EXPECT_EQ(cmp_ctrs.at("rows_out"), 0);
    }

    // 3. Recorder with rows_total=0 or without Eval entered does NOT mark
    // un-evaluated leaves as skipped.
    {
        auto empty_explain = std::make_shared<milvus::exec::ExplainRecorder>(0);
        empty_explain->RegisterLeaf(0, pk_fid, 78430);
        empty_explain->MarkEvalEntered(78430);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(empty_explain->Finish()));
        EXPECT_EQ(ConditionCount(node), 0);
    }
}

TEST(MultiScalarIndexExprTest, ExplainWholeFilterCacheHitReportsZeroIdxScan) {
    using milvus::exec::ExprResCacheManager;
    auto& mgr = ExprResCacheManager::Instance();
    const bool prev_enabled = ExprResCacheManager::IsEnabled();
    ExprResCacheManager::SetEnabled(true);
    mgr.Clear();
    mgr.SetCapacityBytes(1ULL << 20);
    auto restore = folly::makeGuard([&] {
        mgr.Clear();
        ExprResCacheManager::SetEnabled(prev_enabled);
    });

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto val_fid = schema->AddDebugField("val", DataType::INT64);

    const std::vector<int64_t> vals = {10, 20, 30, 40, 50, 60};
    const int64_t row_count = static_cast<int64_t>(vals.size());
    auto pk_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    pk_field->FillFieldData(vals.data(), row_count);
    auto val_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    val_field->FillFieldData(vals.data(), row_count);

    constexpr int64_t kSortIndexId = 78501;
    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
    segment->LoadFieldData(files.Prepare(val_fid, {val_field}));
    InstallIndexWithId(*segment,
                       val_fid,
                       DataType::INT64,
                       kSortIndexId,
                       BuildIndex(val_fid,
                                  DataType::INT64,
                                  milvus::index::ASCENDING_SORT,
                                  {val_field}));

    auto leaf = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(val_fid, DataType::INT64),
        proto::plan::OpType::GreaterThan,
        Int64Literal(30),
        std::vector<proto::plan::GenericValue>());
    leaf->SetExprId(78510);
    auto filter_plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, leaf);

    auto run_once =
        [&](const std::shared_ptr<milvus::exec::ExplainRecorder>& explain) {
            auto fragment = plan::PlanFragment(filter_plan);
            auto query_context = std::make_shared<milvus::exec::QueryContext>(
                DEAFULT_QUERY_ID, segment.get(), row_count, MAX_TIMESTAMP);
            query_context->set_read_schema(schema);
            query_context->set_read_snapshot(segment->CaptureReadSnapshot());
            query_context->set_enable_expr_cache(true);
            query_context->set_enable_sub_expr_cache_write(false);
            query_context->set_explain(explain);
            auto row = ExecPlanNodeVisitor::ExecuteTask(
                fragment, std::move(query_context));
            ASSERT_NE(row, nullptr);
        };

    // Cold run evaluates the sort index and populates ExprResCacheManager.
    {
        auto cold_explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        run_once(cold_explain);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(cold_explain->Finish()));
        ASSERT_EQ(node.group().operators_size(), 1);
        const auto& op = node.group().operators(0);
        EXPECT_EQ(op.kind(), proto::explain::EXPLAIN_OP_FILTER);
        EXPECT_EQ(op.cached_segments(), 0);
        EXPECT_EQ(op.rows_in(), row_count);
        EXPECT_EQ(op.rows_out(), 3);
        ASSERT_EQ(op.conditions_size(), 1);
        const auto ctrs = CountersOf(op.conditions(0));
        EXPECT_EQ(ctrs.at("rows_in"), row_count);
        EXPECT_EQ(ctrs.at("idx_scan"), row_count);
        EXPECT_EQ(ctrs.at("rows_out"), 3);
    }

    // Warm run hits the whole-filter cache without scanning the index or
    // marking the leaf as skipped, while marking the filter operator cached
    // and attributing the bare leaf directly under reason="cached".
    {
        auto warm_explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        run_once(warm_explain);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(warm_explain->Finish()));
        ASSERT_EQ(node.group().operators_size(), 1);
        const auto& op = node.group().operators(0);
        EXPECT_EQ(op.kind(), proto::explain::EXPLAIN_OP_FILTER);
        EXPECT_EQ(op.cached_segments(), 1);
        EXPECT_EQ(op.rows_in(), row_count);
        EXPECT_EQ(op.rows_out(), 3);
        ASSERT_EQ(op.conditions_size(), 1);
        const auto& cond = op.conditions(0);
        EXPECT_EQ(cond.skipped_segments(), 0);
        EXPECT_EQ(cond.rows_in(), row_count);
        EXPECT_EQ(cond.rows_out(), 3);
        EXPECT_EQ(cond.idx_scan(), 0);
        EXPECT_EQ(cond.raw_scan(), 0);
        ASSERT_EQ(cond.reasons_size(), 1);
        EXPECT_EQ(cond.reasons(0).reason(), "cached");
    }
}

// Background PrefetchAsync() and capability probes (CanExecuteAllAtOnce() /
// CanUseNestedIndex()) run before Eval() binds has_offset_input_. When Eval()
// subsequently runs with an offset input and bypasses the index in favor of raw
// data, explain must record the actual raw fallback (idx_scan=0, raw_scan=N,
// decline_reason=index_unusable) rather than a premature index decision.
// Conversely, BinaryRange on a projected JSON index still serves offset inputs
// through the index and must keep its index attribution.
TEST(MultiScalarIndexExprTest,
     ExplainPrefetchAsyncBeforeOffsetInputRecordsActualPath) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk_field", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto int_fid = schema->AddDebugField("int64_field", DataType::INT64);
    auto json_fid = schema->AddDebugField("json_field", DataType::JSON);

    auto pk_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    pk_field->FillFieldData(kInt64Values.data(), kInt64Values.size());
    auto int_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    int_field->FillFieldData(kInt64Values.data(), kInt64Values.size());

    std::vector<std::string> json_rows;
    json_rows.reserve(kInt64Values.size());
    for (int64_t v : kInt64Values) {
        json_rows.push_back(fmt::format(R"({{"score": {}}})", v));
    }
    auto json_field = milvus::test::expr_index::JsonField(json_rows);

    constexpr int64_t kInvertedId = 78601;
    constexpr int64_t kSortId = 78602;
    constexpr int64_t kJsonIndexId = 78603;

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
    segment->LoadFieldData(files.Prepare(int_fid, {int_field}));
    segment->LoadFieldData(files.Prepare(json_fid, {json_field}));
    InstallIndexWithId(*segment,
                       int_fid,
                       DataType::INT64,
                       kInvertedId,
                       BuildIndex(int_fid,
                                  DataType::INT64,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {int_field}));
    InstallIndexWithId(*segment,
                       int_fid,
                       DataType::INT64,
                       kSortId,
                       BuildIndex(int_fid,
                                  DataType::INT64,
                                  milvus::index::ASCENDING_SORT,
                                  {int_field}));
    InstallIndexWithId(
        *segment,
        json_fid,
        DataType::JSON,
        kJsonIndexId,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/score"}, {JSON_CAST_TYPE, "DOUBLE"}}),
        {{JSON_PATH, "/score"}, {JSON_CAST_TYPE, "DOUBLE"}});

    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    FixedVector<int32_t> offsets = {0, 2, 4, 6};

    auto eval_after_prefetch =
        [&](const expr::TypedExprPtr& filter_expr,
            const std::shared_ptr<milvus::exec::ExplainRecorder>& explain) {
            std::vector<milvus::expr::TypedExprPtr> filters{filter_expr};
            auto query_context = std::make_shared<milvus::exec::QueryContext>(
                DEAFULT_QUERY_ID,
                segment.get(),
                kInt64Values.size(),
                MAX_TIMESTAMP);
            query_context->set_read_schema(schema);
            query_context->set_read_snapshot(segment->CaptureReadSnapshot());
            query_context->set_explain(explain);
            milvus::exec::ExecContext exec_context(query_context.get());
            exec_context.set_explain(explain);
            milvus::exec::ExprSet exprs(filters, &exec_context);
            // Trigger both capability probing and background prefetch while
            // has_offset_input_ is still false, mirroring Driver::PrefetchAsync
            // and ElementFilterBitsNode::EvaluateElementExpression.
            (void)exprs.CanExecuteAllAtOnce();
            for (const auto& compiled : exprs.exprs()) {
                (void)compiled->CanUseNestedIndex();
            }
            exprs.PrefetchAsync(pool);
            exprs.WaitPrefetch();

            std::vector<VectorPtr> results;
            milvus::exec::EvalCtx eval_ctx(&exec_context, &offsets);
            exprs.Eval(0, 1, true, eval_ctx, results);
            return milvus::test::GetColumnVectorForTest(results[0]);
        };

    // 1. UnaryRangeFilterExpr (int64 == 40): INVERTED selected in prefetch,
    // bypassed under offset_input -> raw fallback.
    {
        auto eq_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(int_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            Int64Literal(40),
            std::vector<proto::plan::GenericValue>());
        eq_expr->SetExprId(78611);

        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(
            kInt64Values.size());
        auto res = eval_after_prefetch(eq_expr, explain);
        ExpectHitRows(res, {2}, "prefetch + offset UnaryRange == 40");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto attrs = AttributesOf(ConditionAt(node, 0));
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(attrs.find("index_id"), attrs.end());
        EXPECT_EQ(attrs.at("decline_reason"), "unusable");
        EXPECT_EQ(ctrs.at("rows_in"), 4);
        EXPECT_EQ(ctrs.at("idx_scan"), 0);
        EXPECT_EQ(ctrs.at("raw_scan"), 4);
        EXPECT_EQ(ctrs.at("rows_out"), 1);
    }

    // 2. BinaryRangeFilterExpr (20 < int64 < 60): STL_SORT selected in
    // prefetch, bypassed under offset_input -> raw fallback.
    {
        auto range_expr = std::make_shared<expr::BinaryRangeFilterExpr>(
            expr::ColumnInfo(int_fid, DataType::INT64),
            Int64Literal(20),
            Int64Literal(60),
            /*lower_inclusive=*/false,
            /*upper_inclusive=*/false);
        range_expr->SetExprId(78612);

        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(
            kInt64Values.size());
        auto res = eval_after_prefetch(range_expr, explain);
        ExpectHitRows(res, {1, 2}, "prefetch + offset BinaryRange (20, 60)");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto attrs = AttributesOf(ConditionAt(node, 0));
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(attrs.find("index_id"), attrs.end());
        EXPECT_EQ(attrs.at("decline_reason"), "unusable");
        EXPECT_EQ(ctrs.at("rows_in"), 4);
        EXPECT_EQ(ctrs.at("idx_scan"), 0);
        EXPECT_EQ(ctrs.at("raw_scan"), 4);
        EXPECT_EQ(ctrs.at("rows_out"), 2);
    }

    // 3. TermFilterExpr (int64 IN [30, 60]): INVERTED selected in prefetch,
    // bypassed under offset_input -> raw fallback.
    {
        auto term_expr = std::make_shared<expr::TermFilterExpr>(
            expr::ColumnInfo(int_fid, DataType::INT64),
            std::vector<proto::plan::GenericValue>{Int64Literal(30),
                                                   Int64Literal(60)});
        term_expr->SetExprId(78613);

        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(
            kInt64Values.size());
        auto res = eval_after_prefetch(term_expr, explain);
        ExpectHitRows(res, {1, 3}, "prefetch + offset Term IN [30, 60]");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto attrs = AttributesOf(ConditionAt(node, 0));
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(attrs.find("index_id"), attrs.end());
        EXPECT_EQ(attrs.at("decline_reason"), "unusable");
        EXPECT_EQ(ctrs.at("rows_in"), 4);
        EXPECT_EQ(ctrs.at("idx_scan"), 0);
        EXPECT_EQ(ctrs.at("raw_scan"), 4);
        EXPECT_EQ(ctrs.at("rows_out"), 2);
    }

    // 4. Projected JSON BinaryRangeFilterExpr (20 < json["score"] < 60):
    // Eval() serves offset_input from the projected JSON index and gathers the
    // requested offsets without scanning raw JSON.
    {
        auto json_range = std::make_shared<expr::BinaryRangeFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"score"}),
            Int64Literal(20),
            Int64Literal(60),
            /*lower_inclusive=*/false,
            /*upper_inclusive=*/false);
        json_range->SetExprId(78614);

        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(
            kInt64Values.size());
        auto res = eval_after_prefetch(json_range, explain);
        ExpectHitRows(res, {1, 2}, "prefetch + offset JSON BinaryRange");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto attrs = AttributesOf(ConditionAt(node, 0));
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(attrs.at("index_id"), std::to_string(kJsonIndexId));
        EXPECT_EQ(attrs.at("family"), "inverted");
        EXPECT_EQ(ctrs.at("rows_in"), 4);
        EXPECT_EQ(ctrs.at("idx_scan"), 4);
        EXPECT_EQ(ctrs.at("raw_scan"), 0);
        EXPECT_EQ(ctrs.at("rows_out"), 2);
    }
}

TEST(MultiScalarIndexExprTest,
     ExplainRetrieveCandidateBudgetAndInternalFilterSuppression) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto val_fid = schema->AddDebugField("val", DataType::INT64);
    auto ttl_fid =
        schema->AddDebugField("ttl", DataType::INT64, /*nullable=*/true);
    schema->set_ttl_field_id(ttl_fid);

    const int64_t row_count = 4;
    const std::vector<int64_t> ids = {1, 2, 3, 4};
    const std::vector<int64_t> vals = {10, 20, 30, 40};
    // Row 3 (val=40) is expired relative to entity_ttl_physical_time_us=1000.
    const std::vector<int64_t> ttl_vals = {
        9999999999999LL, 9999999999999LL, 9999999999999LL, 500LL};

    auto insert_data = std::make_unique<InsertRecordProto>();
    insert_data->mutable_fields_data()->AddAllocated(
        CreateDataArrayFrom(ids.data(), nullptr, row_count, (*schema)[pk_fid])
            .release());
    insert_data->mutable_fields_data()->AddAllocated(
        CreateDataArrayFrom(vals.data(), nullptr, row_count, (*schema)[val_fid])
            .release());
    bool ttl_valid_bool[4] = {true, true, true, true};
    insert_data->mutable_fields_data()->AddAllocated(
        CreateDataArrayFrom(
            ttl_vals.data(), ttl_valid_bool, row_count, (*schema)[ttl_fid])
            .release());
    insert_data->set_num_rows(row_count);

    GeneratedData generated;
    generated.schema_ = schema;
    generated.raw_ = insert_data.release();
    generated.row_ids_ = {0, 1, 2, 3};
    generated.timestamps_ = {1, 2, 3, 4};
    auto segment = CreateSealedWithFieldDataLoaded(schema, generated);

    // User leaf (expr_id != 0) + runtime-injected Entity TTL leaf (expr_id == 0).
    // Only the user leaf must appear under the filter operator.
    auto user_leaf = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(val_fid, DataType::INT64),
        proto::plan::OpType::GreaterEqual,
        Int64Literal(20),
        std::vector<proto::plan::GenericValue>());
    user_leaf->SetExprId(91001);

    auto filter_node =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, user_leaf);
    auto mvcc_node = std::make_shared<plan::MvccNode>(
        "2", std::vector<plan::PlanNodePtr>{filter_node});

    auto retrieve_plan = std::make_unique<query::RetrievePlan>(schema);
    retrieve_plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
    retrieve_plan->plan_node_->plannodes_ = mvcc_node;
    retrieve_plan->plan_node_->limit_ = Unlimited;
    retrieve_plan->plan_node_->plan_options_.explain_level =
        proto::plan::ExplainLevel::ExplainLevelSummary;
    retrieve_plan->mode_ = query::RetrieveMode::Candidates;

    // Candidate offsets for 2 matching rows fit comfortably in 64 bytes, while
    // the serialized explain payload is larger than 64 bytes. Attaching explain
    // after the candidate byte-budget check must let the call succeed AND emit
    // the explain payload.
    auto res = segment->Retrieve(nullptr,
                                 retrieve_plan.get(),
                                 MAX_TIMESTAMP,
                                 /*limit_size=*/64,
                                 /*ignore_non_pk=*/true,
                                 folly::CancellationToken(),
                                 /*consistency_level=*/0,
                                 /*collection_ttl=*/0,
                                 /*entity_ttl_physical_time_us=*/1000);
    ASSERT_NE(res, nullptr);
    EXPECT_EQ(res->offset_size(), 2);
    ASSERT_FALSE(res->explain().empty());

    proto::explain::ExecutionExplain seg_explain;
    ASSERT_TRUE(seg_explain.ParseFromString(res->explain()));
    ASSERT_EQ(seg_explain.group().operators_size(), 2);

    const auto& filter_op = seg_explain.group().operators(0);
    EXPECT_EQ(filter_op.kind(), proto::explain::EXPLAIN_OP_FILTER);
    EXPECT_EQ(filter_op.rows_in(), row_count);
    EXPECT_EQ(filter_op.rows_out(), 2);
    // Only the user leaf (91001) is emitted; internal TTL leaves are suppressed.
    ASSERT_EQ(filter_op.conditions_size(), 1);
    EXPECT_EQ(filter_op.conditions(0).expr_id(), 91001);

    const auto& mvcc_op = seg_explain.group().operators(1);
    EXPECT_EQ(mvcc_op.kind(), proto::explain::EXPLAIN_OP_MVCC);
    EXPECT_EQ(mvcc_op.rows_in(), 2);
    EXPECT_EQ(mvcc_op.rows_out(), 2);
}

TEST(MultiScalarIndexExprTest, ExplainArrayRawScanAndAlwaysTrueDeferred) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto arr_fid =
        schema->AddDebugField("tags", DataType::ARRAY, DataType::INT64);

    const int64_t row_count = 4;
    const std::vector<int64_t> ids = {0, 1, 2, 3};
    auto pk_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    pk_field->FillFieldData(ids.data(), row_count);

    std::vector<proto::schema::ScalarField> arrays(row_count);
    arrays[0].mutable_long_data()->add_data(10);
    arrays[0].mutable_long_data()->add_data(20);
    arrays[1].mutable_long_data()->add_data(30);
    arrays[2].mutable_long_data()->add_data(10);
    arrays[2].mutable_long_data()->add_data(20);
    arrays[3].mutable_long_data()->add_data(10);

    auto arr_field =
        std::make_shared<FieldData<milvus::Array>>(DataType::ARRAY, false);
    std::vector<milvus::Array> arr_vals;
    for (const auto& sa : arrays) {
        arr_vals.emplace_back(sa);
    }
    arr_field->FillFieldData(arr_vals.data(), row_count);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
    segment->LoadFieldData(files.Prepare(arr_fid, {arr_field}));

    // 1. array_length(tags) == 2 via ExecArrayLengthFromChunks records raw_scan.
    {
        auto len_expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(arr_fid, DataType::ARRAY, DataType::INT64),
            proto::plan::OpType::Equal,
            proto::plan::ArithOpType::ArrayLength,
            Int64Literal(2),
            Int64Literal(0));
        len_expr->SetExprId(92001);

        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res = EvaluateFilter(len_expr, segment.get(), row_count, explain);
        ExpectHitRows(res, {0, 2}, "array_length == 2");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(ctrs.at("rows_in"), row_count);
        EXPECT_EQ(ctrs.at("raw_scan"), row_count);
        EXPECT_EQ(ctrs.at("rows_out"), 2);
    }

    // 2. AlwaysTrueExpr compiled without running Eval() (e.g. whole-filter
    // cache hit) must NOT record a premature decision.
    {
        auto always_true = std::make_shared<expr::AlwaysTrueExpr>();
        always_true->SetExprId(92002);
        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto qc = std::make_shared<milvus::exec::QueryContext>(
            DEAFULT_QUERY_ID, segment.get(), row_count, MAX_TIMESTAMP);
        qc->set_read_schema(schema);
        qc->set_explain(explain);
        milvus::exec::ExecContext ec(qc.get());
        std::vector<expr::TypedExprPtr> filters{always_true};
        milvus::exec::ExprSet compiled(filters, &ec);

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        EXPECT_EQ(ConditionCount(node), 0);
    }
}

TEST(MultiScalarIndexExprTest, ExplainFineGrainedDeclineReasonsAndConstants) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto v_fid = schema->AddDebugField("v", DataType::VARCHAR);
    auto i8_fid = schema->AddDebugField("i8", DataType::INT8);
    auto json_fid = schema->AddDebugField("j", DataType::JSON);

    const int64_t n = static_cast<int64_t>(kVarCharValues.size());
    std::vector<int64_t> pks(n);
    std::vector<int8_t> i8s(n);
    std::vector<std::string> jsons;
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = i;
        i8s[i] = static_cast<int8_t>(i);
        jsons.push_back(fmt::format(R"({{"a": "s{}", "b": {}}})", i, i));
    }

    auto pk_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    pk_field->FillFieldData(pks.data(), n);
    auto v_field = milvus::test::expr_index::StringField(kVarCharValues);
    auto i8_field = std::make_shared<FieldData<int8_t>>(DataType::INT8, false);
    i8_field->FillFieldData(i8s.data(), n);
    auto json_field = milvus::test::expr_index::JsonField(jsons);

    RawFieldFiles files;
    auto seg = CreateSealedSegment(schema);
    seg->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
    seg->LoadFieldData(files.Prepare(v_fid, {v_field}));
    seg->LoadFieldData(files.Prepare(i8_fid, {i8_field}));
    seg->LoadFieldData(files.Prepare(json_fid, {json_field}));

    constexpr int64_t kInvertedId = 93001;
    constexpr int64_t kNgramId = 93002;
    constexpr int64_t kI8SortId = 93003;
    constexpr int64_t kJsonBId = 93004;
    constexpr int64_t kJsonAId = 93005;

    InstallIndexWithId(*seg,
                       v_fid,
                       DataType::VARCHAR,
                       kInvertedId,
                       BuildIndex(v_fid,
                                  DataType::VARCHAR,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {v_field}));
    InstallIndexWithId(*seg,
                       v_fid,
                       DataType::VARCHAR,
                       kNgramId,
                       BuildIndex(v_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {v_field},
                                  {{milvus::index::MIN_GRAM, 3},
                                   {milvus::index::MAX_GRAM, 4}}));
    InstallIndexWithId(
        *seg,
        i8_fid,
        DataType::INT8,
        kI8SortId,
        BuildIndex(
            i8_fid, DataType::INT8, milvus::index::ASCENDING_SORT, {i8_field}));
    InstallIndexWithId(
        *seg,
        json_fid,
        DataType::JSON,
        kJsonBId,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/b"}, {JSON_CAST_TYPE, "DOUBLE"}}),
        {{JSON_PATH, "/b"}, {JSON_CAST_TYPE, "DOUBLE"}});
    InstallIndexWithId(
        *seg,
        json_fid,
        DataType::JSON,
        kJsonAId,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "VARCHAR"}}),
        {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "VARCHAR"}});

    auto eval_reason = [&](const expr::TypedExprPtr& filter_expr,
                           const milvus::query::PlanOptions& opts = {}) {
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(filter_expr, seg.get(), n, explain, opts);
        proto::explain::ExecutionExplain node;
        EXPECT_TRUE(node.ParseFromString(explain->Finish()));
        EXPECT_EQ(ConditionCount(node), 1);
        return std::make_pair(AttributesOf(ConditionAt(node, 0)),
                              CountersOf(ConditionAt(node, 0)));
    };

    // 1. NGRAM + INVERTED with 2-char literal (< min_gram=3) -> unsupported_literal.
    {
        proto::plan::GenericValue pat;
        pat.set_string_val("ab");
        auto short_like = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(v_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat,
            std::vector<proto::plan::GenericValue>());
        short_like->SetExprId(93101);
        auto [attrs, ctrs] = eval_reason(short_like);
        EXPECT_EQ(attrs.at("decline_reason"), "unsupported_literal");
        EXPECT_EQ(ctrs.at("idx_scan"), 0);
        EXPECT_EQ(ctrs.at("raw_scan"), n);
    }

    // 2a. NGRAM + INVERTED with valid 4-char literal, soft-hinting INVERTED
    // falls back to NGRAM in fallback mode rather than raw scan.
    {
        proto::plan::GenericValue pat;
        pat.set_string_val("beta");
        auto hinted_like = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(v_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat,
            std::vector<proto::plan::GenericValue>());
        hinted_like->SetExprId(93102);
        milvus::query::PlanOptions opts;
        opts.index_hints = {{v_fid.get(), kInvertedId}};
        opts.index_hint_strict = false;
        auto [attrs, ctrs] = eval_reason(hinted_like, opts);
        EXPECT_EQ(attrs.at("index_id"), std::to_string(kNgramId));
        EXPECT_EQ(ctrs.at("idx_scan"), n);
    }

    // 2b. INVERTED-only VARCHAR on InnerMatch -> leaf physical decline reason
    // stays unsupported_op even when soft-hinting an unloaded NGRAM index, and
    // per-hint diagnostics report not_loaded on the hinted NGRAM index.
    {
        RawFieldFiles inv_files;
        auto inv_seg = CreateSealedSegment(schema);
        inv_seg->LoadFieldData(inv_files.Prepare(pk_fid, {pk_field}));
        inv_seg->LoadFieldData(inv_files.Prepare(v_fid, {v_field}));
        InstallIndexWithId(*inv_seg,
                           v_fid,
                           DataType::VARCHAR,
                           kInvertedId,
                           BuildIndex(v_fid,
                                      DataType::VARCHAR,
                                      milvus::index::INVERTED_INDEX_TYPE,
                                      {v_field}));
        proto::plan::GenericValue pat;
        pat.set_string_val("beta");
        auto inner_like = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(v_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat,
            std::vector<proto::plan::GenericValue>());
        inner_like->SetExprId(93107);
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(inner_like, inv_seg.get(), n, explain);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        EXPECT_EQ(AttributesOf(ConditionAt(node, 0)).at("decline_reason"),
                  "unsupported_op");
        EXPECT_EQ(node.group().hints_size(), 0);

        milvus::query::PlanOptions unloaded_hint_opts;
        unloaded_hint_opts.index_hints = {{v_fid.get(), kNgramId}};
        unloaded_hint_opts.index_hint_strict = false;
        auto hint_explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(
            inner_like, inv_seg.get(), n, hint_explain, unloaded_hint_opts);
        proto::explain::ExecutionExplain hint_node;
        ASSERT_TRUE(hint_node.ParseFromString(hint_explain->Finish()));
        ASSERT_EQ(ConditionCount(hint_node), 1);
        EXPECT_EQ(AttributesOf(ConditionAt(hint_node, 0)).at("decline_reason"),
                  "unsupported_op");
        ASSERT_EQ(hint_node.group().hints_size(), 1);
        EXPECT_EQ(hint_node.group().hints(0).index_id(), kNgramId);
        EXPECT_EQ(hint_node.group().hints(0).used_segments(), 0);
        ASSERT_EQ(hint_node.group().hints(0).unused_size(), 1);
        EXPECT_EQ(hint_node.group().hints(0).unused(0).reason(), "not_loaded");
        EXPECT_EQ(hint_node.group().hints(0).unused(0).segments(), 1);
    }

    // 2c. JSON BinaryRange with >2^53 int64 bound -> unsupported_literal.
    {
        auto huge_range = std::make_shared<expr::BinaryRangeFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"b"}),
            Int64Literal(1LL << 54),
            Int64Literal((1LL << 54) + 10),
            true,
            true);
        huge_range->SetExprId(93108);
        auto [attrs, _] = eval_reason(huge_range);
        EXPECT_EQ(attrs.at("decline_reason"), "unsupported_literal");
    }

    // 3. JSON /c (uncovered path) -> path_uncovered.
    {
        auto uncovered = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"c"}),
            proto::plan::OpType::Equal,
            Int64Literal(1),
            std::vector<proto::plan::GenericValue>());
        uncovered->SetExprId(93103);
        auto [attrs, _] = eval_reason(uncovered);
        EXPECT_EQ(attrs.at("decline_reason"), "path_uncovered");
    }

    // 4. JSON /a (VARCHAR index) queried with INT64 literal -> type_mismatch
    // (must NOT be shadowed by /b's path_uncovered).
    {
        auto mismatch = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
            proto::plan::OpType::Equal,
            Int64Literal(1),
            std::vector<proto::plan::GenericValue>());
        mismatch->SetExprId(93104);
        auto [attrs, _] = eval_reason(mismatch);
        EXPECT_EQ(attrs.at("decline_reason"), "type_mismatch");
    }

    // 5. Indexed INT8 overflow (i8 > 200) -> constant_folded, 0 idx_scan & 0 raw_scan.
    {
        auto overflow_gt = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(i8_fid, DataType::INT8),
            proto::plan::OpType::GreaterThan,
            Int64Literal(200),
            std::vector<proto::plan::GenericValue>());
        overflow_gt->SetExprId(93105);
        auto [attrs, ctrs] = eval_reason(overflow_gt);
        EXPECT_EQ(attrs.count("index_id"), 0u);
        EXPECT_EQ(attrs.at("decline_reason"), "constant_folded");
        EXPECT_EQ(ctrs.at("idx_scan"), 0);
        EXPECT_EQ(ctrs.at("raw_scan"), 0);
        EXPECT_EQ(ctrs.at("rows_out"), 0);
    }

    // 6. Indexed JSON json_contains_any(j['a'], []) -> constant_folded, 0 idx_scan & 0 raw_scan.
    {
        auto empty_contains = std::make_shared<expr::JsonContainsExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
            proto::plan::JSONContainsExpr_JSONOp_ContainsAny,
            /*same_type=*/true,
            std::vector<proto::plan::GenericValue>{});
        empty_contains->SetExprId(93106);
        auto [attrs, ctrs] = eval_reason(empty_contains);
        EXPECT_EQ(attrs.count("index_id"), 0u);
        EXPECT_EQ(attrs.at("decline_reason"), "constant_folded");
        EXPECT_EQ(ctrs.at("idx_scan"), 0);
        EXPECT_EQ(ctrs.at("raw_scan"), 0);
        EXPECT_EQ(ctrs.at("rows_out"), 0);
    }
}

TEST(MultiScalarIndexExprTest,
     ExplainLeafCacheHitReportsCachedWithZeroRawScan) {
    using milvus::exec::ExprResCacheManager;
    auto& mgr = ExprResCacheManager::Instance();
    const bool prev_enabled = ExprResCacheManager::IsEnabled();
    ExprResCacheManager::SetEnabled(true);
    mgr.Clear();
    mgr.SetCapacityBytes(1ULL << 20);
    auto restore = folly::makeGuard([&] {
        mgr.Clear();
        ExprResCacheManager::SetEnabled(prev_enabled);
    });

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto raw_fid = schema->AddDebugField("raw_str", DataType::VARCHAR);

    const int64_t n = static_cast<int64_t>(kVarCharValues.size());
    std::vector<int64_t> pks(n);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = i;
    }
    auto pk_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    pk_field->FillFieldData(pks.data(), n);
    auto str_field = milvus::test::expr_index::StringField(kVarCharValues);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
    segment->LoadFieldData(files.Prepare(raw_fid, {str_field}));

    proto::plan::GenericValue target;
    target.set_string_val("prefix_beta");
    auto eq = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(raw_fid, DataType::VARCHAR),
        proto::plan::OpType::Equal,
        target,
        std::vector<proto::plan::GenericValue>());
    eq->SetExprId(93201);

    auto eval_with_sub_cache = [&]() {
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        auto qc = std::make_shared<milvus::exec::QueryContext>(
            DEAFULT_QUERY_ID, segment.get(), n, MAX_TIMESTAMP);
        qc->set_read_schema(schema);
        qc->set_read_snapshot(segment->CaptureReadSnapshot());
        qc->set_enable_sub_expr_cache_write(true);
        qc->set_explain(explain);
        milvus::exec::ExecContext ec(qc.get());
        ec.set_explain(explain);
        std::vector<expr::TypedExprPtr> filters{eq};
        milvus::exec::ExprSet exprs(filters, &ec, /*null_rejecting=*/true);
        std::vector<VectorPtr> results;
        milvus::exec::EvalCtx eval_ctx(&ec);
        exprs.Eval(0, 1, true, eval_ctx, results);
        return explain;
    };

    // Cold run scans raw_str and populates RawExprCacheAdapter.
    auto cold = eval_with_sub_cache();
    proto::explain::ExecutionExplain cold_node;
    ASSERT_TRUE(cold_node.ParseFromString(cold->Finish()));
    ASSERT_EQ(ConditionCount(cold_node), 1);
    EXPECT_EQ(AttributesOf(ConditionAt(cold_node, 0)).at("decline_reason"),
              "no_index");
    EXPECT_EQ(CountersOf(ConditionAt(cold_node, 0)).at("raw_scan"), n);

    // Warm run hits RawExprCacheAdapter: decline_reason="cached", raw_scan=0.
    auto warm = eval_with_sub_cache();
    proto::explain::ExecutionExplain warm_node;
    ASSERT_TRUE(warm_node.ParseFromString(warm->Finish()));
    ASSERT_EQ(ConditionCount(warm_node), 1);
    EXPECT_EQ(ConditionAt(warm_node, 0).raw_scan_segments(), 0);
    const auto warm_attrs = AttributesOf(ConditionAt(warm_node, 0));
    const auto warm_ctrs = CountersOf(ConditionAt(warm_node, 0));
    EXPECT_EQ(warm_attrs.at("decline_reason"), "cached");
    EXPECT_EQ(warm_ctrs.at("idx_scan"), 0);
    EXPECT_EQ(warm_ctrs.at("raw_scan"), 0);
    EXPECT_EQ(warm_ctrs.at("rows_in"), n);
    EXPECT_EQ(warm_ctrs.at("rows_out"), 2);
}

TEST(MultiScalarIndexExprTest,
     ExplainIndexedAndGeometryCacheHitsAndSingleBatchElementHits) {
    using milvus::exec::ExprResCacheManager;
    auto& mgr = ExprResCacheManager::Instance();
    const bool prev_enabled = ExprResCacheManager::IsEnabled();
    ExprResCacheManager::SetEnabled(true);
    mgr.Clear();
    mgr.SetCapacityBytes(4ULL << 20);
    const bool prev_geo_cache =
        SegcoreConfig::default_config().get_enable_geometry_cache();
    auto restore = folly::makeGuard([&] {
        SegcoreConfig::default_config().set_enable_geometry_cache(
            prev_geo_cache);
        mgr.Clear();
        ExprResCacheManager::SetEnabled(prev_enabled);
    });

    // 1. Scalar index + JSON EXISTS index hit ExprCacheHelper::GetOrCompute:
    // cold run reports index usage; warm run reports decline_reason="cached"
    // with idx_scan=0, raw_scan=0.
    {
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk_fid);
        auto v_fid = schema->AddDebugField("v", DataType::VARCHAR);
        auto j_fid = schema->AddDebugField("j", DataType::JSON);

        const int64_t n = static_cast<int64_t>(kVarCharValues.size());
        std::vector<int64_t> pks(n);
        std::vector<std::string> jsons;
        for (int64_t i = 0; i < n; ++i) {
            pks[i] = i;
            jsons.push_back(i % 2 == 0 ? R"({"k": 1})" : R"({"other": 2})");
        }
        auto pk_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        pk_field->FillFieldData(pks.data(), n);
        auto v_field = milvus::test::expr_index::StringField(kVarCharValues);
        auto j_field = milvus::test::expr_index::JsonField(jsons);

        RawFieldFiles files;
        auto seg = CreateSealedSegment(schema);
        seg->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
        seg->LoadFieldData(files.Prepare(v_fid, {v_field}));
        seg->LoadFieldData(files.Prepare(j_fid, {j_field}));

        constexpr int64_t kInvId = 94101;
        constexpr int64_t kJsonId = 94102;
        InstallIndexWithId(*seg,
                           v_fid,
                           DataType::VARCHAR,
                           kInvId,
                           BuildIndex(v_fid,
                                      DataType::VARCHAR,
                                      milvus::index::INVERTED_INDEX_TYPE,
                                      {v_field}));
        InstallIndexWithId(
            *seg,
            j_fid,
            DataType::JSON,
            kJsonId,
            BuildIndex(j_fid,
                       DataType::JSON,
                       milvus::index::INVERTED_INDEX_TYPE,
                       {j_field},
                       {{JSON_PATH, "/k"}, {JSON_CAST_TYPE, "DOUBLE"}}),
            {{JSON_PATH, "/k"}, {JSON_CAST_TYPE, "DOUBLE"}});

        auto run_leaf = [&](const expr::TypedExprPtr& leaf) {
            auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
            auto qc = std::make_shared<milvus::exec::QueryContext>(
                DEAFULT_QUERY_ID, seg.get(), n, MAX_TIMESTAMP);
            qc->set_read_schema(schema);
            qc->set_read_snapshot(seg->CaptureReadSnapshot());
            qc->set_enable_sub_expr_cache_write(true);
            qc->set_explain(explain);
            milvus::exec::ExecContext ec(qc.get());
            ec.set_explain(explain);
            std::vector<expr::TypedExprPtr> filters{leaf};
            milvus::exec::ExprSet exprs(filters, &ec, /*null_rejecting=*/true);
            std::vector<VectorPtr> results;
            milvus::exec::EvalCtx eval_ctx(&ec);
            exprs.Eval(0, 1, true, eval_ctx, results);
            proto::explain::ExecutionExplain out;
            EXPECT_TRUE(out.ParseFromString(explain->Finish()));
            return out;
        };

        proto::plan::GenericValue target;
        target.set_string_val("prefix_beta");
        auto v_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(v_fid, DataType::VARCHAR),
            proto::plan::OpType::Equal,
            target,
            std::vector<proto::plan::GenericValue>());
        v_eq->SetExprId(94111);

        auto cold_v = run_leaf(v_eq);
        ASSERT_EQ(ConditionCount(cold_v), 1);
        EXPECT_EQ(AttributesOf(ConditionAt(cold_v, 0)).at("index_id"),
                  std::to_string(kInvId));
        EXPECT_EQ(CountersOf(ConditionAt(cold_v, 0)).at("idx_scan"), n);

        auto warm_v = run_leaf(v_eq);
        ASSERT_EQ(ConditionCount(warm_v), 1);
        EXPECT_EQ(AttributesOf(ConditionAt(warm_v, 0)).count("index_id"), 0u);
        EXPECT_EQ(AttributesOf(ConditionAt(warm_v, 0)).at("decline_reason"),
                  "cached");
        EXPECT_EQ(CountersOf(ConditionAt(warm_v, 0)).at("idx_scan"), 0);
        EXPECT_EQ(CountersOf(ConditionAt(warm_v, 0)).at("raw_scan"), 0);
        EXPECT_EQ(CountersOf(ConditionAt(warm_v, 0)).at("rows_out"), 2);

        auto j_exists = std::make_shared<expr::ExistsExpr>(
            expr::ColumnInfo(j_fid, DataType::JSON, {"k"}));
        j_exists->SetExprId(94112);

        auto cold_j = run_leaf(j_exists);
        ASSERT_EQ(ConditionCount(cold_j), 1);
        EXPECT_EQ(AttributesOf(ConditionAt(cold_j, 0)).at("index_id"),
                  std::to_string(kJsonId));

        auto warm_j = run_leaf(j_exists);
        ASSERT_EQ(ConditionCount(warm_j), 1);
        EXPECT_EQ(AttributesOf(ConditionAt(warm_j, 0)).count("index_id"), 0u);
        EXPECT_EQ(AttributesOf(ConditionAt(warm_j, 0)).at("decline_reason"),
                  "cached");
        EXPECT_EQ(CountersOf(ConditionAt(warm_j, 0)).at("idx_scan"), 0);
        EXPECT_EQ(CountersOf(ConditionAt(warm_j, 0)).at("raw_scan"), 0);
        EXPECT_EQ(CountersOf(ConditionAt(warm_j, 0)).at("rows_out"), 5);
    }

    // 2. Single-batch nested array index (row_count <= 8192) records Batch 0
    // element_hits before ~LeafEvalGuard runs.
    {
        mgr.Clear();
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk_fid);
        auto sub_int_fid = schema->AddDebugArrayField(
            "struct_array[sub_int]", DataType::INT32, false);

        constexpr int64_t row_count = 3;
        auto insert_data = std::make_unique<InsertRecordProto>();
        std::vector<int64_t> ids = {0, 1, 2};
        auto id_array = CreateDataArrayFrom(
            ids.data(), nullptr, row_count, (*schema)[pk_fid]);
        insert_data->mutable_fields_data()->AddAllocated(id_array.release());

        auto* sub_field = insert_data->add_fields_data();
        sub_field->set_field_id(sub_int_fid.get());
        sub_field->set_field_name("struct_array[sub_int]");
        sub_field->set_type(proto::schema::DataType::Array);
        auto* array_data = sub_field->mutable_scalars()->mutable_array_data();
        array_data->set_element_type(proto::schema::DataType::Int32);
        auto append_row = [array_data](std::initializer_list<int32_t> values) {
            auto* row = array_data->add_data();
            for (auto v : values) {
                row->mutable_int_data()->add_data(v);
            }
        };
        // Row 0 has 2 matching elements, Row 1 has 1 matching element -> 3 element_hits, 2 rows_out.
        append_row({9100, 9200});
        append_row({9001, 2});
        append_row({5});
        insert_data->set_num_rows(row_count);

        auto arr_chunk =
            std::make_shared<FieldData<milvus::Array>>(DataType::ARRAY, false);
        std::vector<milvus::Array> arr_vals;
        arr_vals.reserve(array_data->data_size());
        for (int i = 0; i < array_data->data_size(); ++i) {
            arr_vals.emplace_back(array_data->data(i));
        }
        arr_chunk->FillFieldData(arr_vals.data(), row_count);

        GeneratedData generated;
        generated.schema_ = schema;
        generated.raw_ = insert_data.release();
        generated.row_ids_ = {0, 1, 2};
        generated.timestamps_ = {0, 1, 2};
        auto segment = CreateSealedWithFieldDataLoaded(schema, generated);

        constexpr int64_t kNestedIdxId = 94201;
        InstallIndexWithId(*segment,
                           sub_int_fid,
                           DataType::ARRAY,
                           kNestedIdxId,
                           BuildIndex(sub_int_fid,
                                      DataType::ARRAY,
                                      milvus::index::INVERTED_INDEX_TYPE,
                                      {arr_chunk},
                                      Config::object(),
                                      DataType::INT32,
                                      /*nested=*/true));

        expr::ColumnInfo sub_col(
            sub_int_fid, DataType::INT32, DataType::INT32, {}, false);
        sub_col.element_level_ = true;
        auto sub_ge = std::make_shared<expr::UnaryRangeFilterExpr>(
            sub_col,
            proto::plan::OpType::GreaterEqual,
            Int64Literal(9000),
            std::vector<proto::plan::GenericValue>());
        sub_ge->SetExprId(94211);
        auto match_expr = std::make_shared<expr::MatchExpr>(
            "struct_array", expr::MatchType::MatchAny, 0, sub_ge);

        auto run_match = [&](const expr::TypedExprPtr& match) {
            auto explain =
                std::make_shared<milvus::exec::ExplainRecorder>(row_count);
            auto qc = std::make_shared<milvus::exec::QueryContext>(
                "explain_nested_cache_test",
                segment.get(),
                row_count,
                MAX_TIMESTAMP);
            qc->set_read_schema(schema);
            qc->set_read_snapshot(segment->CaptureReadSnapshot());
            qc->set_enable_sub_expr_cache_write(true);
            qc->set_explain(explain);
            milvus::exec::ExecContext ec(qc.get());
            ec.set_explain(explain);
            std::vector<expr::TypedExprPtr> filters{match};
            milvus::exec::ExprSet exprs(filters, &ec, /*null_rejecting=*/true);
            std::vector<VectorPtr> results;
            milvus::exec::EvalCtx eval_ctx(&ec);
            exprs.Eval(0, 1, true, eval_ctx, results);
            auto col = std::dynamic_pointer_cast<ColumnVector>(results[0]);
            proto::explain::ExecutionExplain out;
            EXPECT_TRUE(out.ParseFromString(explain->Finish()));
            return std::make_pair(std::move(col), std::move(out));
        };

        auto [res, node] = run_match(match_expr);
        ExpectHitRows(res, {0, 1}, "nested index Batch 0 element_hits");

        ASSERT_EQ(ConditionCount(node), 1);
        const auto attrs = AttributesOf(ConditionAt(node, 0));
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(attrs.at("index_id"), std::to_string(kNestedIdxId));
        EXPECT_EQ(ctrs.at("rows_out"), 3);
        EXPECT_EQ(ctrs.at("element_hits"), 3);
    }

    // 3. Single GIS predicate with SimpleGeometryCache enabled (no R-Tree)
    // still evaluates O(N) GEOS predicates and reports real fallback reason
    // ("no_index") and raw_scan=2 rather than disguising as result cache hit.
    {
        SegcoreConfig::default_config().set_enable_geometry_cache(true);
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk_fid);
        auto geo_fid = schema->AddDebugField("geo", DataType::GEOMETRY);

        auto make_wkb = [](const char* wkt) {
            return Geometry(GetThreadLocalGEOSContext(), wkt).to_wkb_string();
        };
        const std::vector<std::string> wkbs = {
            make_wkb("POINT(1 1)"),
            make_wkb("POINT(50 50)"),
        };
        std::vector<int64_t> pks = {0, 1};
        auto pk_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        pk_field->FillFieldData(pks.data(), 2);
        auto geo_field =
            storage::CreateFieldData(DataType::GEOMETRY, DataType::NONE, false);
        geo_field->FillFieldData(wkbs.data(), wkbs.size());

        RawFieldFiles files;
        auto segment = CreateSealedSegment(schema);
        segment->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
        segment->LoadFieldData(files.Prepare(geo_fid, {geo_field}));
        ASSERT_NE(segment->GetGeometryCache(geo_fid), nullptr);

        auto single_gis = std::make_shared<expr::GISFunctionFilterExpr>(
            expr::ColumnInfo(geo_fid, DataType::GEOMETRY),
            proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
            "POLYGON((0 0, 5 0, 5 5, 0 5, 0 0))");
        single_gis->SetExprId(94301);

        // Temporarily disable ExprResCacheManager so RawExprCacheAdapter does
        // not mask PhyGISFunctionFilterExpr's own SimpleGeometryCache path.
        ExprResCacheManager::SetEnabled(false);
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(2);
        auto res = EvaluateFilter(single_gis, segment.get(), 2, explain);
        ExpectHitRows(res, {0}, "single GIS predicate via SimpleGeometryCache");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        EXPECT_EQ(ConditionAt(node, 0).raw_scan_segments(), 1);
        const auto attrs = AttributesOf(ConditionAt(node, 0));
        const auto ctrs = CountersOf(ConditionAt(node, 0));
        EXPECT_EQ(attrs.at("decline_reason"), "no_index");
        EXPECT_EQ(ctrs.at("idx_scan"), 0);
        EXPECT_EQ(ctrs.at("raw_scan"), 2);
        EXPECT_EQ(ctrs.at("rows_out"), 1);
    }
}

TEST(MultiScalarIndexExprTest,
     ExplainGrowingSegmentReasonAndInternalFilterFold) {
    const int64_t row_count = 4;
    const std::vector<int64_t> ids = {1, 2, 3, 4};
    const std::vector<int64_t> vals = {10, 20, 30, 40};
    std::vector<int64_t> row_ids = {0, 1, 2, 3};
    std::vector<uint64_t> timestamps = {1, 2, 3, 4};

    auto base_schema = std::make_shared<Schema>();
    auto pk_fid = base_schema->AddDebugField("id", DataType::INT64);
    base_schema->set_primary_field_id(pk_fid);
    auto val_fid = base_schema->AddDebugField("val", DataType::INT64);

    auto base_insert = std::make_shared<InsertRecordProto>();
    base_insert->mutable_fields_data()->AddAllocated(
        CreateDataArrayFrom(
            ids.data(), nullptr, row_count, (*base_schema)[pk_fid])
            .release());
    base_insert->mutable_fields_data()->AddAllocated(
        CreateDataArrayFrom(
            vals.data(), nullptr, row_count, (*base_schema)[val_fid])
            .release());
    base_insert->set_num_rows(row_count);

    auto growing = CreateGrowingSegment(base_schema, empty_index_meta);
    auto offset = growing->PreInsert(row_count);
    growing->Insert(
        offset, row_count, row_ids.data(), timestamps.data(), base_insert);

    // 1. Growing segment raw fallback reports growing_segments=1 and reason="growing".
    {
        auto val_ge = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::GreaterEqual,
            Int64Literal(20),
            std::vector<proto::plan::GenericValue>());
        val_ge->SetExprId(95001);

        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res = EvaluateFilter(val_ge, growing.get(), row_count, explain);
        ExpectHitRows(res, {1, 2, 3}, "growing raw fallback val >= 20");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        EXPECT_EQ(node.group().segments(), 1);
        EXPECT_EQ(node.group().sealed_segments(), 0);
        EXPECT_EQ(node.group().growing_segments(), 1);
        ASSERT_EQ(ConditionCount(node), 1);
        const auto& cond = ConditionAt(node, 0);
        EXPECT_EQ(cond.raw_scan_segments(), 1);
        ASSERT_EQ(cond.reasons_size(), 1);
        EXPECT_EQ(cond.reasons(0).reason(), "growing");
        EXPECT_EQ(cond.reasons(0).raw_scan(), row_count);
    }

    // 2. Growing segment PkIndex hit reports used(family="pk") rather than "growing".
    {
        auto pk_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(pk_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            Int64Literal(2),
            std::vector<proto::plan::GenericValue>());
        pk_eq->SetExprId(95002);

        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res = EvaluateFilter(pk_eq, growing.get(), row_count, explain);
        ExpectHitRows(res, {1}, "growing PkIndex id == 2");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        EXPECT_EQ(node.group().growing_segments(), 1);
        ASSERT_EQ(ConditionCount(node), 1);
        const auto& cond = ConditionAt(node, 0);
        EXPECT_EQ(cond.raw_scan_segments(), 0);
        EXPECT_EQ(cond.reasons_size(), 0);
        ASSERT_EQ(cond.used_size(), 1);
        EXPECT_EQ(cond.used(0).family(), "pk");
        EXPECT_EQ(cond.used(0).idx_scan(), row_count);
    }

    // 3a. Unfiltered Retrieve on a plain (non-TTL) collection skips the
    // synthetic AlwaysTrueExpr FilterBitsNode and emits EXPLAIN_OP_MVCC only.
    {
        auto always_true = std::make_shared<expr::AlwaysTrueExpr>();
        auto filter_node = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, always_true);
        auto mvcc_node = std::make_shared<plan::MvccNode>(
            "2", std::vector<plan::PlanNodePtr>{filter_node});

        auto retrieve_plan = std::make_unique<query::RetrievePlan>(base_schema);
        retrieve_plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
        retrieve_plan->plan_node_->plannodes_ = mvcc_node;
        retrieve_plan->plan_node_->limit_ = Unlimited;
        retrieve_plan->plan_node_->plan_options_.explain_level =
            proto::plan::ExplainLevel::ExplainLevelSummary;
        retrieve_plan->mode_ = query::RetrieveMode::Candidates;

        auto res = growing->Retrieve(nullptr,
                                     retrieve_plan.get(),
                                     MAX_TIMESTAMP,
                                     /*limit_size=*/4096,
                                     /*ignore_non_pk=*/true,
                                     folly::CancellationToken(),
                                     /*consistency_level=*/0,
                                     /*collection_ttl=*/0,
                                     /*entity_ttl_physical_time_us=*/0);
        ASSERT_NE(res, nullptr);
        EXPECT_EQ(res->offset_size(), row_count);

        proto::explain::ExecutionExplain seg_explain;
        ASSERT_TRUE(seg_explain.ParseFromString(res->explain()));
        ASSERT_EQ(seg_explain.group().operators_size(), 1);
        EXPECT_EQ(seg_explain.group().operators(0).kind(),
                  proto::explain::EXPLAIN_OP_MVCC);
    }

    // 3b. Entity TTL FilterBitsNode physically scans/filters expired rows and
    // reports honestly as EXPLAIN_OP_FILTER (4 -> 3) ahead of EXPLAIN_OP_MVCC
    // (3 -> 3) rather than disguising TTL scan cost inside MVCC.
    {
        auto ttl_schema = std::make_shared<Schema>();
        auto ttl_pk_fid = ttl_schema->AddDebugField("id", DataType::INT64);
        ttl_schema->set_primary_field_id(ttl_pk_fid);
        auto ttl_fid = ttl_schema->AddDebugField(
            "ttl", DataType::INT64, /*nullable=*/true);
        ttl_schema->set_ttl_field_id(ttl_fid);

        // Row 0 expired (500 < 1000), rows 1..3 alive.
        const std::vector<int64_t> ttl_vals = {
            500LL, 9999999999LL, 9999999999LL, 9999999999LL};
        bool ttl_valid[4] = {true, true, true, false};

        auto ttl_insert = std::make_shared<InsertRecordProto>();
        ttl_insert->mutable_fields_data()->AddAllocated(
            CreateDataArrayFrom(
                ids.data(), nullptr, row_count, (*ttl_schema)[ttl_pk_fid])
                .release());
        ttl_insert->mutable_fields_data()->AddAllocated(
            CreateDataArrayFrom(
                ttl_vals.data(), ttl_valid, row_count, (*ttl_schema)[ttl_fid])
                .release());
        ttl_insert->set_num_rows(row_count);

        auto ttl_growing = CreateGrowingSegment(ttl_schema, empty_index_meta);
        auto ttl_off = ttl_growing->PreInsert(row_count);
        ttl_growing->Insert(
            ttl_off, row_count, row_ids.data(), timestamps.data(), ttl_insert);

        auto always_true = std::make_shared<expr::AlwaysTrueExpr>();
        auto filter_node = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, always_true);
        auto mvcc_node = std::make_shared<plan::MvccNode>(
            "2", std::vector<plan::PlanNodePtr>{filter_node});

        auto retrieve_plan = std::make_unique<query::RetrievePlan>(ttl_schema);
        retrieve_plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
        retrieve_plan->plan_node_->plannodes_ = mvcc_node;
        retrieve_plan->plan_node_->limit_ = Unlimited;
        retrieve_plan->plan_node_->plan_options_.explain_level =
            proto::plan::ExplainLevel::ExplainLevelSummary;
        retrieve_plan->mode_ = query::RetrieveMode::Candidates;

        auto res = ttl_growing->Retrieve(nullptr,
                                         retrieve_plan.get(),
                                         MAX_TIMESTAMP,
                                         /*limit_size=*/4096,
                                         /*ignore_non_pk=*/true,
                                         folly::CancellationToken(),
                                         /*consistency_level=*/0,
                                         /*collection_ttl=*/0,
                                         /*entity_ttl_physical_time_us=*/1000);
        ASSERT_NE(res, nullptr);
        EXPECT_EQ(res->offset_size(), 3);

        proto::explain::ExecutionExplain seg_explain;
        ASSERT_TRUE(seg_explain.ParseFromString(res->explain()));
        EXPECT_EQ(seg_explain.group().growing_segments(), 1);
        ASSERT_EQ(seg_explain.group().operators_size(), 2);
        const auto& filter_op = seg_explain.group().operators(0);
        EXPECT_EQ(filter_op.kind(), proto::explain::EXPLAIN_OP_FILTER);
        EXPECT_EQ(filter_op.rows_in(), row_count);
        EXPECT_EQ(filter_op.rows_out(), 3);
        EXPECT_EQ(filter_op.conditions_size(), 0);
        const auto& mvcc_op = seg_explain.group().operators(1);
        EXPECT_EQ(mvcc_op.kind(), proto::explain::EXPLAIN_OP_MVCC);
        EXPECT_EQ(mvcc_op.rows_in(), 3);
        EXPECT_EQ(mvcc_op.rows_out(), 3);
        EXPECT_EQ(mvcc_op.conditions_size(), 0);
    }
}

TEST(MultiScalarIndexExprTest, ExplainBitmapInputMaskAndNullableValidity) {
    constexpr int64_t row_count = 4;
    const std::vector<int64_t> ids = {0, 1, 2, 3};
    // Row 0: 10, Row 1: 20, Row 2: NULL, Row 3: 30.
    const std::vector<int64_t> vals = {10, 20, 999, 30};
    bool valid[4] = {true, true, false, true};
    std::vector<int64_t> row_ids = {0, 1, 2, 3};
    std::vector<uint64_t> timestamps = {1, 2, 3, 4};

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto val_fid =
        schema->AddDebugField("val", DataType::INT64, /*nullable=*/true);

    auto insert = std::make_shared<InsertRecordProto>();
    insert->mutable_fields_data()->AddAllocated(
        CreateDataArrayFrom(ids.data(), nullptr, row_count, (*schema)[pk_fid])
            .release());
    insert->mutable_fields_data()->AddAllocated(
        CreateDataArrayFrom(vals.data(), valid, row_count, (*schema)[val_fid])
            .release());
    insert->set_num_rows(row_count);

    auto growing = CreateGrowingSegment(schema, empty_index_meta);
    auto off = growing->PreInsert(row_count);
    growing->Insert(off, row_count, row_ids.data(), timestamps.data(), insert);

    // val != 10: row 0 -> FALSE, row 1 -> TRUE, row 2 (NULL) -> UNKNOWN, row 3 -> TRUE.
    // With bitmap_input selecting {row 0, row 1, row 2} (3 active rows),
    // rows_in must be 3 and rows_out must be 1 (row 1 only; NULL row 2 and
    // masked-out row 3 must not be counted as hits).
    auto ne_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(val_fid, DataType::INT64, {}, /*nullable=*/true),
        proto::plan::OpType::NotEqual,
        Int64Literal(10),
        std::vector<proto::plan::GenericValue>());
    ne_expr->SetExprId(96001);

    auto explain =
        std::make_shared<milvus::exec::ExplainRecorder>(row_count,
                                                        /*is_growing=*/true);
    auto qc = std::make_shared<milvus::exec::QueryContext>(
        DEAFULT_QUERY_ID, growing.get(), row_count, MAX_TIMESTAMP);
    qc->set_read_schema(schema);
    qc->set_explain(explain);
    milvus::exec::ExecContext ec(qc.get());
    ec.set_explain(explain);
    std::vector<expr::TypedExprPtr> filters{ne_expr};
    milvus::exec::ExprSet exprs(filters, &ec, /*null_rejecting=*/true);

    TargetBitmap mask(row_count, false);
    mask.set(0);
    mask.set(1);
    mask.set(2);
    milvus::exec::EvalCtx eval_ctx(&ec);
    eval_ctx.set_bitmap_input(std::move(mask));
    std::vector<VectorPtr> results;
    exprs.Eval(0, 1, true, eval_ctx, results);

    proto::explain::ExecutionExplain node;
    ASSERT_TRUE(node.ParseFromString(explain->Finish()));
    ASSERT_EQ(ConditionCount(node), 1);
    const auto ctrs = CountersOf(ConditionAt(node, 0));
    EXPECT_EQ(ctrs.at("rows_in"), 3);
    EXPECT_EQ(ctrs.at("rows_out"), 1);
    EXPECT_LE(ctrs.at("rows_out"), ctrs.at("rows_in"));
}

TEST(MultiScalarIndexExprTest,
     ExplainCompoundWholeFilterCacheHitAndPureIterativeZeroCandidates) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto a_fid = schema->AddDebugField("a", DataType::INT64);
    auto b_fid = schema->AddDebugField("b", DataType::INT64);

    const std::vector<int64_t> ids = {0, 1, 2, 3};
    const std::vector<int64_t> a_vals = {10, 20, 30, 40};
    const std::vector<int64_t> b_vals = {5, 25, 15, 35};
    auto pk_data = std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    pk_data->FillFieldData(ids.data(), ids.size());
    auto a_data = std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    a_data->FillFieldData(a_vals.data(), a_vals.size());
    auto b_data = std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    b_data->FillFieldData(b_vals.data(), b_vals.size());

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(pk_fid, {pk_data}));
    segment->LoadFieldData(files.Prepare(a_fid, {a_data}));
    segment->LoadFieldData(files.Prepare(b_fid, {b_data}));

    auto a_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(a_fid, DataType::INT64),
        proto::plan::OpType::Equal,
        Int64Literal(20));
    a_eq->SetExprId(97001);
    auto b_gt = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(b_fid, DataType::INT64),
        proto::plan::OpType::GreaterThan,
        Int64Literal(30));
    b_gt->SetExprId(97002);
    auto or_expr = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::Or, a_eq, b_gt);

    // 1. Compound OR whole-filter cache hit records "cached" on all child leaves
    //    without fabricating per-leaf rows_in / rows_out or marking skipped.
    {
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(
            ids.size(), /*is_growing=*/false);
        explain->RegisterOp(0, proto::explain::EXPLAIN_OP_FILTER);
        explain->SetOpRows(0, 4, 2);
        explain->MarkOpCached(0);

        auto qc = std::make_shared<milvus::exec::QueryContext>(
            DEAFULT_QUERY_ID, segment.get(), ids.size(), MAX_TIMESTAMP);
        qc->set_read_schema(schema);
        qc->set_explain(explain);
        milvus::exec::ExecContext ec(qc.get());
        ec.set_op_step(0);
        std::vector<expr::TypedExprPtr> filters{or_expr};
        milvus::exec::ExprSet exprs(filters, &ec, /*null_rejecting=*/true);

        milvus::exec::RecordWholeFilterCacheHitExplain(
            exprs.exprs(), explain.get(), 4, 2);

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 2);
        for (int idx = 0; idx < 2; ++idx) {
            const auto& cond = ConditionAt(node, idx);
            EXPECT_EQ(cond.segments(), 1);
            EXPECT_EQ(cond.skipped_segments(), 0);
            EXPECT_EQ(cond.rows_in(), 0);
            EXPECT_EQ(cond.rows_out(), 0);
            ASSERT_EQ(cond.reasons_size(), 1);
            EXPECT_EQ(cond.reasons(0).reason(), "cached");
            EXPECT_EQ(cond.reasons(0).segments(), 1);
        }
    }

    // 2. Filter operator with 0 candidate batches marks child leaves entered so
    //    Finish() emits skipped_segments = 1.
    {
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(
            ids.size(), /*is_growing=*/false);
        explain->RegisterOp(0, proto::explain::EXPLAIN_OP_FILTER);
        explain->SetOpRows(0, 0, 0);

        auto qc = std::make_shared<milvus::exec::QueryContext>(
            DEAFULT_QUERY_ID, segment.get(), ids.size(), MAX_TIMESTAMP);
        qc->set_read_schema(schema);
        qc->set_explain(explain);
        milvus::exec::ExecContext ec(qc.get());
        ec.set_op_step(0);
        std::vector<expr::TypedExprPtr> filters{or_expr};
        milvus::exec::ExprSet exprs(filters, &ec, /*null_rejecting=*/true);

        milvus::exec::MarkExplainEvalEntered(exprs.exprs(), explain.get());

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 2);
        for (int idx = 0; idx < 2; ++idx) {
            const auto& cond = ConditionAt(node, idx);
            EXPECT_EQ(cond.segments(), 1);
            EXPECT_EQ(cond.skipped_segments(), 1);
        }
    }
}

TEST(MultiScalarIndexExprTest,
     ExplainFactBasedOffsetIndexUsageSubscriptReasonAndOrdinals) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto opt_i8_fid =
        schema->AddDebugField("opt_i8", DataType::INT8, /*nullable=*/true);
    auto arr_fid =
        schema->AddDebugField("tags", DataType::ARRAY, DataType::INT64);

    constexpr int64_t row_count = 4;
    const std::vector<int64_t> ids = {0, 1, 2, 3};
    const std::vector<int8_t> i8_vals = {10, 20, 30, 40};
    bool i8_valid[row_count] = {true, false, true, true};

    std::vector<proto::schema::ScalarField> arrays(row_count);
    arrays[0].mutable_long_data()->add_data(10);
    arrays[1].mutable_long_data()->add_data(20);
    arrays[2].mutable_long_data()->add_data(10);
    arrays[3].mutable_long_data()->add_data(30);
    std::vector<milvus::Array> arr_vals;
    for (const auto& sa : arrays) {
        arr_vals.emplace_back(sa);
    }
    auto arr_chunk =
        std::make_shared<FieldData<milvus::Array>>(DataType::ARRAY, false);
    arr_chunk->FillFieldData(arr_vals.data(), row_count);

    auto insert_data = std::make_unique<InsertRecordProto>();
    insert_data->mutable_fields_data()->AddAllocated(
        CreateDataArrayFrom(ids.data(), nullptr, row_count, (*schema)[pk_fid])
            .release());
    insert_data->mutable_fields_data()->AddAllocated(
        CreateDataArrayFrom(
            i8_vals.data(), i8_valid, row_count, (*schema)[opt_i8_fid])
            .release());
    auto* arr_fd = insert_data->add_fields_data();
    arr_fd->set_field_id(arr_fid.get());
    arr_fd->set_field_name("tags");
    arr_fd->set_type(proto::schema::DataType::Array);
    arr_fd->mutable_scalars()->mutable_array_data()->set_element_type(
        proto::schema::DataType::Int64);
    for (const auto& sa : arrays) {
        *arr_fd->mutable_scalars()->mutable_array_data()->add_data() = sa;
    }
    insert_data->set_num_rows(row_count);

    GeneratedData generated;
    generated.schema_ = schema;
    generated.raw_ = insert_data.release();
    generated.row_ids_ = {0, 1, 2, 3};
    generated.timestamps_ = {0, 1, 2, 3};
    auto segment = CreateSealedWithFieldDataLoaded(schema, generated);

    auto i8_index_field =
        std::make_shared<FieldData<int8_t>>(DataType::INT8, true);
    uint8_t valid_bits = 0b00001101;
    i8_index_field->FillFieldData(i8_vals.data(), &valid_bits, row_count, 0);

    constexpr int64_t kI8SortId = 98001;
    constexpr int64_t kArrInvId = 98002;
    InstallIndexWithId(*segment,
                       opt_i8_fid,
                       DataType::INT8,
                       kI8SortId,
                       BuildIndex(opt_i8_fid,
                                  DataType::INT8,
                                  milvus::index::ASCENDING_SORT,
                                  {i8_index_field}));
    InstallIndexWithId(*segment,
                       arr_fid,
                       DataType::ARRAY,
                       kArrInvId,
                       BuildIndex(arr_fid,
                                  DataType::ARRAY,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {arr_chunk},
                                  Config::object(),
                                  DataType::INT64));

    // 1. Array subscript tags[0] == 10 cannot use non-positional array inverted
    // index -> decline_reason="unsupported_op" (NOT "type_mismatch").
    {
        auto sub_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(
                arr_fid, DataType::ARRAY, DataType::INT64, {"0"}, false),
            proto::plan::OpType::Equal,
            Int64Literal(10),
            std::vector<proto::plan::GenericValue>());
        sub_eq->SetExprId(98101);

        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res = EvaluateFilter(sub_eq, segment.get(), row_count, explain);
        ExpectHitRows(res, {0, 2}, "tags[0] == 10");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        EXPECT_EQ(AttributesOf(ConditionAt(node, 0)).at("decline_reason"),
                  "unsupported_op");
    }

    // 2. NullExpr IS NULL and nullable overflow UnaryRange (opt_i8 < -200)
    // under offset_input both use the index validity bitmap (used_index=true,
    // raw_scan_segments=0) instead of misreporting "unusable".
    FixedVector<int32_t> offsets = {0, 1, 2};
    {
        auto is_null = std::make_shared<expr::NullExpr>(
            expr::ColumnInfo(opt_i8_fid, DataType::INT8, {}, true),
            proto::plan::NullExpr_NullOp_IsNull);
        is_null->SetExprId(98102);
        auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           is_null);
        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res = milvus::test::gen_filter_res(plan.get(),
                                                segment.get(),
                                                row_count,
                                                MAX_TIMESTAMP,
                                                &offsets,
                                                explain);
        ExpectHitRows(res, {1}, "indexed nullable opt_i8 IS NULL by offsets");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto& cond = ConditionAt(node, 0);
        EXPECT_EQ(cond.raw_scan_segments(), 0);
        EXPECT_EQ(cond.reasons_size(), 0);
        ASSERT_EQ(cond.used_size(), 1);
        EXPECT_EQ(cond.used(0).index_id(), kI8SortId);
        EXPECT_EQ(cond.idx_scan(), 3);
        EXPECT_EQ(cond.raw_scan(), 0);
    }
    {
        // Underflow < -200 evaluates to FALSE for valid rows and NULL for NULL
        // rows via the index validity bitmap.
        auto underflow = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(opt_i8_fid, DataType::INT8, {}, true),
            proto::plan::OpType::LessThan,
            Int64Literal(-200),
            std::vector<proto::plan::GenericValue>());
        underflow->SetExprId(98103);
        auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           underflow);
        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res = milvus::test::gen_filter_res(plan.get(),
                                                segment.get(),
                                                row_count,
                                                MAX_TIMESTAMP,
                                                &offsets,
                                                explain);
        ASSERT_NE(res, nullptr);

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto& cond = ConditionAt(node, 0);
        EXPECT_EQ(cond.raw_scan_segments(), 0);
        EXPECT_EQ(cond.reasons_size(), 0);
        ASSERT_EQ(cond.used_size(), 1);
        EXPECT_EQ(cond.used(0).index_id(), kI8SortId);
    }
    {
        // Sequential (non-offset) nullable underflow also uses
        // ProcessIndexChunksForValid() and reports index usage.
        auto seq_underflow = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(opt_i8_fid, DataType::INT8, {}, true),
            proto::plan::OpType::LessThan,
            Int64Literal(-200),
            std::vector<proto::plan::GenericValue>());
        seq_underflow->SetExprId(98104);
        auto explain =
            std::make_shared<milvus::exec::ExplainRecorder>(row_count);
        auto res =
            EvaluateFilter(seq_underflow, segment.get(), row_count, explain);
        ASSERT_NE(res, nullptr);

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto& cond = ConditionAt(node, 0);
        EXPECT_EQ(cond.raw_scan_segments(), 0);
        EXPECT_EQ(cond.reasons_size(), 0);
        ASSERT_EQ(cond.used_size(), 1);
        EXPECT_EQ(cond.used(0).index_id(), kI8SortId);
    }

    // 3. Same-kind multi-stage operators receive sequential ordinals (0, 1).
    {
        milvus::exec::ExplainRecorder rec(10);
        rec.RegisterOp(0, proto::explain::EXPLAIN_OP_PROJECT);
        rec.SetOpRows(0, 10, 10);
        rec.RegisterOp(1, proto::explain::EXPLAIN_OP_FILTER);
        rec.SetOpRows(1, 10, 4);
        rec.RegisterOp(2, proto::explain::EXPLAIN_OP_PROJECT);
        rec.SetOpRows(2, 4, 4);

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(rec.Finish()));
        ASSERT_EQ(node.group().operators_size(), 3);
        EXPECT_EQ(node.group().operators(0).kind(),
                  proto::explain::EXPLAIN_OP_PROJECT);
        EXPECT_EQ(node.group().operators(0).ordinal(), 0);
        EXPECT_EQ(node.group().operators(1).kind(),
                  proto::explain::EXPLAIN_OP_FILTER);
        EXPECT_EQ(node.group().operators(1).ordinal(), 0);
        EXPECT_EQ(node.group().operators(2).kind(),
                  proto::explain::EXPLAIN_OP_PROJECT);
        EXPECT_EQ(node.group().operators(2).ordinal(), 1);
    }
}

TEST(MultiScalarIndexExprTest,
     ExplainOnOffEquivalenceAndStrictHintReasonIsolation) {
    // 1.DeclineReason enum ordering: post-pin IndexUnusable outranks pre-pin
    // gate declines (such as JsonPathNotCovered).
    static_assert(DeclineReason::IndexUnusable >
                  DeclineReason::LiteralNotSupported);
    static_assert(DeclineReason::LiteralNotSupported >
                  DeclineReason::CandidatesNeedRefine);
    static_assert(DeclineReason::CandidatesNeedRefine >
                  DeclineReason::ValueTypeMismatch);
    static_assert(DeclineReason::ValueTypeMismatch >
                  DeclineReason::CapabilityMismatch);
    static_assert(DeclineReason::CapabilityMismatch >
                  DeclineReason::JsonPathNotCovered);

    using milvus::exec::ExprResCacheManager;
    auto& mgr = ExprResCacheManager::Instance();
    const bool prev_enabled = ExprResCacheManager::IsEnabled();
    ExprResCacheManager::SetEnabled(true);
    mgr.Clear();
    mgr.SetCapacityBytes(2ULL << 20);
    auto restore = folly::makeGuard([&] {
        mgr.Clear();
        ExprResCacheManager::SetEnabled(prev_enabled);
    });

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto val_fid = schema->AddDebugField("val", DataType::INT64);
    auto str_fid = schema->AddDebugField("str", DataType::VARCHAR);
    auto json_fid = schema->AddDebugField("j", DataType::JSON);

    const std::vector<int64_t> vals = {10, 20, 30, 40, 50, 60};
    const std::vector<std::string> strs = {
        "alpha_beta_0",
        "alpha_only_1",
        "beta_only_2",
        "alpha_beta_3",
        "other_row_4",
        "alpha_beta_5",
    };
    const std::vector<std::string> jsons = {
        R"({"a": {"x": 1}, "other": 1})",
        R"({"a": {"x": 2}, "other": 2})",
        R"({"a": {"x": 3}, "other": 3})",
        R"({"a": {"x": 4}, "other": 4})",
        R"({"a": {"x": 5}, "other": 5})",
        R"({"a": {"x": 6}, "other": 6})",
    };
    const int64_t n = static_cast<int64_t>(vals.size());

    auto pk_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    pk_field->FillFieldData(vals.data(), n);
    auto val_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    val_field->FillFieldData(vals.data(), n);
    auto str_field = milvus::test::expr_index::StringField(strs);
    auto json_field = milvus::test::expr_index::JsonField(jsons);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
    segment->LoadFieldData(files.Prepare(val_fid, {val_field}));
    segment->LoadFieldData(files.Prepare(str_fid, {str_field}));
    segment->LoadFieldData(files.Prepare(json_fid, {json_field}));

    constexpr int64_t kValSortId = 99201;
    constexpr int64_t kStrNgramId = 99202;
    constexpr int64_t kJsonOtherId = 99203;
    constexpr int64_t kJsonFlatAId = 99204;

    InstallIndexWithId(*segment,
                       val_fid,
                       DataType::INT64,
                       kValSortId,
                       BuildIndex(val_fid,
                                  DataType::INT64,
                                  milvus::index::ASCENDING_SORT,
                                  {val_field}));
    InstallIndexWithId(*segment,
                       str_fid,
                       DataType::VARCHAR,
                       kStrNgramId,
                       BuildIndex(str_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {str_field},
                                  {{milvus::index::MIN_GRAM, 3},
                                   {milvus::index::MAX_GRAM, 4}}));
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
                       kJsonFlatAId,
                       std::move(broken_json_a),
                       {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "DOUBLE"}});

    // 2. Whole-filter cache hit in FilterBitsNode prefetch phase produces
    // identical output bitmaps and feature bits whether explain is off or on.
    {
        auto gt = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::GreaterThan,
            Int64Literal(30),
            std::vector<proto::plan::GenericValue>());
        gt->SetExprId(99210);
        auto filter_plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, gt);

        auto run_whole_filter = [&](bool with_explain) {
            milvus::query::PlanOptions opts;
            opts.explain_level =
                with_explain ? proto::plan::ExplainLevel::ExplainLevelSummary
                             : proto::plan::ExplainLevel::ExplainLevelNone;
            opts.feature_recorder = std::make_shared<FeatureRecorder>();
            auto explain =
                with_explain
                    ? std::make_shared<milvus::exec::ExplainRecorder>(n)
                    : nullptr;
            auto fragment = plan::PlanFragment(filter_plan);
            auto qc = std::make_shared<milvus::exec::QueryContext>(
                DEAFULT_QUERY_ID, segment.get(), n, MAX_TIMESTAMP, 0, 0, opts);
            qc->set_read_schema(schema);
            qc->set_read_snapshot(segment->CaptureReadSnapshot());
            qc->set_enable_expr_cache(true);
            qc->set_enable_sub_expr_cache_write(false);
            qc->set_explain(explain);
            auto row =
                ExecPlanNodeVisitor::ExecuteTask(fragment, std::move(qc));
            EXPECT_NE(row, nullptr);
            auto col = std::dynamic_pointer_cast<ColumnVector>(row->child(0));
            return std::make_tuple(col, opts.feature_recorder->Bits(), explain);
        };

        mgr.Clear();
        auto [cold_off_col, cold_off_bits, _1] = run_whole_filter(false);
        auto [warm_off_col, warm_off_bits, _2] = run_whole_filter(false);
        auto [warm_on_col, warm_on_bits, warm_explain] = run_whole_filter(true);

        ExpectSameFilterResult(
            cold_off_col, warm_off_col, "whole-filter cache cold vs warm off");
        ExpectSameFilterResult(
            warm_off_col, warm_on_col, "whole-filter cache warm off vs on");
        EXPECT_TRUE(HasFeatureBit(warm_off_bits, FeatureBit::ExprCacheHit));
        EXPECT_EQ(warm_off_bits, warm_on_bits);

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(warm_explain->Finish()));
        ASSERT_EQ(node.group().operators_size(), 1);
        EXPECT_EQ(node.group().operators(0).cached_segments(), 1);
    }

    // 3. Fused PhyLikeConjunctExpr short-circuited by an empty upstream mask
    // before Phase 1 produces identical results and feature bits with explain
    // off vs on, and reports skipped_segments=1 when explain is on.
    {
        auto empty_gt = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::GreaterThan,
            Int64Literal(1000),
            std::vector<proto::plan::GenericValue>());
        empty_gt->SetExprId(99220);

        proto::plan::GenericValue pat_a;
        pat_a.set_string_val("alpha");
        auto like_a = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(str_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat_a,
            std::vector<proto::plan::GenericValue>());
        like_a->SetExprId(99221);

        proto::plan::GenericValue pat_b;
        pat_b.set_string_val("beta");
        auto like_b = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(str_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat_b,
            std::vector<proto::plan::GenericValue>());
        like_b->SetExprId(99222);

        auto and_likes = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, like_a, like_b);
        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, empty_gt, and_likes);

        mgr.Clear();
        uint64_t bits_off = 0;
        auto res_off =
            EvaluateWithFeatures(schema, segment.get(), n, conj, bits_off);
        EXPECT_FALSE(HasFeatureBit(bits_off, FeatureBit::ScalarIndexNgram));

        milvus::query::PlanOptions opts_on;
        opts_on.explain_level = proto::plan::ExplainLevel::ExplainLevelSummary;
        opts_on.feature_recorder = std::make_shared<FeatureRecorder>();
        auto explain_on = std::make_shared<milvus::exec::ExplainRecorder>(n);
        auto res_on =
            EvaluateFilter(conj, segment.get(), n, explain_on, opts_on);
        ExpectSameFilterResult(
            res_off, res_on, "empty-mask PhyLikeConjunctExpr off vs on");
        EXPECT_EQ(bits_off, opts_on.feature_recorder->Bits());

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain_on->Finish()));
        ASSERT_EQ(ConditionCount(node), 3);
        for (int i = 0; i < ConditionCount(node); ++i) {
            const auto& c = ConditionAt(node, i);
            if (c.expr_id() == 99221 || c.expr_id() == 99222) {
                EXPECT_EQ(c.skipped_segments(), 1);
                EXPECT_EQ(c.idx_scan(), 0);
            }
        }
    }

    // 4. Post-pin IndexUnusable outranks pre-pin JsonPathNotCovered in explain
    // and reports the identical "index_unusable" strict error with explain off
    // or on.
    {
        auto json_a_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
            proto::plan::OpType::Equal,
            Int64Literal(1),
            std::vector<proto::plan::GenericValue>());
        json_a_eq->SetExprId(99230);

        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(json_a_eq, segment.get(), n, explain);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        EXPECT_EQ(AttributesOf(ConditionAt(node, 0)).at("decline_reason"),
                  "unusable");

        milvus::query::PlanOptions strict_opts;
        strict_opts.index_hint_strict = true;
        strict_opts.index_hints = {
            {.field_id = json_fid.get(), .index_id = kJsonFlatAId}};

        for (bool with_explain : {false, true}) {
            auto strict_explain =
                with_explain
                    ? std::make_shared<milvus::exec::ExplainRecorder>(n)
                    : nullptr;
            try {
                (void)EvaluateFilter(
                    json_a_eq, segment.get(), n, strict_explain, strict_opts);
                FAIL() << "expected strict index_hints rejection";
            } catch (const SegcoreError& err) {
                EXPECT_NE(std::string(err.what()).find("unusable"),
                          std::string::npos)
                    << err.what();
            }
        }
    }
}

TEST(MultiScalarIndexExprTest, ExplainFmIndexCostGuardAndConstantFoldedReason) {
    auto schema = std::make_shared<Schema>();
    auto varchar_fid = schema->AddDebugField("title", DataType::VARCHAR);
    auto json_fid = schema->AddDebugField("meta", DataType::JSON);

    auto str_field = milvus::test::expr_index::StringField(kVarCharValues);
    const std::vector<std::string> jsons(kVarCharValues.size(),
                                         R"({"big": 42})");
    auto json_field = milvus::test::expr_index::JsonField(jsons);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(varchar_fid, {str_field}));
    segment->LoadFieldData(files.Prepare(json_fid, {json_field}));

    InstallIndexWithId(*segment,
                       varchar_fid,
                       DataType::VARCHAR,
                       99301,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::FMINDEX_INDEX_TYPE,
                                  {str_field}));
    InstallIndexWithId(
        *segment,
        json_fid,
        DataType::JSON,
        99302,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/big"}, {JSON_CAST_TYPE, "DOUBLE"}}),
        {{JSON_PATH, "/big"}, {JSON_CAST_TYPE, "DOUBLE"}});

    const auto n = static_cast<int64_t>(kVarCharValues.size());

    // 1. High-hit FMINDEX cost-guard decline reports "unusable" (not
    //    "unsupported_literal") in explain.
    {
        auto inner_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            StringLiteral("beta"));
        inner_expr->SetExprId(99310);

        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        ExpectHitRows(EvaluateFilter(inner_expr, segment.get(), n, explain),
                      {2, 3, 6},
                      "FMINDEX cost-guard fallback matches raw scan");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto& cond = ConditionAt(node, 0);
        EXPECT_EQ(cond.used_size(), 0);
        EXPECT_EQ(cond.raw_scan_segments(), 1);
        EXPECT_EQ(AttributesOf(cond).at("decline_reason"), "unusable");
    }

    // 2. Constant-folded empty JSON IN [] reports "constant_folded" with
    //    zero idx_scan, zero raw_scan, and raw_scan_segments == 0.
    {
        auto empty_in = std::make_shared<expr::TermFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"big"}),
            std::vector<proto::plan::GenericValue>{});
        empty_in->SetExprId(99311);

        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        ExpectHitRows(EvaluateFilter(empty_in, segment.get(), n, explain),
                      {},
                      "empty JSON IN [] constant-folded to empty");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto& cond = ConditionAt(node, 0);
        EXPECT_EQ(cond.used_size(), 0);
        EXPECT_EQ(cond.raw_scan_segments(), 0);
        EXPECT_EQ(cond.idx_scan(), 0);
        EXPECT_EQ(cond.raw_scan(), 0);
        EXPECT_EQ(AttributesOf(cond).at("decline_reason"), "constant_folded");
    }
}

TEST(MultiScalarIndexExprTest, ExplainPerHintDiagnostics) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto val_fid = schema->AddDebugField("val", DataType::INT64);
    auto title_fid = schema->AddDebugField("title", DataType::VARCHAR);
    auto json_fid = schema->AddDebugField("meta", DataType::JSON);

    const auto n = static_cast<int64_t>(kVarCharValues.size());
    std::vector<int64_t> pks(n);
    std::iota(pks.begin(), pks.end(), 1);
    auto pk_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    pk_field->FillFieldData(pks.data(), pks.size());
    auto val_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    val_field->FillFieldData(kInt64Values.data(), kInt64Values.size());
    auto title_field = milvus::test::expr_index::StringField(kVarCharValues);
    const std::vector<std::string> jsons(n, R"({"big": 42, "other": 1})");
    auto json_field = milvus::test::expr_index::JsonField(jsons);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
    segment->LoadFieldData(files.Prepare(val_fid, {val_field}));
    segment->LoadFieldData(files.Prepare(title_fid, {title_field}));
    segment->LoadFieldData(files.Prepare(json_fid, {json_field}));

    constexpr int64_t kValSortId = 99401;
    constexpr int64_t kTitleInvId = 99402;
    constexpr int64_t kTitleNg4Id = 99403;
    constexpr int64_t kTitleNg2Id = 99404;
    constexpr int64_t kTitleFmId = 99405;
    constexpr int64_t kJsonBigId = 99406;
    constexpr int64_t kJsonOtherId = 99407;
    constexpr int64_t kUnloadedId = 99499;

    InstallIndexWithId(*segment,
                       val_fid,
                       DataType::INT64,
                       kValSortId,
                       BuildIndex(val_fid,
                                  DataType::INT64,
                                  milvus::index::ASCENDING_SORT,
                                  {val_field}));
    InstallIndexWithId(*segment,
                       title_fid,
                       DataType::VARCHAR,
                       kTitleInvId,
                       BuildIndex(title_fid,
                                  DataType::VARCHAR,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {title_field}));
    InstallIndexWithId(
        *segment,
        title_fid,
        DataType::VARCHAR,
        kTitleNg4Id,
        BuildIndex(
            title_fid,
            DataType::VARCHAR,
            milvus::index::NGRAM_INDEX_TYPE,
            {title_field},
            {{milvus::index::MIN_GRAM, 4}, {milvus::index::MAX_GRAM, 5}}),
        {{milvus::index::MIN_GRAM, "4"}, {milvus::index::MAX_GRAM, "5"}});
    InstallIndexWithId(
        *segment,
        title_fid,
        DataType::VARCHAR,
        kTitleNg2Id,
        BuildIndex(
            title_fid,
            DataType::VARCHAR,
            milvus::index::NGRAM_INDEX_TYPE,
            {title_field},
            {{milvus::index::MIN_GRAM, 2}, {milvus::index::MAX_GRAM, 4}}),
        {{milvus::index::MIN_GRAM, "2"}, {milvus::index::MAX_GRAM, "4"}});
    InstallIndexWithId(*segment,
                       title_fid,
                       DataType::VARCHAR,
                       kTitleFmId,
                       BuildIndex(title_fid,
                                  DataType::VARCHAR,
                                  milvus::index::FMINDEX_INDEX_TYPE,
                                  {title_field}));
    InstallIndexWithId(
        *segment,
        json_fid,
        DataType::JSON,
        kJsonBigId,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/big"}, {JSON_CAST_TYPE, "DOUBLE"}}),
        {{JSON_PATH, "/big"}, {JSON_CAST_TYPE, "DOUBLE"}});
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

    auto expect_hint_used = [](const proto::explain::ExplainHintStats& h,
                               int64_t expected_id) {
        EXPECT_EQ(h.index_id(), expected_id);
        EXPECT_EQ(h.used_segments(), 1);
        EXPECT_EQ(h.unused_size(), 0);
    };
    auto expect_hint_unused = [](const proto::explain::ExplainHintStats& h,
                                 int64_t expected_id,
                                 const std::string& expected_reason) {
        EXPECT_EQ(h.index_id(), expected_id);
        EXPECT_EQ(h.used_segments(), 0);
        ASSERT_EQ(h.unused_size(), 1) << "index_id=" << expected_id;
        EXPECT_EQ(h.unused(0).reason(), expected_reason)
            << "index_id=" << expected_id;
        EXPECT_EQ(h.unused(0).segments(), 1);
    };

    // 1. Fallback chain ["idx_ng4", "idx_ng2"] on long pattern -> rank-0 used,
    //    rank-1 superseded.
    {
        auto like_long = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(title_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            StringLiteral("alpha"));
        like_long->SetExprId(99410);
        milvus::query::PlanOptions opts;
        opts.index_hints = {{title_fid.get(), kTitleNg4Id},
                            {title_fid.get(), kTitleNg2Id}};
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(like_long, segment.get(), n, explain, opts);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(node.group().hints_size(), 2);
        expect_hint_used(node.group().hints(0), kTitleNg4Id);
        expect_hint_unused(node.group().hints(1), kTitleNg2Id, "superseded");
    }

    // 2. Fallback chain ["idx_ng4", "idx_ng2"] on short pattern "%al%" ->
    //    rank-0 unsupported_literal, rank-1 used.
    {
        auto like_short = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(title_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            StringLiteral("al"));
        like_short->SetExprId(99411);
        milvus::query::PlanOptions opts;
        opts.index_hints = {{title_fid.get(), kTitleNg4Id},
                            {title_fid.get(), kTitleNg2Id}};
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(like_short, segment.get(), n, explain, opts);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(node.group().hints_size(), 2);
        expect_hint_unused(
            node.group().hints(0), kTitleNg4Id, "unsupported_literal");
        expect_hint_used(node.group().hints(1), kTitleNg2Id);
    }

    // 3. Multi-clause same-column query (title == "prefix_alpha" AND
    //    title LIKE "%al%") with ["idx_inv", "idx_ng4"] -> idx_inv used on ==,
    //    while idx_ng4 folds (CapabilityMismatch, LiteralNotSupported) to
    //    unsupported_literal.
    {
        auto eq_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(title_fid, DataType::VARCHAR),
            proto::plan::OpType::Equal,
            StringLiteral("prefix_alpha"));
        eq_expr->SetExprId(99412);
        auto short_like = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(title_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            StringLiteral("al"));
        short_like->SetExprId(99413);
        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, eq_expr, short_like);
        milvus::query::PlanOptions opts;
        opts.index_hints = {{title_fid.get(), kTitleInvId},
                            {title_fid.get(), kTitleNg4Id}};
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(conj, segment.get(), n, explain, opts);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(node.group().hints_size(), 2);
        expect_hint_used(node.group().hints(0), kTitleInvId);
        expect_hint_unused(
            node.group().hints(1), kTitleNg4Id, "unsupported_literal");
    }

    // 4. Sibling takeover (title == "prefix_alpha" with soft hint ["idx_ng4",
    //    "idx_unloaded"]) -> leaf uses idx_inv, while hints report
    //    unsupported_op and not_loaded respectively.
    {
        auto eq_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(title_fid, DataType::VARCHAR),
            proto::plan::OpType::Equal,
            StringLiteral("prefix_alpha"));
        eq_expr->SetExprId(99414);
        milvus::query::PlanOptions opts;
        opts.index_hints = {{title_fid.get(), kTitleNg4Id},
                            {title_fid.get(), kUnloadedId}};
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(eq_expr, segment.get(), n, explain, opts);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        ASSERT_EQ(ConditionAt(node, 0).used_size(), 1);
        EXPECT_EQ(ConditionAt(node, 0).used(0).index_id(), kTitleInvId);
        ASSERT_EQ(node.group().hints_size(), 2);
        expect_hint_unused(
            node.group().hints(0), kTitleNg4Id, "unsupported_op");
        expect_hint_unused(node.group().hints(1), kUnloadedId, "not_loaded");
    }

    // 5. FMINDEX cost-guard fallback when fmindex is top hint -> unusable
    //    (with no other hint) or superseded/unusable when solitary.
    {
        RawFieldFiles fm_files;
        auto fm_seg = CreateSealedSegment(schema);
        fm_seg->LoadFieldData(fm_files.Prepare(pk_fid, {pk_field}));
        fm_seg->LoadFieldData(fm_files.Prepare(title_fid, {title_field}));
        InstallIndexWithId(*fm_seg,
                           title_fid,
                           DataType::VARCHAR,
                           kTitleFmId,
                           BuildIndex(title_fid,
                                      DataType::VARCHAR,
                                      milvus::index::FMINDEX_INDEX_TYPE,
                                      {title_field}));
        auto high_hit_like = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(title_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            StringLiteral("beta"));
        high_hit_like->SetExprId(99415);
        milvus::query::PlanOptions opts;
        opts.index_hints = {{title_fid.get(), kTitleFmId}};
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(high_hit_like, fm_seg.get(), n, explain, opts);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(node.group().hints_size(), 1);
        expect_hint_unused(node.group().hints(0), kTitleFmId, "unusable");
    }

    // 6. Short-circuited conjunction branch, constant-folded leaf, growing
    //    segment, and whole-filter cache hit.
    {
        auto empty_lhs = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::LessThan,
            Int64Literal(0));
        empty_lhs->SetExprId(99416);
        auto skipped_rhs = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(title_fid, DataType::VARCHAR),
            proto::plan::OpType::Equal,
            StringLiteral("prefix_alpha"));
        skipped_rhs->SetExprId(99417);
        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, empty_lhs, skipped_rhs);
        milvus::query::PlanOptions opts;
        opts.index_hints = {{val_fid.get(), kValSortId},
                            {title_fid.get(), kTitleInvId}};
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(conj, segment.get(), n, explain, opts);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(node.group().hints_size(), 2);
        expect_hint_used(node.group().hints(0), kValSortId);
        expect_hint_unused(node.group().hints(1), kTitleInvId, "skipped");
    }
    {
        auto empty_in = std::make_shared<expr::TermFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"big"}),
            std::vector<proto::plan::GenericValue>{});
        empty_in->SetExprId(99418);
        milvus::query::PlanOptions opts;
        opts.index_hints = {{json_fid.get(), kJsonBigId}};
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(empty_in, segment.get(), n, explain, opts);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(node.group().hints_size(), 1);
        expect_hint_unused(
            node.group().hints(0), kJsonBigId, "constant_folded");
    }
    {
        auto grow_schema = std::make_shared<Schema>();
        auto grow_pk_fid = grow_schema->AddDebugField("id", DataType::INT64);
        grow_schema->set_primary_field_id(grow_pk_fid);
        auto grow_val_fid = grow_schema->AddDebugField("val", DataType::INT64);
        const std::vector<int64_t> ids = {1, 2, 3, 4};
        const std::vector<int64_t> vals = {10, 20, 30, 40};
        std::vector<int64_t> row_ids = {0, 1, 2, 3};
        std::vector<uint64_t> timestamps = {1, 2, 3, 4};
        auto grow_insert = std::make_shared<InsertRecordProto>();
        grow_insert->mutable_fields_data()->AddAllocated(
            CreateDataArrayFrom(
                ids.data(), nullptr, 4, (*grow_schema)[grow_pk_fid])
                .release());
        grow_insert->mutable_fields_data()->AddAllocated(
            CreateDataArrayFrom(
                vals.data(), nullptr, 4, (*grow_schema)[grow_val_fid])
                .release());
        grow_insert->set_num_rows(4);
        auto growing_seg = CreateGrowingSegment(grow_schema, empty_index_meta);
        auto offset = growing_seg->PreInsert(4);
        growing_seg->Insert(
            offset, 4, row_ids.data(), timestamps.data(), grow_insert);

        auto val_gt = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(grow_val_fid, DataType::INT64),
            proto::plan::OpType::GreaterThan,
            Int64Literal(20));
        val_gt->SetExprId(99419);
        milvus::query::PlanOptions opts;
        opts.index_hints = {{grow_val_fid.get(), kValSortId}};
        auto growing_explain =
            std::make_shared<milvus::exec::ExplainRecorder>(4, true);
        (void)EvaluateFilter(
            val_gt, growing_seg.get(), 4, growing_explain, opts);
        proto::explain::ExecutionExplain growing_node;
        ASSERT_TRUE(growing_node.ParseFromString(growing_explain->Finish()));
        ASSERT_EQ(growing_node.group().hints_size(), 1);
        expect_hint_unused(
            growing_node.group().hints(0), kValSortId, "growing");
    }
    {
        using milvus::exec::ExprResCacheManager;
        auto& mgr = ExprResCacheManager::Instance();
        const bool prev_enabled = ExprResCacheManager::IsEnabled();
        ExprResCacheManager::SetEnabled(true);
        mgr.Clear();
        mgr.SetCapacityBytes(2ULL << 20);
        auto restore = folly::makeGuard([&] {
            mgr.Clear();
            ExprResCacheManager::SetEnabled(prev_enabled);
        });

        auto val_gt = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::GreaterThan,
            Int64Literal(45));
        val_gt->SetExprId(99420);
        auto filter_plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, val_gt);
        auto run_cached = [&]() {
            milvus::query::PlanOptions opts;
            opts.explain_level = proto::plan::ExplainLevel::ExplainLevelSummary;
            opts.index_hints = {{val_fid.get(), kValSortId},
                                {title_fid.get(), kTitleInvId}};
            auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
            auto fragment = plan::PlanFragment(filter_plan);
            auto qc = std::make_shared<milvus::exec::QueryContext>(
                DEAFULT_QUERY_ID, segment.get(), n, MAX_TIMESTAMP, 0, 0, opts);
            qc->set_read_schema(schema);
            qc->set_read_snapshot(segment->CaptureReadSnapshot());
            qc->set_enable_expr_cache(true);
            qc->set_enable_sub_expr_cache_write(false);
            qc->set_explain(explain);
            (void)ExecPlanNodeVisitor::ExecuteTask(fragment, std::move(qc));
            proto::explain::ExecutionExplain node;
            EXPECT_TRUE(node.ParseFromString(explain->Finish()));
            return node;
        };
        auto first = run_cached();
        ASSERT_EQ(first.group().hints_size(), 2);
        expect_hint_used(first.group().hints(0), kValSortId);
        auto second = run_cached();
        ASSERT_EQ(second.group().hints_size(), 2);
        expect_hint_unused(second.group().hints(0), kValSortId, "cached");
        // Sibling hint not referenced in this FilterBitsNode must not be
        // polluted with "cached".
        expect_hint_unused(
            second.group().hints(1), kTitleInvId, "unreferenced");
    }

    // 7. ValueLookup expressions (CompareExpr / BinaryArithOpEvalRangeExpr),
    //    multi-path JSON short-circuit, and multi-clause fallback failure not
    //    masked by Superseded.
    {
        auto cmp =
            std::make_shared<expr::CompareExpr>(val_fid,
                                                pk_fid,
                                                DataType::INT64,
                                                DataType::INT64,
                                                proto::plan::OpType::Equal);
        cmp->SetExprId(99421);
        milvus::query::PlanOptions opts;
        opts.index_hints = {{val_fid.get(), kValSortId}};
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(cmp, segment.get(), n, explain, opts);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(node.group().hints_size(), 1);
        expect_hint_unused(node.group().hints(0), kValSortId, "unsupported_op");

        auto arith = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            proto::plan::ArithOpType::Add,
            Int64Literal(50),
            Int64Literal(10));
        arith->SetExprId(99422);
        auto arith_explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(arith, segment.get(), n, arith_explain, opts);
        proto::explain::ExecutionExplain arith_node;
        ASSERT_TRUE(arith_node.ParseFromString(arith_explain->Finish()));
        ASSERT_EQ(arith_node.group().hints_size(), 1);
        expect_hint_unused(
            arith_node.group().hints(0), kValSortId, "unsupported_op");
    }
    {
        auto json_miss = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"other"}),
            proto::plan::OpType::Equal,
            Int64Literal(999));
        json_miss->SetExprId(99423);
        auto json_big = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"big"}),
            proto::plan::OpType::Equal,
            Int64Literal(42));
        json_big->SetExprId(99424);
        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, json_miss, json_big);
        milvus::query::PlanOptions opts;
        opts.index_hints = {{json_fid.get(), kJsonBigId}};
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(conj, segment.get(), n, explain, opts);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(node.group().hints_size(), 1);
        expect_hint_unused(node.group().hints(0), kJsonBigId, "skipped");
    }
    {
        auto like_long = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(title_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            StringLiteral("alpha"));
        like_long->SetExprId(99425);
        auto like_one_char = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(title_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            StringLiteral("a"));
        like_one_char->SetExprId(99426);
        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, like_long, like_one_char);
        milvus::query::PlanOptions opts;
        opts.index_hints = {{title_fid.get(), kTitleNg4Id},
                            {title_fid.get(), kTitleNg2Id}};
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        (void)EvaluateFilter(conj, segment.get(), n, explain, opts);
        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(node.group().hints_size(), 2);
        expect_hint_used(node.group().hints(0), kTitleNg4Id);
        expect_hint_unused(
            node.group().hints(1), kTitleNg2Id, "unsupported_literal");
    }
}

TEST(MultiScalarIndexExprTest,
     ExecuteAllAtOnceZeroCopyColumnRecordsExplainAndHints) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto val_fid = schema->AddDebugField("val", DataType::INT64);
    auto nullable_fid =
        schema->AddDebugField("nullable_val", DataType::INT64, true);

    const std::vector<int64_t> pks = {1, 2, 3, 4};
    const std::vector<int64_t> vals = {10, 20, 30, 40};
    const std::vector<int64_t> nullable_vals = {10, 10, 30, 10};
    const uint8_t nullable_valid_mask = 0b1101;  // row 1 is NULL
    const int64_t n = static_cast<int64_t>(pks.size());

    auto pk_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    pk_field->FillFieldData(pks.data(), pks.size());
    auto val_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    val_field->FillFieldData(vals.data(), vals.size());
    auto nullable_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, true);
    nullable_field->FillFieldData(
        nullable_vals.data(), &nullable_valid_mask, nullable_vals.size(), 0);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
    segment->LoadFieldData(files.Prepare(val_fid, {val_field}));
    segment->LoadFieldData(files.Prepare(nullable_fid, {nullable_field}));

    constexpr int64_t kValInvId = 95001;
    constexpr int64_t kNullValInvId = 95002;
    InstallIndexWithId(*segment,
                       val_fid,
                       DataType::INT64,
                       kValInvId,
                       BuildIndex(val_fid,
                                  DataType::INT64,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {val_field}));
    InstallIndexWithId(*segment,
                       nullable_fid,
                       DataType::INT64,
                       kNullValInvId,
                       BuildIndex(nullable_fid,
                                  DataType::INT64,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {nullable_field}));

    // 1. Point equality under FilterBitsNode SetExecuteAllAtOnce() hits
    //    FullIndexValidity() + SharedPosting -> zero-copy cached.column.
    {
        auto eq_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            Int64Literal(20));
        eq_expr->SetExprId(99501);
        milvus::query::PlanOptions opts;
        opts.index_hints = {{val_fid.get(), kValInvId}};
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        auto res = EvaluateFilter(eq_expr, segment.get(), n, explain, opts);
        ExpectHitRows(res, {1}, "val == 20");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 1);
        const auto& cond = ConditionAt(node, 0);
        EXPECT_EQ(cond.rows_in(), n);
        EXPECT_EQ(cond.rows_out(), 1);
        EXPECT_EQ(cond.idx_scan(), n);
        EXPECT_EQ(cond.raw_scan(), 0);
        EXPECT_EQ(cond.reasons_size(), 0);
        ASSERT_EQ(cond.used_size(), 1);
        EXPECT_EQ(cond.used(0).index_id(), kValInvId);
        EXPECT_EQ(cond.used(0).idx_scan(), n);
        ASSERT_EQ(node.group().hints_size(), 1);
        EXPECT_EQ(node.group().hints(0).used_segments(), 1);
        EXPECT_EQ(node.group().hints(0).unused_size(), 0);
    }

    // 2. Range + nullable point conjunction under SetExecuteAllAtOnce() hits
    //    BorrowColumn() with AllValid and Mixed shared validity inside AND.
    {
        auto range_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::GreaterThan,
            Int64Literal(15));
        range_expr->SetExprId(99502);
        auto nullable_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(nullable_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            Int64Literal(10));
        nullable_eq->SetExprId(99503);
        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, range_expr, nullable_eq);

        milvus::query::PlanOptions opts;
        opts.index_hints = {{val_fid.get(), kValInvId},
                            {nullable_fid.get(), kNullValInvId}};
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        auto res = EvaluateFilter(conj, segment.get(), n, explain, opts);
        ExpectHitRows(res, {3}, "val > 15 AND nullable_val == 10");

        proto::explain::ExecutionExplain node;
        ASSERT_TRUE(node.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(node), 2);
        for (int i = 0; i < 2; ++i) {
            const auto& cond = ConditionAt(node, i);
            EXPECT_GT(cond.rows_in(), 0);
            EXPECT_EQ(cond.idx_scan(), cond.rows_in());
            EXPECT_EQ(cond.raw_scan(), 0);
            EXPECT_EQ(cond.reasons_size(), 0);
            ASSERT_EQ(cond.used_size(), 1);
            EXPECT_EQ(cond.used(0).idx_scan(), cond.rows_in());
        }
        ASSERT_EQ(node.group().hints_size(), 2);
        EXPECT_EQ(node.group().hints(0).used_segments(), 1);
        EXPECT_EQ(node.group().hints(1).used_segments(), 1);
    }

    // 3. Leaf-level ExprResCacheManager lifecycle under SetExecuteAllAtOnce():
    //    miss 1 (un-admitted BorrowColumn) -> used;
    //    miss 2 (admitted PutAdmitted) -> used;
    //    run 3 (warm leaf cache hit) -> reason "cached" + hint unused "cached".
    {
        using milvus::exec::ExprResCacheManager;
        auto& mgr = ExprResCacheManager::Instance();
        const bool prev_enabled = ExprResCacheManager::IsEnabled();
        ExprResCacheManager::SetEnabled(true);
        milvus::exec::CacheConfig cfg;
        cfg.mode = milvus::exec::CacheMode::Memory;
        cfg.mem_max_bytes = 2ULL << 20;
        cfg.compression_enabled = false;
        cfg.admission_threshold = 2;
        cfg.mem_min_eval_duration_us = 0;
        ASSERT_TRUE(mgr.SetConfig(cfg));
        mgr.Clear();
        auto restore = folly::makeGuard([&] {
            mgr.Clear();
            milvus::exec::CacheConfig default_cfg;
            default_cfg.mode = milvus::exec::CacheMode::Memory;
            default_cfg.mem_max_bytes = 2ULL << 20;
            mgr.SetConfig(default_cfg);
            mgr.Clear();
            ExprResCacheManager::SetEnabled(prev_enabled);
        });

        auto leaf_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::GreaterThan,
            Int64Literal(25));
        leaf_expr->SetExprId(99504);
        auto filter_plan = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, leaf_expr);

        auto run_leaf_only_cache = [&]() {
            milvus::query::PlanOptions opts;
            opts.explain_level = proto::plan::ExplainLevel::ExplainLevelSummary;
            opts.index_hints = {{val_fid.get(), kValInvId}};
            auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
            auto fragment = plan::PlanFragment(filter_plan);
            auto qc = std::make_shared<milvus::exec::QueryContext>(
                DEAFULT_QUERY_ID, segment.get(), n, MAX_TIMESTAMP, 0, 0, opts);
            qc->set_read_schema(schema);
            qc->set_read_snapshot(segment->CaptureReadSnapshot());
            // Keep whole-FilterBitsNode cache off so leaf GetOrCompute is
            // exercised directly across un-admitted, admitted, and hit runs.
            qc->set_enable_expr_cache(false);
            qc->set_explain(explain);
            (void)ExecPlanNodeVisitor::ExecuteTask(fragment, std::move(qc));
            proto::explain::ExecutionExplain node;
            EXPECT_TRUE(node.ParseFromString(explain->Finish()));
            return node;
        };

        auto miss1 = run_leaf_only_cache();
        ASSERT_EQ(ConditionCount(miss1), 1);
        ASSERT_EQ(ConditionAt(miss1, 0).used_size(), 1);
        EXPECT_EQ(ConditionAt(miss1, 0).used(0).index_id(), kValInvId);
        EXPECT_EQ(ConditionAt(miss1, 0).idx_scan(), n);
        ASSERT_EQ(miss1.group().hints_size(), 1);
        EXPECT_EQ(miss1.group().hints(0).used_segments(), 1);

        auto miss2 = run_leaf_only_cache();
        ASSERT_EQ(ConditionCount(miss2), 1);
        ASSERT_EQ(ConditionAt(miss2, 0).used_size(), 1);
        EXPECT_EQ(ConditionAt(miss2, 0).used(0).index_id(), kValInvId);
        ASSERT_EQ(miss2.group().hints_size(), 1);
        EXPECT_EQ(miss2.group().hints(0).used_segments(), 1);

        auto warm = run_leaf_only_cache();
        ASSERT_EQ(ConditionCount(warm), 1);
        EXPECT_EQ(ConditionAt(warm, 0).used_size(), 0);
        EXPECT_EQ(ConditionAt(warm, 0).idx_scan(), 0);
        EXPECT_EQ(ConditionAt(warm, 0).rows_out(), 2);
        ASSERT_EQ(ConditionAt(warm, 0).reasons_size(), 1);
        EXPECT_EQ(ConditionAt(warm, 0).reasons(0).reason(), "cached");
        ASSERT_EQ(warm.group().hints_size(), 1);
        EXPECT_EQ(warm.group().hints(0).used_segments(), 0);
        ASSERT_EQ(warm.group().hints(0).unused_size(), 1);
        EXPECT_EQ(warm.group().hints(0).unused(0).reason(), "cached");
    }
}

TEST(MultiScalarIndexExprTest, ExplainLeafTimingAndSkippedPrefetchAttribution) {
    // 1. Recorder-level exact nanosecond serialization, multi-operand eval_time
    // suppression on individual operand sub-items, prefetch_wait_time clamping,
    // and skipped-leaf prefetch_time.
    {
        milvus::exec::ExplainRecorder explain(1000);
        explain.RegisterOp(0, proto::explain::EXPLAIN_OP_FILTER);
        explain.SetDefaultFilterStep(0);
        explain.RegisterLeaf(10, FieldId(101), 0);
        explain.RegisterLeaf(20, FieldId(102), 0);
        explain.MarkEvalEntered(10);
        explain.MarkEvalEntered(20);

        explain.RecordDecision(FieldId(101),
                               10,
                               /*used_index=*/true,
                               5001,
                               "sort",
                               false,
                               "",
                               milvus::exec::DeclineReason::None);
        explain.RecordDecision(FieldId(102),
                               10,
                               /*used_index=*/false,
                               0,
                               "",
                               false,
                               "",
                               milvus::exec::DeclineReason::NoIndexOnField);
        explain.AddRows(10, 1000, 0);
        explain.AddLeafEvalNs(10, 1500);
        explain.AddLeafPrefetchNs(10, 499);  // sub-microsecond ns preserved

        // Short-circuited leaf 20: never evaluated, no RecordDecision, but
        // background PrefetchAsync spent 8400 ns.
        explain.AddLeafPrefetchNs(20, 8400);
        explain.AddOpTimeNs(0, 12600);
        explain.AddOpPrefetchWaitNs(0, 7600);

        proto::explain::ExecutionExplain seg_node;
        ASSERT_TRUE(seg_node.ParseFromString(explain.Finish()));
        ASSERT_EQ(seg_node.group().operators_size(), 1);
        const auto& op_node = seg_node.group().operators(0);
        EXPECT_EQ(op_node.time().sum_ns(), 12600);
        EXPECT_EQ(op_node.prefetch_wait_time().sum_ns(), 7600);
        ASSERT_EQ(op_node.conditions_size(), 2);

        const auto& cond0 = op_node.conditions(0);
        EXPECT_EQ(cond0.expr_id(), 10);
        EXPECT_EQ(cond0.eval_time().sum_ns(), 1500);
        EXPECT_EQ(cond0.prefetch_time().sum_ns(), 499);
        ASSERT_EQ(cond0.used_size(), 1);
        ASSERT_EQ(cond0.reasons_size(), 1);
        EXPECT_FALSE(cond0.used(0).has_eval_time());
        EXPECT_FALSE(cond0.reasons(0).has_eval_time());

        const auto& cond1 = op_node.conditions(1);
        EXPECT_EQ(cond1.expr_id(), 20);
        EXPECT_EQ(cond1.skipped_segments(), 1);
        EXPECT_FALSE(cond1.has_eval_time());
        EXPECT_EQ(cond1.prefetch_time().sum_ns(), 8400);
    }

    // 1b. Delegated operator time transfers directly on signed time_ns;
    // whole-filter cache hits preserve operator lookup time while omitting
    // leaf eval_time for both multi-leaf and bare single-leaf filters (the
    // bare single leaf still preserves sub-path rows).
    {
        milvus::exec::ExplainRecorder delegated(500);
        delegated.RegisterOp(0, proto::explain::EXPLAIN_OP_VECTOR_SEARCH);
        delegated.RegisterOp(1, proto::explain::EXPLAIN_OP_GROUP_BY);
        delegated.SetOpRows(0, 500, 10);
        delegated.SetOpRows(1, 10, 5);
        delegated.AddOpTimeNs(0, 2000);
        delegated.RecordDelegatedTimeNs(0, 1, 6000);
        delegated.AddOpTimeNs(1, 9000);
        delegated.AddOpPrefetchWaitNs(1, 2000);

        proto::explain::ExecutionExplain d_out;
        ASSERT_TRUE(d_out.ParseFromString(delegated.Finish()));
        ASSERT_EQ(d_out.group().operators_size(), 2);
        const auto& vs = d_out.group().operators(0);
        const auto& gb = d_out.group().operators(1);
        EXPECT_EQ(vs.kind(), proto::explain::EXPLAIN_OP_VECTOR_SEARCH);
        EXPECT_EQ(vs.time().sum_ns(), 8000);
        EXPECT_EQ(gb.kind(), proto::explain::EXPLAIN_OP_GROUP_BY);
        EXPECT_EQ(gb.time().sum_ns(), 3000);
        EXPECT_EQ(gb.prefetch_wait_time().sum_ns(), 2000);

        milvus::exec::ExplainRecorder cached_op(500);
        cached_op.RegisterOp(0, proto::explain::EXPLAIN_OP_FILTER);
        cached_op.SetDefaultFilterStep(0);
        cached_op.SetOpRows(0, 500, 42);
        cached_op.MarkOpCached(0);
        cached_op.AddOpTimeNs(0, 9000);
        // Simulate multi-leaf whole-filter cache hit: RecordDecision(Cached) +
        // MarkLeafWholeFilterCached without AddRows.
        cached_op.RegisterLeaf(31, FieldId(101), 0);
        cached_op.RegisterLeaf(32, FieldId(102), 0);
        for (auto [eid, fid] : {std::pair{int64_t{31}, FieldId(101)},
                                std::pair{int64_t{32}, FieldId(102)}}) {
            cached_op.RecordDecision(fid,
                                     eid,
                                     false,
                                     0,
                                     "",
                                     false,
                                     "",
                                     milvus::exec::DeclineReason::Cached);
            cached_op.MarkLeafWholeFilterCached(eid);
        }

        proto::explain::ExecutionExplain c_out;
        ASSERT_TRUE(c_out.ParseFromString(cached_op.Finish()));
        ASSERT_EQ(c_out.group().operators_size(), 1);
        const auto& cop = c_out.group().operators(0);
        EXPECT_TRUE(cop.has_time());
        EXPECT_EQ(cop.time().sum_ns(), 9000);
        EXPECT_EQ(cop.prefetch_wait_time().sum_ns(), 0);
        ASSERT_EQ(cop.conditions_size(), 2);
        for (int i = 0; i < cop.conditions_size(); ++i) {
            const auto& cond = cop.conditions(i);
            EXPECT_FALSE(cond.has_eval_time());
            ASSERT_EQ(cond.reasons_size(), 1);
            EXPECT_EQ(cond.reasons(0).reason(), "cached");
            EXPECT_EQ(cond.reasons(0).rows_segments(), 0);
            EXPECT_FALSE(cond.reasons(0).has_eval_time());
        }

        // Bare single-leaf whole-filter cache hit: keeps rows on both condition
        // and cached reason while omitting unmeasured leaf eval_time.
        milvus::exec::ExplainRecorder bare_cached_op(500);
        bare_cached_op.RegisterOp(0, proto::explain::EXPLAIN_OP_FILTER);
        bare_cached_op.SetDefaultFilterStep(0);
        bare_cached_op.SetOpRows(0, 500, 42);
        bare_cached_op.MarkOpCached(0);
        bare_cached_op.AddOpTimeNs(0, 4500);
        bare_cached_op.RegisterLeaf(41, FieldId(101), 0);
        bare_cached_op.RecordDecision(FieldId(101),
                                      41,
                                      false,
                                      0,
                                      "",
                                      false,
                                      "",
                                      milvus::exec::DeclineReason::Cached);
        bare_cached_op.AddRows(41, 500, 42);
        bare_cached_op.MarkLeafWholeFilterCached(41);

        proto::explain::ExecutionExplain bc_out;
        ASSERT_TRUE(bc_out.ParseFromString(bare_cached_op.Finish()));
        ASSERT_EQ(bc_out.group().operators_size(), 1);
        const auto& bcop = bc_out.group().operators(0);
        EXPECT_EQ(bcop.time().sum_ns(), 4500);
        ASSERT_EQ(bcop.conditions_size(), 1);
        const auto& bcond = bcop.conditions(0);
        EXPECT_EQ(bcond.skipped_segments(), 0);
        EXPECT_EQ(bcond.rows_in(), 500);
        EXPECT_EQ(bcond.rows_out(), 42);
        EXPECT_FALSE(bcond.has_eval_time());
        ASSERT_EQ(bcond.reasons_size(), 1);
        EXPECT_EQ(bcond.reasons(0).reason(), "cached");
        EXPECT_EQ(bcond.reasons(0).rows_segments(), 1);
        EXPECT_EQ(bcond.reasons(0).rows_in(), 500);
        EXPECT_EQ(bcond.reasons(0).rows_out(), 42);
        EXPECT_FALSE(bcond.reasons(0).has_eval_time());
    }

    // 2. End-to-end Driver Retrieve with async prefetch records operator time,
    // prefetch_wait_time, and leaf eval_time/prefetch_time without data races.
    {
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk_fid);
        auto val_fid = schema->AddDebugField("val", DataType::INT64);

        const int64_t row_count = 256;
        std::vector<int64_t> ids(row_count);
        std::vector<int64_t> vals(row_count);
        for (int64_t i = 0; i < row_count; ++i) {
            ids[i] = i;
            vals[i] = i * 10;
        }
        std::vector<int64_t> ts(row_count, 1);
        auto ts_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        ts_field->FillFieldData(ts.data(), row_count);
        auto pk_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        pk_field->FillFieldData(ids.data(), row_count);
        auto val_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        val_field->FillFieldData(vals.data(), row_count);

        RawFieldFiles files;
        auto segment = CreateSealedSegment(schema);
        segment->LoadFieldData(files.Prepare(TimestampFieldID, {ts_field}));
        segment->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
        segment->LoadFieldData(files.Prepare(val_fid, {val_field}));

        auto pred = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::LessThan,
            Int64Literal(100),
            std::vector<proto::plan::GenericValue>());
        pred->SetExprId(93001);

        auto filter_node =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, pred);
        auto mvcc_node = std::make_shared<plan::MvccNode>(
            "2", std::vector<plan::PlanNodePtr>{filter_node});
        auto retrieve_plan = std::make_unique<query::RetrievePlan>(schema);
        retrieve_plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
        retrieve_plan->plan_node_->plannodes_ = mvcc_node;
        retrieve_plan->plan_node_->limit_ = Unlimited;
        retrieve_plan->plan_node_->plan_options_.explain_level =
            proto::plan::ExplainLevelSummary;
        retrieve_plan->mode_ = query::RetrieveMode::Candidates;

        auto ret = segment->Retrieve(nullptr,
                                     retrieve_plan.get(),
                                     MAX_TIMESTAMP,
                                     /*limit_size=*/4096,
                                     /*ignore_non_pk=*/true,
                                     folly::CancellationToken(),
                                     /*consistency_level=*/0,
                                     /*collection_ttl=*/0,
                                     /*entity_ttl_physical_time_us=*/0);
        ASSERT_NE(ret, nullptr);
        EXPECT_EQ(ret->offset_size(), 10);

        proto::explain::ExecutionExplain seg_node;
        ASSERT_TRUE(seg_node.ParseFromString(ret->explain()));
        ASSERT_EQ(seg_node.group().operators_size(), 2);
        const auto& f_op = seg_node.group().operators(0);
        EXPECT_EQ(f_op.kind(), proto::explain::EXPLAIN_OP_FILTER);
        ASSERT_TRUE(f_op.has_time());
        ASSERT_TRUE(f_op.has_prefetch_wait_time());
        EXPECT_EQ(f_op.prefetch_wait_time().count(), 1);
        EXPECT_LE(f_op.prefetch_wait_time().sum_ns(), f_op.time().sum_ns());
        ASSERT_EQ(f_op.conditions_size(), 1);
        const auto& f_cond = f_op.conditions(0);
        EXPECT_EQ(f_cond.rows_in(), row_count);
        EXPECT_EQ(f_cond.rows_out(), 10);
        ASSERT_TRUE(f_cond.has_eval_time());
        EXPECT_EQ(f_cond.eval_time().count(), 1);
        EXPECT_GT(f_cond.eval_time().sum_ns(), 0);
    }

    // 3. Direct Eval() without prior WaitPrefetch/PrefetchAsync and with
    // explain disabled (nullptr) still runs DetermineExecPath() and selects the
    // scalar index on index-backed sealed segments.
    {
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk_fid);
        auto val_fid = schema->AddDebugField("val", DataType::INT64);

        const int64_t row_count = 128;
        std::vector<int64_t> ids(row_count);
        std::vector<int64_t> vals(row_count);
        for (int64_t i = 0; i < row_count; ++i) {
            ids[i] = i;
            vals[i] = i;
        }
        auto pk_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        pk_field->FillFieldData(ids.data(), row_count);
        auto val_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        val_field->FillFieldData(vals.data(), row_count);

        RawFieldFiles files;
        auto segment = CreateSealedSegment(schema);
        segment->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
        InstallIndexWithId(*segment,
                           val_fid,
                           DataType::INT64,
                           94001,
                           BuildIndex(val_fid,
                                      DataType::INT64,
                                      milvus::index::ASCENDING_SORT,
                                      {val_field}));

        auto qc = std::make_shared<milvus::exec::QueryContext>(
            DEAFULT_QUERY_ID, segment.get(), row_count, MAX_TIMESTAMP);
        qc->set_read_schema(schema);
        qc->set_read_snapshot(segment->CaptureReadSnapshot());
        milvus::exec::ExecContext ec(qc.get());

        auto range_pred = std::make_shared<expr::BinaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            Int64Literal(10),
            Int64Literal(20),
            true,
            false);
        auto in_pred = std::make_shared<expr::TermFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            std::vector<proto::plan::GenericValue>{Int64Literal(12),
                                                   Int64Literal(15)});
        for (const auto& p :
             std::vector<expr::TypedExprPtr>{range_pred, in_pred}) {
            std::vector<expr::TypedExprPtr> single{p};
            milvus::exec::ExprSet exprs_no_prefetch(single, &ec);
            milvus::exec::EvalCtx eval_ctx(&ec);
            std::vector<VectorPtr> out;
            exprs_no_prefetch.Eval(0, 1, true, eval_ctx, out);
            ASSERT_EQ(out.size(), 1);
            ASSERT_NE(out[0], nullptr);
        }
    }

    // 4. Synchronous NGRAM fusion through RawExprCacheAdapter transfers
    // WaitPrefetch() lookup/prepare duration to the unwrapped leaf rather than
    // dropping it when adapter->Eval() is bypassed, and empty offset_input keeps
    // short-circuited leaves skipped without eval_time.
    {
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk_fid);
        auto v_fid = schema->AddDebugField("v", DataType::VARCHAR);

        const int64_t n = static_cast<int64_t>(kVarCharValues.size());
        std::vector<int64_t> pks(n);
        for (int64_t i = 0; i < n; ++i) {
            pks[i] = i;
        }
        auto pk_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        pk_field->FillFieldData(pks.data(), n);
        auto v_field = milvus::test::expr_index::StringField(kVarCharValues);

        RawFieldFiles files;
        auto seg = CreateSealedSegment(schema);
        seg->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
        seg->LoadFieldData(files.Prepare(v_fid, {v_field}));
        InstallIndexWithId(*seg,
                           v_fid,
                           DataType::VARCHAR,
                           95001,
                           BuildIndex(v_fid,
                                      DataType::VARCHAR,
                                      milvus::index::NGRAM_INDEX_TYPE,
                                      {v_field},
                                      {{milvus::index::MIN_GRAM, 3},
                                       {milvus::index::MAX_GRAM, 4}}));

        using milvus::exec::ExprResCacheManager;
        auto& mgr = ExprResCacheManager::Instance();
        const bool prev_enabled = ExprResCacheManager::IsEnabled();
        ExprResCacheManager::SetEnabled(true);
        mgr.Clear();
        mgr.SetCapacityBytes(1ULL << 20);
        auto cleanup = folly::makeGuard([&]() {
            mgr.Clear();
            ExprResCacheManager::SetEnabled(prev_enabled);
        });

        proto::plan::GenericValue pat1;
        pat1.set_string_val("alpha");
        auto like1 = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(v_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat1,
            std::vector<proto::plan::GenericValue>());
        like1->SetExprId(95101);

        proto::plan::GenericValue pat2;
        pat2.set_string_val("beta");
        auto like2 = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(v_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat2,
            std::vector<proto::plan::GenericValue>());
        like2->SetExprId(95102);

        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, like1, like2);

        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        auto qc = std::make_shared<milvus::exec::QueryContext>(
            DEAFULT_QUERY_ID, seg.get(), n, MAX_TIMESTAMP);
        qc->set_read_schema(schema);
        qc->set_read_snapshot(seg->CaptureReadSnapshot());
        qc->set_enable_sub_expr_cache_write(true);
        qc->set_explain(explain);
        milvus::exec::ExecContext ec(qc.get());
        ec.set_explain(explain);
        std::vector<expr::TypedExprPtr> filters{conj};
        milvus::exec::ExprSet exprs_sync(filters, &ec, /*null_rejecting=*/true);
        exprs_sync.WaitPrefetch();
        milvus::exec::EvalCtx eval_ctx(&ec);
        auto res = milvus::exec::EvalExprSetOverAllBatches(
            exprs_sync, eval_ctx, n, "SyncFusedNgramPrepareTiming");
        (void)res;

        proto::explain::ExecutionExplain seg_node;
        ASSERT_TRUE(seg_node.ParseFromString(explain->Finish()));
        ASSERT_GE(ConditionCount(seg_node), 1);
        for (int i = 0; i < ConditionCount(seg_node); ++i) {
            const auto& c = ConditionAt(seg_node, i);
            if (c.skipped_segments() == 0) {
                EXPECT_TRUE(c.has_eval_time());
                EXPECT_GT(c.eval_time().sum_ns(), 0);
                EXPECT_GT(c.idx_scan(), 0);
            }
        }

        auto raw_pred = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(pk_fid, DataType::INT64),
            proto::plan::OpType::GreaterThan,
            Int64Literal(0),
            std::vector<proto::plan::GenericValue>());
        raw_pred->SetExprId(95201);

        {
            auto prime_qc = std::make_shared<milvus::exec::QueryContext>(
                DEAFULT_QUERY_ID, seg.get(), n, MAX_TIMESTAMP);
            prime_qc->set_read_schema(schema);
            prime_qc->set_read_snapshot(seg->CaptureReadSnapshot());
            prime_qc->set_enable_sub_expr_cache_write(true);
            milvus::exec::ExecContext prime_ec(prime_qc.get());
            std::vector<expr::TypedExprPtr> single{raw_pred};
            milvus::exec::ExprSet prime_exprs(single, &prime_ec);
            milvus::exec::EvalCtx prime_ctx(&prime_ec);
            (void)milvus::exec::EvalExprSetOverAllBatches(
                prime_exprs, prime_ctx, n, "PrimeRawExprCache");
        }

        auto zero_explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        auto zero_qc = std::make_shared<milvus::exec::QueryContext>(
            DEAFULT_QUERY_ID, seg.get(), n, MAX_TIMESTAMP);
        zero_qc->set_read_schema(schema);
        zero_qc->set_read_snapshot(seg->CaptureReadSnapshot());
        zero_qc->set_enable_sub_expr_cache_write(true);
        zero_qc->set_explain(zero_explain);
        milvus::exec::ExecContext zero_ec(zero_qc.get());
        zero_ec.set_explain(zero_explain);
        std::vector<expr::TypedExprPtr> zero_filters{raw_pred};
        milvus::exec::ExprSet zero_exprs(zero_filters, &zero_ec);
        zero_exprs.WaitPrefetch();
        milvus::exec::OffsetVector empty_offsets;
        milvus::exec::EvalCtx zero_ctx(&zero_ec, &empty_offsets);
        std::vector<VectorPtr> zero_out;
        zero_exprs.Eval(0, 1, true, zero_ctx, zero_out);

        proto::explain::ExecutionExplain zero_node;
        ASSERT_TRUE(zero_node.ParseFromString(zero_explain->Finish()));
        ASSERT_EQ(ConditionCount(zero_node), 1);
        const auto& z_cond = ConditionAt(zero_node, 0);
        EXPECT_EQ(z_cond.skipped_segments(), 1);
        EXPECT_FALSE(z_cond.has_eval_time());

        // Async PrefetchAsync attributes background lookup/DetermineExecPath
        // solely to prefetch_ns (leaving eval_ns == 0 prior to Eval), while
        // iterative offset_input Eval without PrefetchAsync captures
        // DetermineExecPath inside eval_ns.
        auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
        auto pf_explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        auto pf_qc = std::make_shared<milvus::exec::QueryContext>(
            DEAFULT_QUERY_ID, seg.get(), n, MAX_TIMESTAMP);
        pf_qc->set_read_schema(schema);
        pf_qc->set_read_snapshot(seg->CaptureReadSnapshot());
        pf_qc->set_explain(pf_explain);
        milvus::exec::ExecContext pf_ec(pf_qc.get());
        pf_ec.set_explain(pf_explain);
        auto uncached_pred = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(v_fid, DataType::VARCHAR),
            proto::plan::OpType::Equal,
            [] {
                proto::plan::GenericValue gv;
                gv.set_string_val("alpha");
                return gv;
            }(),
            std::vector<proto::plan::GenericValue>());
        uncached_pred->SetExprId(95301);
        std::vector<expr::TypedExprPtr> pf_filters{uncached_pred};
        milvus::exec::ExprSet pf_exprs(pf_filters, &pf_ec);
        pf_exprs.PrefetchAsync(pool);
        pf_exprs.WaitPrefetch();
        auto* pf_slot = pf_explain->EnsureLeafSlot(95301);
        EXPECT_GT(pf_slot->prefetch_ns.load(), 0);
        EXPECT_EQ(pf_slot->eval_ns.load(), 0);

        auto iter_explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        auto iter_qc = std::make_shared<milvus::exec::QueryContext>(
            DEAFULT_QUERY_ID, seg.get(), n, MAX_TIMESTAMP);
        iter_qc->set_read_schema(schema);
        iter_qc->set_read_snapshot(seg->CaptureReadSnapshot());
        iter_qc->set_explain(iter_explain);
        milvus::exec::ExecContext iter_ec(iter_qc.get());
        iter_ec.set_explain(iter_explain);
        milvus::exec::ExprSet iter_exprs(pf_filters, &iter_ec);
        milvus::exec::OffsetVector iter_offsets{0, 1};
        milvus::exec::EvalCtx iter_ctx(&iter_ec, &iter_offsets);
        std::vector<VectorPtr> iter_out;
        iter_exprs.Eval(0, 1, true, iter_ctx, iter_out);
        EXPECT_GT(iter_explain->EnsureLeafSlot(95301)->eval_ns.load(), 0);
    }
}

TEST(MultiScalarIndexExprTest, ZeroRowBatchesAndFusedShortCircuitTiming) {
    // 1. Zero-row batches (empty offset_input or all-false bitmap_input) on a
    // non-empty segment must not start leaf timers, flush sync-prepare time, or
    // turn skipped leaves into evaluated ones across SegmentExpr, CompareExpr,
    // AlwaysTrueExpr, and LogicalUnaryExpr (NOT).
    {
        auto schema = std::make_shared<Schema>();
        auto a_fid = schema->AddDebugField("a", DataType::INT64);
        auto b_fid = schema->AddDebugField("b", DataType::INT64);
        schema->set_primary_field_id(a_fid);

        const int64_t n = static_cast<int64_t>(kInt64Values.size());
        auto a_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        a_field->FillFieldData(kInt64Values.data(), n);
        auto b_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        b_field->FillFieldData(kInt64Values.data(), n);

        RawFieldFiles files;
        auto seg = CreateSealedSegment(schema);
        seg->LoadFieldData(files.Prepare(a_fid, {a_field}));
        seg->LoadFieldData(files.Prepare(b_fid, {b_field}));

        auto unary_pred = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(a_fid, DataType::INT64),
            proto::plan::OpType::GreaterThan,
            Int64Literal(50),
            std::vector<proto::plan::GenericValue>());
        unary_pred->SetExprId(96001);

        auto cmp_pred = std::make_shared<expr::CompareExpr>(
            a_fid, b_fid, DataType::INT64, DataType::INT64, OpType::Equal);
        cmp_pred->SetExprId(96002);

        auto always_true_pred = std::make_shared<expr::AlwaysTrueExpr>();
        always_true_pred->SetExprId(96003);

        auto not_inner = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(b_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            Int64Literal(20),
            std::vector<proto::plan::GenericValue>());
        not_inner->SetExprId(96004);
        auto not_pred = std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, not_inner);

        struct Case {
            expr::TypedExprPtr expr;
            int64_t leaf_id;
            FieldId fid;
        };
        std::vector<Case> cases = {
            {unary_pred, 96001, a_fid},
            {cmp_pred, 96002, a_fid},
            {always_true_pred, 96003, a_fid},
            {not_pred, 96004, b_fid},
        };

        for (const auto& tc : cases) {
            for (bool use_empty_offsets : {true, false}) {
                auto explain =
                    std::make_shared<milvus::exec::ExplainRecorder>(n);
                auto qc = std::make_shared<milvus::exec::QueryContext>(
                    DEAFULT_QUERY_ID, seg.get(), n, MAX_TIMESTAMP);
                qc->set_read_schema(schema);
                qc->set_read_snapshot(seg->CaptureReadSnapshot());
                qc->set_explain(explain);
                milvus::exec::ExecContext ec(qc.get());
                ec.set_explain(explain);
                std::vector<expr::TypedExprPtr> single{tc.expr};
                milvus::exec::ExprSet expr_set(single, &ec);
                expr_set.WaitPrefetch();

                milvus::exec::OffsetVector empty_offsets;
                TargetBitmap empty_mask(n, false);
                milvus::exec::EvalCtx ctx =
                    use_empty_offsets
                        ? milvus::exec::EvalCtx(&ec, &empty_offsets)
                        : milvus::exec::EvalCtx(&ec);
                if (!use_empty_offsets) {
                    ctx.set_bitmap_input(empty_mask.view());
                }
                std::vector<VectorPtr> out;
                expr_set.Eval(0, 1, true, ctx, out);

                if (use_empty_offsets) {
                    EXPECT_EQ(
                        explain->EnsureLeafSlot(tc.leaf_id)->eval_ns.load(), 0)
                        << "leaf_id=" << tc.leaf_id;
                }

                proto::explain::ExecutionExplain pb;
                ASSERT_TRUE(pb.ParseFromString(explain->Finish()));
                ASSERT_EQ(ConditionCount(pb), 1);
                const auto& cond = ConditionAt(pb, 0);
                EXPECT_EQ(cond.skipped_segments(), 1)
                    << "leaf_id=" << tc.leaf_id
                    << " empty_offsets=" << use_empty_offsets;
                EXPECT_FALSE(cond.has_eval_time())
                    << "leaf_id=" << tc.leaf_id
                    << " empty_offsets=" << use_empty_offsets;
            }
        }
    }

    // 2. Fused NGRAM LIKE conjunction attributes each predicate's own Phase 1
    // evaluation time and candidate narrowing directly to its own leaf slot,
    // while any trailing predicate after Phase 1 empties candidates remains
    // skipped without eval_time.
    {
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk_fid);
        auto v_fid = schema->AddDebugField("v", DataType::VARCHAR);

        const int64_t n = static_cast<int64_t>(kVarCharValues.size());
        std::vector<int64_t> pks(n);
        for (int64_t i = 0; i < n; ++i) {
            pks[i] = i;
        }
        auto pk_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        pk_field->FillFieldData(pks.data(), n);
        auto v_field = milvus::test::expr_index::StringField(kVarCharValues);

        RawFieldFiles files;
        auto seg = CreateSealedSegment(schema);
        seg->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
        seg->LoadFieldData(files.Prepare(v_fid, {v_field}));
        InstallIndexWithId(*seg,
                           v_fid,
                           DataType::VARCHAR,
                           96100,
                           BuildIndex(v_fid,
                                      DataType::VARCHAR,
                                      milvus::index::NGRAM_INDEX_TYPE,
                                      {v_field},
                                      {{milvus::index::MIN_GRAM, 3},
                                       {milvus::index::MAX_GRAM, 4}}));

        proto::plan::GenericValue pat1;
        pat1.set_string_val("alpha");
        auto like1 = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(v_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat1,
            std::vector<proto::plan::GenericValue>());
        like1->SetExprId(96101);

        proto::plan::GenericValue pat2;
        pat2.set_string_val("beta");
        auto like2 = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(v_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat2,
            std::vector<proto::plan::GenericValue>());
        like2->SetExprId(96102);

        proto::plan::GenericValue pat3;
        pat3.set_string_val("gamma");
        auto like3 = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(v_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat3,
            std::vector<proto::plan::GenericValue>());
        like3->SetExprId(96103);

        auto conj12 = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, like1, like2);
        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, conj12, like3);

        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        auto res = EvaluateFilter(conj, seg.get(), n, explain);
        ExpectHitRows(res, {}, "disjoint fused NGRAM LIKE");

        EXPECT_GT(explain->EnsureLeafSlot(96101)->eval_ns.load(), 0);
        EXPECT_GT(explain->EnsureLeafSlot(96102)->eval_ns.load(), 0);
        EXPECT_EQ(explain->EnsureLeafSlot(96103)->eval_ns.load(), 0);

        proto::explain::ExecutionExplain pb;
        ASSERT_TRUE(pb.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(pb), 3);
        std::map<int64_t, const proto::explain::ExplainConditionStats*> by_id;
        for (int i = 0; i < ConditionCount(pb); ++i) {
            const auto& c = ConditionAt(pb, i);
            by_id[c.expr_id()] = &c;
        }
        ASSERT_EQ(by_id.count(96101), 1u);
        ASSERT_EQ(by_id.count(96102), 1u);
        ASSERT_EQ(by_id.count(96103), 1u);
        EXPECT_EQ(by_id[96101]->skipped_segments(), 0);
        EXPECT_TRUE(by_id[96101]->has_eval_time());
        EXPECT_EQ(by_id[96101]->idx_scan(), n);
        EXPECT_EQ(by_id[96101]->rows_in(), 0);
        EXPECT_EQ(by_id[96101]->rows_out(), 0);
        EXPECT_EQ(by_id[96101]->raw_scan(), 0);

        EXPECT_EQ(by_id[96102]->skipped_segments(), 0);
        EXPECT_TRUE(by_id[96102]->has_eval_time());
        EXPECT_GT(by_id[96102]->idx_scan(), 0);
        EXPECT_LT(by_id[96102]->idx_scan(), n);
        EXPECT_EQ(by_id[96102]->rows_in(), 0);
        EXPECT_EQ(by_id[96102]->rows_out(), 0);
        EXPECT_EQ(by_id[96102]->raw_scan(), 0);

        EXPECT_EQ(by_id[96103]->skipped_segments(), 1);
        EXPECT_FALSE(by_id[96103]->has_eval_time());
    }

    // 3. GIS split-fusion attributes each predicate's own R-Tree coarse
    // nanoseconds and Phase 1 idx_scan directly to its own leaf slot when an
    // R-Tree runs, while unindexed Refine short-circuit keeps unexecuted
    // trailing predicates skipped without eval_time.
    {
        const bool saved_gis =
            SegcoreConfig::default_config().get_enable_gis_split_fusion();
        SegcoreConfig::default_config().set_enable_gis_split_fusion(true);
        auto restore_gis = folly::makeGuard([&]() {
            SegcoreConfig::default_config().set_enable_gis_split_fusion(
                saved_gis);
        });

        auto schema = std::make_shared<Schema>();
        auto geo_fid = schema->AddDebugField("geo", DataType::GEOMETRY);
        auto make_wkb = [](const char* wkt) {
            return Geometry(GetThreadLocalGEOSContext(), wkt).to_wkb_string();
        };
        const std::vector<std::string> wkbs = {
            make_wkb("POINT(5 5)"),
            make_wkb("POINT(205 205)"),
        };
        auto geo_field =
            storage::CreateFieldData(DataType::GEOMETRY, DataType::NONE, false);
        geo_field->FillFieldData(wkbs.data(), wkbs.size());

        RawFieldFiles files;
        auto seg = CreateSealedSegment(schema);
        seg->LoadFieldData(files.Prepare(geo_fid, {geo_field}));
        InstallIndexWithId(*seg,
                           geo_fid,
                           DataType::GEOMETRY,
                           96200,
                           BuildIndex(geo_fid,
                                      DataType::GEOMETRY,
                                      milvus::index::RTREE_INDEX_TYPE,
                                      {geo_field}));

        auto gis1 = std::make_shared<expr::GISFunctionFilterExpr>(
            expr::ColumnInfo(geo_fid, DataType::GEOMETRY),
            proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
            "POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))");
        gis1->SetExprId(96201);

        auto gis2 = std::make_shared<expr::GISFunctionFilterExpr>(
            expr::ColumnInfo(geo_fid, DataType::GEOMETRY),
            proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
            "POLYGON((100 100, 110 100, 110 110, 100 110, 100 100))");
        gis2->SetExprId(96202);

        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, gis1, gis2);

        const int64_t n = static_cast<int64_t>(wkbs.size());
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        auto res = EvaluateFilter(conj, seg.get(), n, explain);
        ExpectHitRows(res, {}, "disjoint R-Tree coarse GIS split-fusion");

        EXPECT_GT(explain->EnsureLeafSlot(96201)->eval_ns.load(), 0);
        EXPECT_GT(explain->EnsureLeafSlot(96202)->eval_ns.load(), 0);

        proto::explain::ExecutionExplain pb;
        ASSERT_TRUE(pb.ParseFromString(explain->Finish()));
        ASSERT_EQ(ConditionCount(pb), 2);
        std::map<int64_t, const proto::explain::ExplainConditionStats*> by_id;
        for (int i = 0; i < ConditionCount(pb); ++i) {
            const auto& c = ConditionAt(pb, i);
            by_id[c.expr_id()] = &c;
        }
        ASSERT_EQ(by_id.count(96201), 1u);
        ASSERT_EQ(by_id.count(96202), 1u);
        EXPECT_EQ(by_id[96201]->skipped_segments(), 0);
        EXPECT_TRUE(by_id[96201]->has_eval_time());
        EXPECT_EQ(by_id[96201]->rows_in(), 0);
        EXPECT_EQ(by_id[96201]->rows_out(), 0);
        EXPECT_EQ(by_id[96201]->idx_scan(), n);
        EXPECT_EQ(by_id[96201]->raw_scan(), 0);

        EXPECT_EQ(by_id[96202]->skipped_segments(), 0);
        EXPECT_TRUE(by_id[96202]->has_eval_time());
        EXPECT_EQ(by_id[96202]->rows_in(), 0);
        EXPECT_EQ(by_id[96202]->rows_out(), 0);
        EXPECT_EQ(by_id[96202]->idx_scan(), n);
        EXPECT_EQ(by_id[96202]->raw_scan(), 0);

        // Unindexed segment where Refine short-circuits on gis1 (0 hits): gis2
        // ran neither R-Tree nor Refine, so it remains skipped without eval_time.
        const std::vector<std::string> raw_wkbs = {
            make_wkb("POINT(205 205)"),
        };
        auto raw_geo_field =
            storage::CreateFieldData(DataType::GEOMETRY, DataType::NONE, false);
        raw_geo_field->FillFieldData(raw_wkbs.data(), raw_wkbs.size());
        RawFieldFiles raw_files;
        auto raw_seg = CreateSealedSegment(schema);
        raw_seg->LoadFieldData(raw_files.Prepare(geo_fid, {raw_geo_field}));

        auto raw_explain = std::make_shared<milvus::exec::ExplainRecorder>(1);
        auto raw_res = EvaluateFilter(conj, raw_seg.get(), 1, raw_explain);
        ExpectHitRows(raw_res, {}, "unindexed GIS Refine short-circuit");
        EXPECT_GT(raw_explain->EnsureLeafSlot(96201)->eval_ns.load(), 0);
        EXPECT_EQ(raw_explain->EnsureLeafSlot(96202)->eval_ns.load(), 0);

        proto::explain::ExecutionExplain raw_pb;
        ASSERT_TRUE(raw_pb.ParseFromString(raw_explain->Finish()));
        ASSERT_EQ(ConditionCount(raw_pb), 2);
        std::map<int64_t, const proto::explain::ExplainConditionStats*>
            raw_by_id;
        for (int i = 0; i < ConditionCount(raw_pb); ++i) {
            const auto& c = ConditionAt(raw_pb, i);
            raw_by_id[c.expr_id()] = &c;
        }
        EXPECT_EQ(raw_by_id[96201]->skipped_segments(), 0);
        EXPECT_TRUE(raw_by_id[96201]->has_eval_time());
        EXPECT_EQ(raw_by_id[96202]->skipped_segments(), 1);
        EXPECT_FALSE(raw_by_id[96202]->has_eval_time());
    }
}

TEST(MultiScalarIndexExprTest, ExplainTimingReviewRegressions) {
    // 1. ConjunctExpr must not eagerly WaitPrefetch() on LIKE leaves ahead of a
    // selective leading predicate (both with explain off and explain on).
    {
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk_fid);
        auto val_fid = schema->AddDebugField("val", DataType::INT64);
        auto v_fid = schema->AddDebugField("v", DataType::VARCHAR);

        const int64_t n = static_cast<int64_t>(kVarCharValues.size());
        std::vector<int64_t> ids(n), vals(n);
        for (int64_t i = 0; i < n; ++i) {
            ids[i] = i;
            vals[i] = i + 10;
        }
        auto pk_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        pk_field->FillFieldData(ids.data(), n);
        auto val_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        val_field->FillFieldData(vals.data(), n);
        auto v_field = milvus::test::expr_index::StringField(kVarCharValues);

        RawFieldFiles files;
        auto seg = CreateSealedSegment(schema);
        seg->LoadFieldData(files.Prepare(pk_fid, {pk_field}));
        seg->LoadFieldData(files.Prepare(val_fid, {val_field}));
        seg->LoadFieldData(files.Prepare(v_fid, {v_field}));
        InstallIndexWithId(*seg,
                           val_fid,
                           DataType::INT64,
                           97100,
                           BuildIndex(val_fid,
                                      DataType::INT64,
                                      milvus::index::ASCENDING_SORT,
                                      {val_field}));

        auto lead = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::LessThan,
            Int64Literal(0),
            std::vector<proto::plan::GenericValue>());
        lead->SetExprId(97101);
        proto::plan::GenericValue pat1, pat2;
        pat1.set_string_val("alpha");
        pat2.set_string_val("beta");
        auto like1 = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(v_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat1,
            std::vector<proto::plan::GenericValue>());
        like1->SetExprId(97102);
        auto like2 = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(v_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat2,
            std::vector<proto::plan::GenericValue>());
        like2->SetExprId(97103);

        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And,
            std::make_shared<expr::LogicalBinaryExpr>(
                expr::LogicalBinaryExpr::OpType::And, lead, like1),
            like2);

        for (bool with_explain : {false, true}) {
            auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
            folly::Baton<> blocker_entered;
            folly::Baton<> release_pool;
            pool->add([&]() {
                blocker_entered.post();
                release_pool.wait();
            });
            blocker_entered.wait();

            auto explain =
                with_explain
                    ? std::make_shared<milvus::exec::ExplainRecorder>(n)
                    : nullptr;
            auto qc = std::make_shared<milvus::exec::QueryContext>(
                DEAFULT_QUERY_ID, seg.get(), n, MAX_TIMESTAMP);
            qc->set_read_schema(schema);
            qc->set_read_snapshot(seg->CaptureReadSnapshot());
            if (explain != nullptr) {
                qc->set_explain(explain);
            }
            milvus::exec::ExecContext ec(qc.get());
            if (explain != nullptr) {
                ec.set_explain(explain);
            }
            std::vector<expr::TypedExprPtr> filters{conj};
            milvus::exec::ExprSet exprs(filters, &ec, /*null_rejecting=*/true);
            auto& children = exprs.expr(0)->GetInputsRef();
            ASSERT_EQ(children.size(), 3u);
            // Queue ONLY the trailing LIKE prefetches behind the blocked worker.
            children[1]->PrefetchAsync(pool);
            children[2]->PrefetchAsync(pool);

            milvus::exec::EvalCtx eval_ctx(&ec);
            std::vector<VectorPtr> out;
            // Must short-circuit after lead (0 hits) without blocking on LIKE.
            exprs.Eval(0, 1, true, eval_ctx, out);
            ASSERT_EQ(out.size(), 1u);
            ASSERT_NE(out[0], nullptr);
            ExpectHitRows(milvus::test::GetColumnVectorForTest(out[0]),
                          {},
                          "leading predicate short-circuits blocked LIKEs");

            release_pool.post();
            exprs.WaitPrefetch();
            pool->join();
        }
    }

    // 2. ElementFilterBitsNode full mode: (a) batch 0 empty + batch 1 active
    // preserves exact element_hits and whole-segment index eval_time; (b)
    // non-empty parents whose rows hold 0 struct elements early-out cleanly.
    {
        milvus::test::ExprBatchSizeGuard batch_guard(100);
        constexpr int rows = 200;
        auto schema = std::make_shared<Schema>();
        const auto pk = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk);
        const auto field = schema->AddDebugArrayField(
            "structA[price]", DataType::INT32, false);

        // (a) Every row has 1 element with price == 42; only rows 100..199 pass
        // upstream doc filter (50% -> full mode, batch 0 empty, batch 1 active).
        {
            auto generated = DataGen(schema, rows, 42, 0, 1, 1);
            std::vector<Array> array_vals;
            array_vals.reserve(rows);
            for (auto& data : *generated.raw_->mutable_fields_data()) {
                if (data.field_id() != field.get()) {
                    continue;
                }
                auto arrays = data.mutable_scalars()->mutable_array_data();
                arrays->clear_data();
                for (int row = 0; row < rows; ++row) {
                    auto* elem = arrays->add_data();
                    elem->mutable_int_data()->add_data(42);
                    array_vals.emplace_back(*elem);
                }
            }
            auto arr_field =
                std::make_shared<FieldData<Array>>(DataType::ARRAY, false);
            arr_field->FillFieldData(array_vals.data(), array_vals.size());

            auto seg = CreateSealedWithFieldDataLoaded(schema, generated);
            InstallIndexWithId(*seg,
                               field,
                               DataType::ARRAY,
                               97200,
                               BuildIndex(field,
                                          DataType::ARRAY,
                                          milvus::index::INVERTED_INDEX_TYPE,
                                          {arr_field},
                                          Config::object(),
                                          DataType::INT32,
                                          /*nested=*/true),
                               {},
                               DataType::INT32);

            expr::ColumnInfo col(field, DataType::ARRAY);
            col.element_type_ = DataType::INT32;
            col.element_level_ = true;
            proto::plan::GenericValue target;
            target.set_int64_val(42);
            auto elem_pred = std::make_shared<expr::UnaryRangeFilterExpr>(
                col, proto::plan::Equal, target);
            elem_pred->SetExprId(97201);

            auto explain =
                std::make_shared<milvus::exec::ExplainRecorder>(rows);
            auto qc = std::make_shared<milvus::exec::QueryContext>(
                "elem_full_b0_empty", seg.get(), rows, MAX_TIMESTAMP);
            qc->set_read_schema(schema);
            qc->set_read_snapshot(seg->CaptureReadSnapshot());
            qc->set_explain(explain);

            auto logical = std::make_shared<plan::ElementFilterBitsNode>(
                "elem_full_b0_empty", elem_pred, "structA");
            auto task = milvus::exec::Task::Create(
                "elem_full_b0_empty", plan::PlanFragment(logical), 0, qc);
            milvus::exec::DriverContext dctx(task, 0, 0, 0, 0);
            milvus::exec::PhyElementFilterBitsNode node(0, &dctx, logical);
            explain->RegisterOp(
                0, proto::explain::EXPLAIN_OP_ELEMENT_FILTER, "element");

            // FilterBitsNode convention: true = filtered out, false = selected.
            TargetBitmap doc_bits(rows, false);
            for (int r = 0; r < 100; ++r) {
                doc_bits[r] = true;
            }
            TargetBitmap doc_valid(rows, true);
            std::vector<VectorPtr> cols{std::make_shared<ColumnVector>(
                std::move(doc_bits), std::move(doc_valid))};
            auto input = std::make_shared<RowVector>(std::move(cols));
            node.AddInput(input);
            auto out = node.GetOutput();
            ASSERT_NE(out, nullptr);
            node.Close();

            proto::explain::ExecutionExplain pb;
            ASSERT_TRUE(pb.ParseFromString(explain->Finish()));
            ASSERT_EQ(pb.group().operators_size(), 1);
            const auto& op = pb.group().operators(0);
            EXPECT_EQ(op.rows_in(), 100);
            EXPECT_EQ(op.rows_out(), 100);
            ASSERT_EQ(op.conditions_size(), 1);
            const auto& cond = op.conditions(0);
            EXPECT_EQ(cond.expr_id(), 97201);
            EXPECT_EQ(cond.skipped_segments(), 0);
            EXPECT_EQ(cond.rows_in(), 100);
            EXPECT_EQ(cond.rows_out(), 100);
            EXPECT_EQ(cond.element_hits(), 100);
            ASSERT_TRUE(cond.has_eval_time());
            EXPECT_GT(cond.eval_time().sum_ns(), 0);
        }

        // (b) Rows 0..99 have 0 struct elements; rows 100..199 have 1 element.
        // Selecting only rows 0..99 gives doc_bitset.count()=100 (full mode)
        // with elem_bitset.none() == true -> early-out skips expression.
        {
            auto generated = DataGen(schema, rows, 42, 0, 1, 1);
            for (auto& data : *generated.raw_->mutable_fields_data()) {
                if (data.field_id() != field.get()) {
                    continue;
                }
                auto arrays = data.mutable_scalars()->mutable_array_data();
                arrays->clear_data();
                for (int row = 0; row < rows; ++row) {
                    auto* arr = arrays->add_data();
                    if (row >= 100) {
                        arr->mutable_int_data()->add_data(42);
                    }
                }
            }
            auto seg = CreateSealedWithFieldDataLoaded(schema, generated);

            expr::ColumnInfo col(field, DataType::ARRAY);
            col.element_type_ = DataType::INT32;
            col.element_level_ = true;
            proto::plan::GenericValue target;
            target.set_int64_val(42);
            auto elem_pred = std::make_shared<expr::UnaryRangeFilterExpr>(
                col, proto::plan::Equal, target);
            elem_pred->SetExprId(97202);

            auto explain =
                std::make_shared<milvus::exec::ExplainRecorder>(rows);
            auto qc = std::make_shared<milvus::exec::QueryContext>(
                "elem_full_zero_elems", seg.get(), rows, MAX_TIMESTAMP);
            qc->set_read_schema(schema);
            qc->set_read_snapshot(seg->CaptureReadSnapshot());
            qc->set_explain(explain);

            auto logical = std::make_shared<plan::ElementFilterBitsNode>(
                "elem_full_zero_elems", elem_pred, "structA");
            auto task = milvus::exec::Task::Create(
                "elem_full_zero_elems", plan::PlanFragment(logical), 0, qc);
            milvus::exec::DriverContext dctx(task, 0, 0, 0, 0);
            milvus::exec::PhyElementFilterBitsNode node(0, &dctx, logical);
            explain->RegisterOp(
                0, proto::explain::EXPLAIN_OP_ELEMENT_FILTER, "element");

            // Select rows 0..99 (false = selected, true = filtered out).
            TargetBitmap doc_bits(rows, true);
            for (int r = 0; r < 100; ++r) {
                doc_bits[r] = false;
            }
            TargetBitmap doc_valid(rows, true);
            std::vector<VectorPtr> cols{std::make_shared<ColumnVector>(
                std::move(doc_bits), std::move(doc_valid))};
            auto input = std::make_shared<RowVector>(std::move(cols));
            node.AddInput(input);
            auto out = node.GetOutput();
            ASSERT_NE(out, nullptr);
            node.Close();

            EXPECT_EQ(explain->EnsureLeafSlot(97202)->eval_ns.load(), 0);
            proto::explain::ExecutionExplain pb;
            ASSERT_TRUE(pb.ParseFromString(explain->Finish()));
            ASSERT_EQ(pb.group().operators_size(), 1);
            const auto& op = pb.group().operators(0);
            EXPECT_EQ(op.rows_in(), 0);
            EXPECT_EQ(op.rows_out(), 0);
            ASSERT_EQ(op.conditions_size(), 1);
            const auto& cond = op.conditions(0);
            EXPECT_EQ(cond.expr_id(), 97202);
            EXPECT_EQ(cond.skipped_segments(), 1);
            EXPECT_FALSE(cond.has_eval_time());
        }
    }

    // 3. Foreground winning EnsureExecPathDetermined() while prefetch_pool
    // contends on the same call_once must not double-count into prefetch_ns.
    {
        class SlowPrepareSegmentExpr final : public milvus::exec::SegmentExpr {
         public:
            SlowPrepareSegmentExpr(const SegmentInternalInterface* segment,
                                   FieldId field_id,
                                   int64_t active_count,
                                   folly::Baton<>& entered,
                                   folly::Baton<>& release)
                : SegmentExpr({},
                              "SlowPrepareSegmentExpr",
                              nullptr,
                              segment,
                              field_id,
                              {},
                              DataType::INT64,
                              active_count,
                              active_count,
                              0),
                  entered_(entered),
                  release_(release) {
            }

            void
            DetermineExecPath() override {
                entered_.post();
                release_.wait();
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
                exec_path_ = milvus::exec::ExprExecPath::ScalarIndex;
            }

            void
            PrefetchRawData() override {
            }

            void
            Eval(milvus::exec::EvalCtx& context, VectorPtr& result) override {
                auto guard = PrepareLeafEval(context);
                result = std::make_shared<ColumnVector>(
                    TargetBitmap(active_count_, true),
                    TargetBitmap(active_count_, true));
            }

            std::string
            ToString() const override {
                return "SlowPrepareSegmentExpr";
            }

         private:
            folly::Baton<>& entered_;
            folly::Baton<>& release_;
        };

        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk_fid);
        const int64_t n = 4;
        std::vector<int64_t> ids = {0, 1, 2, 3};
        auto pk_field =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        pk_field->FillFieldData(ids.data(), n);
        RawFieldFiles files;
        auto seg = CreateSealedSegment(schema);
        seg->LoadFieldData(files.Prepare(pk_fid, {pk_field}));

        folly::Baton<> fg_entered;
        folly::Baton<> fg_release;
        auto expr = std::make_shared<SlowPrepareSegmentExpr>(
            seg.get(), pk_fid, n, fg_entered, fg_release);
        auto explain = std::make_shared<milvus::exec::ExplainRecorder>(n);
        expr->SetExprId(97301);
        expr->SetExplainRecorder(explain.get());
        explain->RegisterLeaf(97301, pk_fid, 0);

        auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
        std::thread fg_prepare([&]() { (void)expr->CanExecuteAllAtOnce(); });
        fg_entered.wait();
        // Prefetch thread now contends on the same determine_exec_path_once_.
        expr->PrefetchAsync(pool);
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        fg_release.post();
        fg_prepare.join();
        expr->WaitPrefetch();
        pool->join();

        auto* slot = explain->EnsureLeafSlot(97301);
        EXPECT_EQ(slot->prefetch_ns.load(), 0);

        auto qc = std::make_shared<milvus::exec::QueryContext>(
            DEAFULT_QUERY_ID, seg.get(), n, MAX_TIMESTAMP);
        qc->set_read_schema(schema);
        qc->set_explain(explain);
        milvus::exec::ExecContext ec(qc.get());
        milvus::exec::EvalCtx ctx(&ec);
        VectorPtr out;
        milvus::exec::EvalChildWithExplain(expr, ctx, out, explain.get());
        EXPECT_GE(slot->eval_ns.load(), 4'000'000);
        EXPECT_EQ(slot->prefetch_ns.load(), 0);
    }

    // 4. Operator-level prefetch_wait_time pulls ExprSet::PrefetchWaitNs() at
    // Close(), capturing waits from internal (expr_id == 0, explain_ == nullptr)
    // Entity TTL leaves without needing Expr::explain_op_step_.
    {
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk_fid);
        auto val_fid = schema->AddDebugField("val", DataType::INT64);
        auto ttl_fid =
            schema->AddDebugField("ttl", DataType::INT64, /*nullable=*/true);
        schema->set_ttl_field_id(ttl_fid);

        const int64_t n = 4;
        const std::vector<int64_t> ids = {1, 2, 3, 4};
        const std::vector<int64_t> vals = {10, 20, 30, 40};
        const std::vector<int64_t> ttl_vals = {
            9999999999999LL, 9999999999999LL, 9999999999999LL, 500LL};
        bool ttl_valid[4] = {true, true, true, true};
        auto insert_data = std::make_unique<InsertRecordProto>();
        insert_data->mutable_fields_data()->AddAllocated(
            CreateDataArrayFrom(ids.data(), nullptr, n, (*schema)[pk_fid])
                .release());
        insert_data->mutable_fields_data()->AddAllocated(
            CreateDataArrayFrom(vals.data(), nullptr, n, (*schema)[val_fid])
                .release());
        insert_data->mutable_fields_data()->AddAllocated(
            CreateDataArrayFrom(
                ttl_vals.data(), ttl_valid, n, (*schema)[ttl_fid])
                .release());
        insert_data->set_num_rows(n);
        GeneratedData generated;
        generated.schema_ = schema;
        generated.raw_ = insert_data.release();
        generated.row_ids_ = {0, 1, 2, 3};
        generated.timestamps_ = {1, 2, 3, 4};
        auto seg = CreateSealedWithFieldDataLoaded(schema, generated);

        auto user_leaf = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::GreaterEqual,
            Int64Literal(20),
            std::vector<proto::plan::GenericValue>());
        user_leaf->SetExprId(97401);

        auto filter_node = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, user_leaf);
        auto mvcc_node = std::make_shared<plan::MvccNode>(
            "2", std::vector<plan::PlanNodePtr>{filter_node});
        auto retrieve_plan = std::make_unique<query::RetrievePlan>(schema);
        retrieve_plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
        retrieve_plan->plan_node_->plannodes_ = mvcc_node;
        retrieve_plan->plan_node_->limit_ = Unlimited;
        retrieve_plan->plan_node_->plan_options_.explain_level =
            proto::plan::ExplainLevelSummary;
        retrieve_plan->mode_ = query::RetrieveMode::Candidates;

        auto ret = seg->Retrieve(nullptr,
                                 retrieve_plan.get(),
                                 MAX_TIMESTAMP,
                                 /*limit_size=*/4096,
                                 /*ignore_non_pk=*/true,
                                 folly::CancellationToken(),
                                 /*consistency_level=*/0,
                                 /*collection_ttl=*/0,
                                 /*entity_ttl_physical_time_us=*/1000);
        ASSERT_NE(ret, nullptr);
        EXPECT_EQ(ret->offset_size(), 2);

        proto::explain::ExecutionExplain pb;
        ASSERT_TRUE(pb.ParseFromString(ret->explain()));
        ASSERT_EQ(pb.group().operators_size(), 2);
        const auto& f_op = pb.group().operators(0);
        EXPECT_EQ(f_op.kind(), proto::explain::EXPLAIN_OP_FILTER);
        ASSERT_TRUE(f_op.has_prefetch_wait_time());
        EXPECT_EQ(f_op.prefetch_wait_time().count(), 1);
        ASSERT_EQ(f_op.conditions_size(), 1);
        EXPECT_EQ(f_op.conditions(0).expr_id(), 97401);

        // Also directly exercise an internal (explain_ == nullptr) leaf
        // waiting on a delayed prefetch inside ExprSet::PrefetchWaitNs().
        auto ttl_pred = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(ttl_fid, DataType::INT64),
            proto::plan::OpType::GreaterEqual,
            Int64Literal(1000),
            std::vector<proto::plan::GenericValue>());
        // expr_id == 0 -> internal leaf, explain_ stays nullptr.
        auto qc = std::make_shared<milvus::exec::QueryContext>(
            DEAFULT_QUERY_ID, seg.get(), n, MAX_TIMESTAMP);
        qc->set_read_schema(schema);
        qc->set_read_snapshot(seg->CaptureReadSnapshot());
        milvus::exec::ExecContext ec(qc.get());
        std::vector<expr::TypedExprPtr> ttl_only{ttl_pred};
        milvus::exec::ExprSet ttl_exprs(ttl_only, &ec);
        ASSERT_EQ(ttl_exprs.expr(0)->explain_recorder(), nullptr);

        auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
        pool->add([]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        });
        ttl_exprs.PrefetchAsync(pool);
        ttl_exprs.WaitPrefetch();
        pool->join();
        EXPECT_GE(ttl_exprs.PrefetchWaitNs(), 4'000'000);
    }
}
