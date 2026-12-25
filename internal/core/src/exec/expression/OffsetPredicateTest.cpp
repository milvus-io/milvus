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

#include <arrow/builder.h>
#include <folly/CancellationToken.h>
#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdlib>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/ChunkWriter.h"
#include "common/Consts.h"
#include "common/OpContext.h"
#include "common/Schema.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "exec/Driver.h"
#include "exec/QueryContext.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/OffsetPredicate.h"
#include "index/Families.h"
#include "index/vector/KnowhereEngine.h"
#include "index/vector/VectorIndexReader.h"
#include "knowhere/comp/index_param.h"
#include "monitor/Monitor.h"
#include "monitor/monitor_c.h"
#include "opentelemetry/sdk/trace/tracer_provider.h"
#include "opentelemetry/trace/provider.h"
#include "pb/plan.pb.h"
#include "pb/segcore.pb.h"
#include "mmap/ChunkedColumn.h"
#include "query/Plan.h"
#include "query/PlanNode.h"
#include "query/PlanProto.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentSealed.h"
#include "segcore/json_stats/JsonKeyStats.h"
#include "segcore/segcore_init_c.h"
#include "test_utils/DataGen.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/index_test_utils.h"
#include "test_utils/storage_test_utils.h"

namespace {

using namespace milvus;
using namespace milvus::exec;
using namespace milvus::query;
using namespace milvus::segcore;

void
SetStringField(GeneratedData& ds,
               FieldId fid,
               const std::vector<std::string>& vals,
               const std::vector<bool>* valid = nullptr) {
    for (int i = 0; i < ds.raw_->fields_data_size(); ++i) {
        auto* fd = ds.raw_->mutable_fields_data(i);
        if (fd->field_id() != fid.get()) {
            continue;
        }
        auto* out =
            fd->mutable_scalars()->mutable_string_data()->mutable_data();
        out->Clear();
        for (const auto& s : vals) {
            out->Add(std::string(s));
        }
        if (valid != nullptr) {
            auto* vd = fd->mutable_scalars()->mutable_valid_data();
            vd->Clear();
            for (bool v : *valid) {
                vd->Add(v);
            }
        }
        return;
    }
}

void
SetInt64Field(GeneratedData& ds,
              FieldId fid,
              const std::vector<int64_t>& vals) {
    for (int i = 0; i < ds.raw_->fields_data_size(); ++i) {
        auto* fd = ds.raw_->mutable_fields_data(i);
        if (fd->field_id() != fid.get()) {
            continue;
        }
        auto* out = fd->mutable_scalars()->mutable_long_data()->mutable_data();
        out->Clear();
        for (int64_t v : vals) {
            out->Add(v);
        }
        return;
    }
}

expr::TypedExprPtr
ParseFilterExpr(const SchemaPtr& schema, const std::string& expr_str) {
    ScopedSchemaHandle handle(*schema);
    auto bytes = handle.Parse(expr_str);
    proto::plan::PlanNode node;
    AssertInfo(node.ParseFromArray(bytes.data(), bytes.size()),
               "failed to parse PlanNode proto");
    return ProtoParser(schema).ParseExprs(node.query().predicates());
}

void
LoadTestVectorHnsw(SegmentSealed* segment,
                   FieldId vec_fid,
                   const float* vec_data,
                   int64_t rows,
                   int dim) {
    index::KnowhereEngine engine(
        DataType::VECTOR_FLOAT,
        DataType::NONE,
        knowhere::IndexEnum::INDEX_HNSW,
        knowhere::metric::L2,
        knowhere::Version::GetMaximumVersion().VersionNumber(),
        /*use_knowhere_build_pool=*/false);
    knowhere::Json cfg = {
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::meta::DIM, dim},
        {knowhere::indexparam::M, 16},
        {knowhere::indexparam::EFCONSTRUCTION, 64},
    };
    ASSERT_EQ(engine.native_index.Build(
                  knowhere::GenDataSet(rows, dim, vec_data), cfg, false),
              knowhere::Status::success);
    engine.SetDim(dim);
    BuiltTestIndex built_vec(
        std::make_shared<index::VectorIndex>(std::move(engine)));
    LoadIndexInfo vec_info{};
    vec_info.field_id = vec_fid.get();
    vec_info.field_type = DataType::VECTOR_FLOAT;
    SetTestIndexMetadata(vec_info, *built_vec, index::families::kVectorMem);
    vec_info.index_params["index_type"] = knowhere::IndexEnum::INDEX_HNSW;
    vec_info.index_params["metric_type"] = knowhere::metric::L2;
    vec_info.index = CreateTestIndex("vec_hnsw", std::move(built_vec));
    segment->LoadIndex(vec_info);
}

}  // namespace

TEST(OffsetPredicateTest, BatchEvalParityWithNullsMaskDuplicatesAndCancel) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("vec", DataType::VECTOR_FLOAT, 16, "L2");
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto tag =
        schema->AddDebugField("tag", DataType::VARCHAR, /*nullable=*/true);
    schema->set_primary_field_id(pk);

    constexpr int64_t kRows = 32;
    auto raw = DataGen(schema, kRows);
    std::vector<std::string> vals(kRows);
    std::vector<bool> valid(kRows, true);
    for (int64_t i = 0; i < kRows; ++i) {
        valid[i] = (i % 4 != 3);
        vals[i] = (i % 2 == 0) ? "pre_match_suf" : "pre_miss_suf";
    }
    SetStringField(raw, tag, vals, &valid);
    auto seg = CreateSealedWithFieldDataLoaded(schema, raw);
    QueryContext qctx(DEAFULT_QUERY_ID, seg.get(), kRows, MAX_TIMESTAMP);
    OffsetPredicate pred(ParseFilterExpr(schema, "tag like '%match%'"), &qctx);

    const auto& view = pred.view();
    ASSERT_EQ(view.row_count, static_cast<size_t>(kRows));
    void* worker = nullptr;
    ASSERT_EQ(view.create_worker(view.context, &worker),
              knowhere::CandidateEvalStatus::Success);
    struct Guard {
        const knowhere::CandidateEvaluatorView& v;
        void* w;
        ~Guard() {
            v.destroy_worker(w);
        }
    } guard{view, worker};

    const std::vector<int32_t> ids = {28, 3, 2, 28, 7, 0, 1, 999};
    const uint64_t active = 0b01111111ULL;  // lane 7 inactive => 999 ignored
    uint64_t accepted = ~uint64_t{0};
    ASSERT_EQ(
        view.eval_batch(worker, ids.data(), ids.size(), &active, &accepted),
        knowhere::CandidateEvalStatus::Success);
    for (size_t i = 0; i < ids.size(); ++i) {
        const bool expected =
            ((active >> i) & 1ULL) && valid[ids[i]] && (ids[i] % 2 == 0);
        EXPECT_EQ(((accepted >> i) & 1ULL) != 0, expected);
    }

    const int32_t bad_id = static_cast<int32_t>(kRows);
    EXPECT_EQ(view.eval_batch(worker, &bad_id, 1, nullptr, &accepted),
              knowhere::CandidateEvalStatus::InvalidArgument);

    folly::CancellationSource cancel_src;
    OpContext op_ctx(cancel_src.getToken());
    QueryContext cancel_qctx(DEAFULT_QUERY_ID, seg.get(), kRows, MAX_TIMESTAMP);
    cancel_qctx.set_op_context(&op_ctx);
    OffsetPredicate cancel_pred(ParseFilterExpr(schema, "tag like '%match%'"),
                                &cancel_qctx);
    void* cw = nullptr;
    ASSERT_EQ(cancel_pred.view().create_worker(cancel_pred.view().context, &cw),
              knowhere::CandidateEvalStatus::Success);
    cancel_src.requestCancellation();
    const int32_t zero_id = 0;
    EXPECT_EQ(
        cancel_pred.view().eval_batch(cw, &zero_id, 1, nullptr, &accepted),
        knowhere::CandidateEvalStatus::Failed);
    cancel_pred.view().destroy_worker(cw);
    EXPECT_ANY_THROW(cancel_pred.RethrowIfFailed());
    EXPECT_ANY_THROW(cancel_pred.SampleFilterRatio(8));
}

TEST(OffsetPredicateTest, SamplingBoundsValueLookupCompositeAndInvertedGate) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("vec", DataType::VECTOR_FLOAT, 16, "L2");
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto str_fid = schema->AddDebugField("text", DataType::VARCHAR);
    auto num_fid = schema->AddDebugField("num", DataType::INT64);
    auto inv_fid = schema->AddDebugField("inv_only", DataType::VARCHAR);
    auto inv_raw_fid = schema->AddDebugField("inv_raw", DataType::VARCHAR);
    auto bmp_fid = schema->AddDebugField("bmp_nocache", DataType::VARCHAR);
    auto ngram_fid = schema->AddDebugField("ngram_text", DataType::VARCHAR);
    auto json_fid = schema->AddDebugField("meta", DataType::JSON);
    schema->set_primary_field_id(pk);

    // 1. Multi-chunk equal-stride sampling + requested_rows >= active
    constexpr int64_t kChunkRows = 64;
    auto chunk0 = DataGen(schema, kChunkRows, 100);
    auto chunk1 = DataGen(schema, kChunkRows, 101);
    SetStringField(
        chunk0, str_fid, std::vector<std::string>(kChunkRows, "xx_hit_yy"));
    SetStringField(
        chunk1, str_fid, std::vector<std::string>(kChunkRows, "xx_miss_yy"));
    auto seg = CreateTwoChunkSealed(schema, chunk0, chunk1);
    QueryContext qctx(
        DEAFULT_QUERY_ID, seg.get(), 2 * kChunkRows, MAX_TIMESTAMP);
    OffsetPredicate multi_pred(ParseFilterExpr(schema, "text like '%hit%'"),
                               &qctx);
    ASSERT_EQ(multi_pred.SampleFilterRatio(32), 0.5);
    ASSERT_EQ(multi_pred.SampleFilterRatio(1000), 0.5);  // count >= active

    // 2. Index-only STL_SORT (no raw field chunks loaded, preferFieldDataWhenIndexHasRawData=false)
    //    admits InnerMatch AND composite (InnerMatch AND indexed num < 32) via IScalarValueReader,
    //    while INVERTED-only (no raw field chunks, caps.value_lookup=false) is safely rejected.
    auto idx_seg = CreateSealedSegment(schema);
    auto raw = DataGen(schema, kChunkRows, 7);
    std::vector<std::string> str_vals(kChunkRows);
    std::vector<int64_t> num_vals(kChunkRows);
    for (int64_t i = 0; i < kChunkRows; ++i) {
        str_vals[i] = (i % 4 == 0) ? "xx_hit_yy" : "xx_miss_yy";
        num_vals[i] = i;
    }
    SetStringField(raw, str_fid, str_vals);
    SetInt64Field(raw, num_fid, num_vals);
    SetStringField(raw, inv_fid, str_vals);
    SetStringField(raw, inv_raw_fid, str_vals);
    SetStringField(raw, bmp_fid, str_vals);
    SetStringField(raw, ngram_fid, str_vals);

    auto sort_str_idx = milvus::BuildTestScalarIndex<std::string>(
        index::families::kSort, kChunkRows, str_vals.data());
    LoadIndexInfo sort_str_info{};
    sort_str_info.field_id = str_fid.get();
    sort_str_info.field_type = DataType::VARCHAR;
    sort_str_info.index_params =
        GenIndexParams(sort_str_idx.get(), index::families::kSort);
    SetTestIndexMetadata(sort_str_info, *sort_str_idx, index::families::kSort);
    sort_str_info.index = CreateTestIndex("str_sort", std::move(sort_str_idx));
    idx_seg->LoadIndex(sort_str_info);

    auto sort_num_idx = milvus::BuildTestScalarIndex<int64_t>(
        index::families::kSort, kChunkRows, num_vals.data());
    LoadIndexInfo sort_num_info{};
    sort_num_info.field_id = num_fid.get();
    sort_num_info.field_type = DataType::INT64;
    sort_num_info.index_params =
        GenIndexParams(sort_num_idx.get(), index::families::kSort);
    SetTestIndexMetadata(sort_num_info, *sort_num_idx, index::families::kSort);
    sort_num_info.index = CreateTestIndex("num_sort", std::move(sort_num_idx));
    idx_seg->LoadIndex(sort_num_info);

    auto inv_idx = milvus::BuildTestScalarIndex<std::string>(
        index::families::kInverted, kChunkRows, str_vals.data());
    LoadIndexInfo inv_info{};
    inv_info.field_id = inv_fid.get();
    inv_info.field_type = DataType::VARCHAR;
    inv_info.index_params =
        GenIndexParams(inv_idx.get(), index::families::kInverted);
    SetTestIndexMetadata(inv_info, *inv_idx, index::families::kInverted);
    inv_info.index = CreateTestIndex("inv_only", std::move(inv_idx));
    idx_seg->LoadIndex(inv_info);

    auto ngram_idx = milvus::BuildTestScalarIndex<std::string>(
        index::families::kNgram,
        kChunkRows,
        str_vals.data(),
        /*valid_data=*/nullptr,
        Config{{"min_gram", 2}, {"max_gram", 4}});
    LoadIndexInfo ngram_info{};
    ngram_info.field_id = ngram_fid.get();
    ngram_info.field_type = DataType::VARCHAR;
    ngram_info.index_params =
        GenIndexParams(ngram_idx.get(), index::families::kNgram);
    ngram_info.index_params["min_gram"] = "2";
    ngram_info.index_params["max_gram"] = "4";
    SetTestIndexMetadata(ngram_info, *ngram_idx, index::families::kNgram);
    ngram_info.index = CreateTestIndex("ngram_text", std::move(ngram_idx));
    idx_seg->LoadIndex(ngram_info);

    auto json_idx = milvus::BuildTestScalarIndex<std::string>(
        index::families::kInverted, kChunkRows, str_vals.data());
    LoadIndexInfo json_info{};
    json_info.field_id = json_fid.get();
    json_info.field_type = DataType::JSON;
    json_info.index_id = 2001;
    json_info.index_params = {
        {index::INDEX_TYPE, index::INVERTED_INDEX_TYPE},
        {JSON_PATH, "/tag"},
        {JSON_CAST_TYPE, "VARCHAR"},
    };
    SetTestIndexMetadata(json_info, *json_idx, index::families::kInverted);
    json_info.index = CreateTestIndex("json_inv", std::move(json_idx));
    idx_seg->LoadIndex(json_info);

    auto inv_raw_idx = milvus::BuildTestScalarIndex<std::string>(
        index::families::kInverted, kChunkRows, str_vals.data());
    LoadIndexInfo inv_raw_info{};
    inv_raw_info.field_id = inv_raw_fid.get();
    inv_raw_info.field_type = DataType::VARCHAR;
    inv_raw_info.index_params =
        GenIndexParams(inv_raw_idx.get(), index::families::kInverted);
    SetTestIndexMetadata(
        inv_raw_info, *inv_raw_idx, index::families::kInverted);
    inv_raw_info.index = CreateTestIndex("inv_raw", std::move(inv_raw_idx));
    idx_seg->LoadIndex(inv_raw_info);

    auto bmp_idx = milvus::BuildTestScalarIndex<std::string>(
        index::families::kBitmap, kChunkRows, str_vals.data());
    ASSERT_TRUE(bmp_idx->Caps().value_lookup);
    ASSERT_FALSE(bmp_idx->Caps().cheap_value_lookup);
    LoadIndexInfo bmp_info{};
    bmp_info.field_id = bmp_fid.get();
    bmp_info.field_type = DataType::VARCHAR;
    bmp_info.index_params =
        GenIndexParams(bmp_idx.get(), index::families::kBitmap);
    SetTestIndexMetadata(bmp_info, *bmp_idx, index::families::kBitmap);
    bmp_info.index = CreateTestIndex("bmp_nocache", std::move(bmp_idx));
    idx_seg->LoadIndex(bmp_info);

    // Load raw field data ONLY for pk, vec, inv_raw, ngram_text, and meta
    // (leaving str_fid, num_fid, inv_fid, and bmp_fid index-only!).
    LoadGeneratedDataIntoSegment(
        raw,
        idx_seg.get(),
        /*with_mmap=*/false,
        {str_fid.get(), num_fid.get(), inv_fid.get(), bmp_fid.get()});
    ASSERT_TRUE(idx_seg->HasIndex(str_fid));
    ASSERT_FALSE(idx_seg->HasFieldData(str_fid));
    ASSERT_TRUE(idx_seg->HasIndex(num_fid));
    ASSERT_FALSE(idx_seg->HasFieldData(num_fid));
    ASSERT_TRUE(idx_seg->HasIndex(inv_fid));
    ASSERT_FALSE(idx_seg->HasFieldData(inv_fid));
    ASSERT_TRUE(idx_seg->HasIndex(inv_raw_fid));
    ASSERT_TRUE(idx_seg->HasFieldData(inv_raw_fid));
    ASSERT_TRUE(idx_seg->HasIndex(bmp_fid));
    ASSERT_FALSE(idx_seg->HasFieldData(bmp_fid));
    ASSERT_TRUE(idx_seg->HasJsonIndex(json_fid));

    QueryContext idx_qctx(
        DEAFULT_QUERY_ID, idx_seg.get(), kChunkRows, MAX_TIMESTAMP);
    EXPECT_FALSE(OffsetPredicate(ParseFilterExpr(schema, "text == 'xx_hit_yy'"),
                                 &idx_qctx)
                     .SampleFilterRatio(24)
                     .has_value());
    EXPECT_FALSE(OffsetPredicate(ParseFilterExpr(schema, "text like 'xx_hit%'"),
                                 &idx_qctx)
                     .SampleFilterRatio(24)
                     .has_value());
    // Index-only STL_SORT InnerMatch succeeds via IScalarValueReader (25% hit => 0.75 filter ratio)
    EXPECT_DOUBLE_EQ(
        *OffsetPredicate(ParseFilterExpr(schema, "text like '%hit%'"),
                         &idx_qctx)
             .SampleFilterRatio(kChunkRows),
        0.75);
    // Composite predicate mixing heavy STL_SORT InnerMatch + indexed STL_SORT int64 < 32 succeeds (8/64 = 12.5% hit => 0.875)
    EXPECT_DOUBLE_EQ(
        *OffsetPredicate(
             ParseFilterExpr(schema, "text like '%hit%' and num < 32"),
             &idx_qctx)
             .SampleFilterRatio(kChunkRows),
        0.875);
    // Pure indexed int64 < 32 without any heavy leaf is rejected by auto-sampling
    EXPECT_FALSE(OffsetPredicate(ParseFilterExpr(schema, "num < 32"), &idx_qctx)
                     .SampleFilterRatio(24)
                     .has_value());
    // INVERTED-only field without raw chunks has caps.value_lookup=false => rejected cleanly without AssertInfo crash
    OffsetPredicate inv_pred(ParseFilterExpr(schema, "inv_only == 'xx_hit_yy'"),
                             &idx_qctx);
    EXPECT_FALSE(inv_pred.IsAdmissibleForExplicitInFilter());
    EXPECT_FALSE(inv_pred.SampleFilterRatio(24).has_value());
    // Uncached BITMAP without raw chunks (value_lookup=true, cheap_value_lookup=false) is rejected to avoid O(cardinality) per-offset scan
    OffsetPredicate bmp_pred(
        ParseFilterExpr(schema, "bmp_nocache == 'xx_hit_yy'"), &idx_qctx);
    EXPECT_FALSE(bmp_pred.IsAdmissibleForExplicitInFilter());
    EXPECT_FALSE(
        OffsetPredicate(
            ParseFilterExpr(schema,
                            "text like '%hit%' and bmp_nocache == 'xx_hit_yy'"),
            &idx_qctx)
            .SampleFilterRatio(24)
            .has_value());
    // INVERTED with raw chunks admits prefix-less multi-wildcard Match ('%hit%yy') while keeping fixed-prefix Match ('xx_hit%yy') on Tantivy pre-filter
    EXPECT_DOUBLE_EQ(
        *OffsetPredicate(ParseFilterExpr(schema, "inv_raw like '%hit%yy'"),
                         &idx_qctx)
             .SampleFilterRatio(kChunkRows),
        0.75);
    EXPECT_FALSE(
        OffsetPredicate(ParseFilterExpr(schema, "inv_raw like 'xx_hit%yy'"),
                        &idx_qctx)
            .SampleFilterRatio(24)
            .has_value());
    // NGRAM-indexed field WITH raw chunks loaded must still be recognized as ScalarIndex (not downgraded to RawData!)
    ASSERT_TRUE(idx_seg->HasIndex(ngram_fid));
    ASSERT_TRUE(idx_seg->HasFieldData(ngram_fid));
    EXPECT_FALSE(
        OffsetPredicate(ParseFilterExpr(schema, "ngram_text like '%hit%'"),
                        &idx_qctx)
            .SampleFilterRatio(24)
            .has_value());
    EXPECT_FALSE(
        OffsetPredicate(ParseFilterExpr(schema, "meta['tag'] == 'xx_hit_yy'"),
                        &idx_qctx)
            .SampleFilterRatio(24)
            .has_value());
}

TEST(OffsetPredicateTest,
     EndToEndSearchParityExprCacheGlobalRefineAndGracefulFallbacks) {
    static std::atomic<int> g_hook_calls{0};
    static std::atomic<int64_t> g_last_rows{0};
    static std::atomic<int64_t> g_last_topk{0};
    static std::atomic<bool> g_last_is_disk{true};
    g_hook_calls.store(0, std::memory_order_relaxed);
    SegcoreRegisterInFilterDecisionHook(
        [](double r, int64_t rows, int64_t topk, bool is_disk) -> bool {
            g_hook_calls.fetch_add(1, std::memory_order_relaxed);
            g_last_rows.store(rows, std::memory_order_relaxed);
            g_last_topk.store(topk, std::memory_order_relaxed);
            g_last_is_disk.store(is_disk, std::memory_order_relaxed);
            return r >= 0.0 && r <= 0.90;
        });
    struct HookGuard {
        ~HookGuard() {
            SegcoreRegisterInFilterDecisionHook(nullptr);
        }
    } hook_guard;

    constexpr int kDim = 128;
    constexpr int64_t kRows = 256;
    constexpr int64_t kTopK = 10;
    auto schema = std::make_shared<Schema>();
    auto vec_fid =
        schema->AddDebugField("vec", DataType::VECTOR_FLOAT, kDim, "L2");
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto str_fid = schema->AddDebugField("text", DataType::VARCHAR);
    auto inv_fid = schema->AddDebugField("inv_only", DataType::VARCHAR);
    schema->set_primary_field_id(pk_fid);

    auto raw = DataGen(schema, kRows, 42);
    std::vector<std::string> texts(kRows);
    for (int64_t i = 0; i < kRows; ++i) {
        texts[i] = (i % 2 == 0) ? "alpha_keep_omega" : "beta_drop_omega";
    }
    SetStringField(raw, str_fid, texts);
    SetStringField(raw, inv_fid, texts);

    ScopedSchemaHandle handle(*schema);
    auto make_plan = [&](const std::string& expr,
                         const std::string& params,
                         const std::string& hints = "",
                         float search_topk_ratio = 0.0f,
                         float refine_topk_ratio = 0.0f) {
        auto bytes = handle.ParseSearch(expr,
                                        "vec",
                                        kTopK,
                                        "L2",
                                        params,
                                        -1,
                                        hints,
                                        false,
                                        search_topk_ratio,
                                        refine_topk_ratio);
        return CreateSearchPlanByExpr(schema, bytes.data(), bytes.size());
    };

    // 1. Sample rows clamp to 4096 and reserved keys stripped in PlanProto;
    //    unfiltered search resets in_filter_execution = false.
    {
        auto bytes = handle.ParseSearch(
            "text like '%keep%'",
            "vec",
            kTopK,
            "L2",
            R"({"ef":64,"__auto_in_filter":true,"__auto_in_filter_sample_rows":999999})");
        proto::plan::PlanNode node;
        ASSERT_TRUE(node.ParseFromArray(bytes.data(), bytes.size()));
        const auto info =
            ProtoParser(schema).PlanNodeFromProto(node)->search_info_;
        EXPECT_EQ(info.auto_in_filter_sample_rows, 4096);
        EXPECT_FALSE(info.search_params_.contains("__auto_in_filter"));
        EXPECT_FALSE(
            info.search_params_.contains("__auto_in_filter_sample_rows"));

        auto no_filter_bytes = handle.ParseSearch(
            "", "vec", kTopK, "L2", R"({"ef":64})", -1, "in_filter");
        proto::plan::PlanNode no_filter_node;
        ASSERT_TRUE(no_filter_node.ParseFromArray(no_filter_bytes.data(),
                                                  no_filter_bytes.size()));
        const auto no_filter_info =
            ProtoParser(schema).PlanNodeFromProto(no_filter_node)->search_info_;
        EXPECT_FALSE(no_filter_info.in_filter_execution);
    }

    auto ph_raw = CreatePlaceholderGroup(1, kDim, 1024);
    auto pre_plan = make_plan("text like '%keep%'", R"({"ef":128})");
    auto ph = ParsePlaceholderGroup(pre_plan.get(), ph_raw.SerializeAsString());

    // 2. Explicit in_filter gracefully falls back to Pre-Filter on unindexed vector segments
    //    AND on unfiltered queries without throwing.
    auto unindexed_seg = CreateSealedWithFieldDataLoaded(schema, raw);
    auto explicit_plan =
        make_plan("text like '%keep%'", R"({"ef":128})", "in_filter");
    auto unindexed_pre =
        unindexed_seg->Search(pre_plan.get(), ph.get(), MAX_TIMESTAMP);
    auto unindexed_explicit =
        unindexed_seg->Search(explicit_plan.get(), ph.get(), MAX_TIMESTAMP);
    EXPECT_EQ(unindexed_explicit->seg_offsets_, unindexed_pre->seg_offsets_);

    auto unfiltered_explicit_plan = make_plan("", R"({"ef":128})", "in_filter");
    auto unfiltered_res = unindexed_seg->Search(
        unfiltered_explicit_plan.get(), ph.get(), MAX_TIMESTAMP);
    EXPECT_EQ(unfiltered_res->seg_offsets_.size(), static_cast<size_t>(kTopK));

    // 3. Build segment with HNSW (kDim=128 enables Cardinal SQ8+FP32 refine) AND INVERTED-only field `inv_only`
    auto segment = CreateSealedSegment(schema);
    auto vec_col = raw.get_col<float>(vec_fid);
    LoadTestVectorHnsw(segment.get(), vec_fid, vec_col.data(), kRows, kDim);

    auto inv_idx = milvus::BuildTestScalarIndex<std::string>(
        index::families::kInverted, kRows, texts.data());
    LoadIndexInfo inv_info{};
    inv_info.field_id = inv_fid.get();
    inv_info.field_type = DataType::VARCHAR;
    inv_info.index_params =
        GenIndexParams(inv_idx.get(), index::families::kInverted);
    SetTestIndexMetadata(inv_info, *inv_idx, index::families::kInverted);
    inv_info.index = CreateTestIndex("inv_only", std::move(inv_idx));
    segment->LoadIndex(inv_info);
    LoadGeneratedDataIntoSegment(
        raw, segment.get(), /*with_mmap=*/false, {inv_fid.get()});
    ASSERT_FALSE(segment->HasFieldData(inv_fid));
    const bool refine_capable = segment->IsIndexRefineEnabled(nullptr, vec_fid);
    const bool in_filter_supported = segment->SupportsFilterStrategy(
        nullptr, vec_fid, knowhere::FilterStrategy::In);

    // Delete 2 matching rows via MVCC to verify deleted-row parity
    auto pks = raw.get_col<int64_t>(pk_fid);
    IdArray del_ids;
    del_ids.mutable_int_id()->add_data(pks[0]);
    del_ids.mutable_int_id()->add_data(pks[2]);
    std::vector<Timestamp> del_ts = {10, 10};
    ASSERT_TRUE(segment->Delete(2, &del_ids, del_ts.data()).ok());

    const bool prev_pf =
        ENABLE_DRIVER_PREFETCH.exchange(true, std::memory_order_acq_rel);
    const bool prev_cache = ExprResCacheManager::IsEnabled();
    ExprResCacheManager::SetEnabled(true);
    struct EnvGuard {
        bool pf;
        bool cache;
        ~EnvGuard() {
            ENABLE_DRIVER_PREFETCH.store(pf, std::memory_order_release);
            ExprResCacheManager::SetEnabled(cache);
        }
    } env_guard{prev_pf, prev_cache};

    auto pre_res = segment->Search(pre_plan.get(), ph.get(), MAX_TIMESTAMP);
    ASSERT_EQ(pre_res->seg_offsets_.size(), static_cast<size_t>(kTopK));

    // 4. Explicit in_filter on INVERTED-only field smoothly falls back to INVERTED Pre-Filter,
    //    and explicit in_filter on valid text predicate runs In-Filter when backend supports it
    //    (or smoothly falls back to Pre-Filter on open-source Knowhere backend).
    auto inv_explicit_plan = make_plan(
        "inv_only == 'alpha_keep_omega'", R"({"ef":128})", "in_filter");
    auto inv_res =
        segment->Search(inv_explicit_plan.get(), ph.get(), MAX_TIMESTAMP);
    EXPECT_EQ(inv_res->seg_offsets_, pre_res->seg_offsets_);
    auto valid_explicit_res =
        segment->Search(explicit_plan.get(), ph.get(), MAX_TIMESTAMP);
    EXPECT_EQ(valid_explicit_res->seg_offsets_, pre_res->seg_offsets_);

    // 5. P0 Regression: With ExprResCacheManager enabled, auto in_filter invokes
    //    the decision hook when backend supports FilterStrategy::In (not blocked by RawExprCacheAdapter),
    //    and silently stays on Pre-Filter when backend is unadapted open-source Knowhere.
    g_hook_calls.store(0, std::memory_order_relaxed);
    {
        auto omitted_ef_plan = make_plan(
            "text like '%keep%'",
            R"({"__auto_in_filter":true,"__auto_in_filter_sample_rows":32})");
        auto omitted_res =
            segment->Search(omitted_ef_plan.get(), ph.get(), MAX_TIMESTAMP);
        ASSERT_EQ(omitted_res->seg_offsets_.size(), static_cast<size_t>(kTopK));
        for (auto off : omitted_res->seg_offsets_) {
            EXPECT_NE(off, 0);
            EXPECT_NE(off, 2);
            EXPECT_EQ(off % 2, 0);
        }

        auto ef128_auto_plan = make_plan(
            "text like '%keep%'",
            R"({"ef":128,"__auto_in_filter":true,"__auto_in_filter_sample_rows":32})");
        auto ef128_res =
            segment->Search(ef128_auto_plan.get(), ph.get(), MAX_TIMESTAMP);
        EXPECT_EQ(ef128_res->seg_offsets_, pre_res->seg_offsets_);

        auto tuning_plan = make_plan(
            "text like '%keep%'",
            R"({"ef":128,"for_tuning":true,"__auto_in_filter":true,"__auto_in_filter_sample_rows":32})");
        auto tuning_res =
            segment->Search(tuning_plan.get(), ph.get(), MAX_TIMESTAMP);
        EXPECT_EQ(tuning_res->seg_offsets_, pre_res->seg_offsets_);
    }
    if (in_filter_supported) {
        EXPECT_EQ(g_hook_calls.load(std::memory_order_relaxed), 3);
        EXPECT_EQ(g_last_rows.load(std::memory_order_relaxed), kRows);
        EXPECT_EQ(g_last_topk.load(std::memory_order_relaxed), kTopK);
        EXPECT_FALSE(g_last_is_disk.load(std::memory_order_relaxed));
    } else {
        EXPECT_EQ(g_hook_calls.load(std::memory_order_relaxed), 0);
    }

    // 6. GlobalRefine (y = 2.0) + Auto In-Filter:
    //    when backend supports FilterStrategy::In, segment target R stays anchored at 2 * kTopK = 20
    //    (not inflated to ef0 = 80).
    g_hook_calls.store(0, std::memory_order_relaxed);
    auto global_refine_in_plan = make_plan(
        "text like '%keep%'",
        R"({"ef":80,"skip_refine":true,"__auto_in_filter":true,"__auto_in_filter_sample_rows":32})",
        "",
        /*search_topk_ratio=*/2.0f,
        /*refine_topk_ratio=*/1.5f);
    auto gr_res =
        segment->Search(global_refine_in_plan.get(), ph.get(), MAX_TIMESTAMP);
    const int64_t expected_gr_topk =
        !refine_capable ? kTopK : (in_filter_supported ? 2 * kTopK : 80);
    EXPECT_EQ(g_hook_calls.load(std::memory_order_relaxed),
              in_filter_supported ? 1 : 0);
    EXPECT_EQ(gr_res->unity_topK_, expected_gr_topk);
    ASSERT_EQ(gr_res->seg_offsets_.size(),
              static_cast<size_t>(expected_gr_topk));
    for (auto off : gr_res->seg_offsets_) {
        EXPECT_NE(off, 0);
        EXPECT_NE(off, 2);
        EXPECT_EQ(off % 2, 0);
    }

    SegcoreRegisterInFilterDecisionHook(
        +[](double, int64_t, int64_t, bool) { return false; });
    auto rejected_plan = make_plan(
        "text like '%keep%'",
        R"({"ef":128,"__auto_in_filter":true,"__auto_in_filter_sample_rows":32})");
    const double pre_before =
        milvus::monitor::internal_core_search_filter_strategy_pre_filter_total
            .Value();
    const double fallback_before =
        milvus::monitor::internal_core_search_filter_strategy_pre_fallback_total
            .Value();
    const double in_before =
        milvus::monitor::internal_core_search_filter_strategy_in_filter_total
            .Value();
    const double iter_before =
        milvus::monitor::
            internal_core_search_filter_strategy_iterative_filter_total.Value();

    EXPECT_EQ(segment->Search(rejected_plan.get(), ph.get(), MAX_TIMESTAMP)
                  ->seg_offsets_,
              pre_res->seg_offsets_);
    EXPECT_DOUBLE_EQ(
        milvus::monitor::internal_core_search_filter_strategy_pre_fallback_total
                .Value() -
            fallback_before,
        1.0);

    segment->Search(unfiltered_explicit_plan.get(), ph.get(), MAX_TIMESTAMP);
    EXPECT_DOUBLE_EQ(
        milvus::monitor::internal_core_search_filter_strategy_pre_filter_total
                .Value() -
            pre_before,
        0.0);
    EXPECT_DOUBLE_EQ(
        milvus::monitor::internal_core_search_filter_strategy_pre_fallback_total
                .Value() -
            fallback_before,
        1.0);
    EXPECT_DOUBLE_EQ(
        milvus::monitor::internal_core_search_filter_strategy_in_filter_total
                .Value() -
            in_before,
        0.0);
    EXPECT_DOUBLE_EQ(
        milvus::monitor::
                internal_core_search_filter_strategy_iterative_filter_total
                    .Value() -
            iter_before,
        0.0);

    segment->Search(pre_plan.get(), ph.get(), MAX_TIMESTAMP);
    EXPECT_DOUBLE_EQ(
        milvus::monitor::internal_core_search_filter_strategy_pre_filter_total
                .Value() -
            pre_before,
        1.0);

    segment->Search(explicit_plan.get(), ph.get(), MAX_TIMESTAMP);
    if (in_filter_supported) {
        EXPECT_DOUBLE_EQ(
            milvus::monitor::
                    internal_core_search_filter_strategy_in_filter_total
                        .Value() -
                in_before,
            1.0);
    } else {
        EXPECT_DOUBLE_EQ(
            milvus::monitor::
                    internal_core_search_filter_strategy_pre_fallback_total
                        .Value() -
                fallback_before,
            2.0);
    }

    auto iterative_plan =
        make_plan("text like '%keep%'", R"({"ef":128})", "iterative_filter");
    segment->Search(iterative_plan.get(), ph.get(), MAX_TIMESTAMP);
    EXPECT_DOUBLE_EQ(
        milvus::monitor::
                internal_core_search_filter_strategy_iterative_filter_total
                    .Value() -
            iter_before,
        1.0);

    std::unique_ptr<char, decltype(&std::free)> raw_metrics(GetCoreMetrics(),
                                                            &std::free);
    ASSERT_NE(raw_metrics, nullptr);
    const std::string metrics_text(raw_metrics.get());
    EXPECT_NE(metrics_text.find(
                  "# TYPE internal_core_search_filter_strategy_total counter"),
              std::string::npos);
    EXPECT_NE(
        metrics_text.find(
            R"(internal_core_search_filter_strategy_total{strategy="in_filter"})"),
        std::string::npos);

    {
        auto prev_provider =
            opentelemetry::trace::Provider::GetTracerProvider();
        auto prev_root = tracer::GetRootSpan();
        const bool prev_trace_enabled = tracer::IsTraceEnabled();
        auto restore_trace = folly::makeGuard([&]() {
            tracer::TraceConfig restore_cfg{};
            restore_cfg.exporter = prev_trace_enabled ? "stdout" : "noop";
            tracer::initTelemetry(restore_cfg);
            opentelemetry::trace::Provider::SetTracerProvider(prev_provider);
            tracer::SetRootSpan(prev_root);
        });
        tracer::SetRootSpan(nullptr);
        tracer::TraceConfig trace_cfg{};
        trace_cfg.exporter = "stdout";
        trace_cfg.sampleFraction = 1.0;
        tracer::initTelemetry(trace_cfg);

        auto capture_search_trace = [&](const Plan* plan) {
            testing::internal::CaptureStdout();
            auto guard = folly::makeGuard(
                [] { testing::internal::GetCapturedStdout(); });
            segment->Search(plan, ph.get(), MAX_TIMESTAMP);
            auto provider = opentelemetry::trace::Provider::GetTracerProvider();
            if (auto* sdk =
                    dynamic_cast<opentelemetry::sdk::trace::TracerProvider*>(
                        provider.get())) {
                EXPECT_TRUE(sdk->ForceFlush());
            }
            auto text = testing::internal::GetCapturedStdout();
            guard.dismiss();
            text.erase(
                std::remove_if(text.begin(),
                               text.end(),
                               [](unsigned char c) { return std::isspace(c); }),
                text.end());
            return text;
        };

        const auto seg_tag =
            "segment_id:" + std::to_string(segment->get_segment_id());
        const auto explicit_trace = capture_search_trace(explicit_plan.get());
        EXPECT_NE(explicit_trace.find("PhyVectorSearchNode::Execute"),
                  std::string::npos);
        EXPECT_NE(explicit_trace.find(seg_tag), std::string::npos);
        EXPECT_NE(explicit_trace.find("topk:" + std::to_string(kTopK)),
                  std::string::npos);
        EXPECT_NE(explicit_trace.find("result_count:" + std::to_string(kTopK)),
                  std::string::npos);
        if (in_filter_supported) {
            EXPECT_EQ(explicit_trace.find("PhyFilterBitsNode::Execute"),
                      std::string::npos);
            EXPECT_NE(explicit_trace.find("filter_strategy:in_filter"),
                      std::string::npos);
        } else {
            EXPECT_NE(explicit_trace.find("PhyFilterBitsNode::Execute"),
                      std::string::npos);
            EXPECT_NE(explicit_trace.find("filter_strategy:pre_fallback"),
                      std::string::npos);
        }
    }
}

namespace {
class DummyJsonStatsTranslator
    : public cachinglayer::Translator<index::JsonKeyStats> {
 public:
    DummyJsonStatsTranslator()
        : key_("offset_pred_test_json_stats_" +
               std::to_string(NextSegmentInstanceUid())),
          meta_(cachinglayer::StorageType::MEMORY,
                cachinglayer::CellIdMappingMode::ALWAYS_ZERO,
                cachinglayer::CellDataType::SCALAR_INDEX,
                CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                false) {
    }
    size_t
    num_cells() const override {
        return 1;
    }
    cachinglayer::cid_t
    cell_id_of(cachinglayer::uid_t) const override {
        return 0;
    }
    cachinglayer::LoadingResourceUsage
    estimated_loading_usage(
        const std::vector<cachinglayer::cid_t>&) const override {
        return {};
    }
    int64_t
    cells_storage_bytes(
        const std::vector<cachinglayer::cid_t>&) const override {
        return 0;
    }
    const std::string&
    key() const override {
        return key_;
    }
    std::vector<
        std::pair<cachinglayer::cid_t, std::unique_ptr<index::JsonKeyStats>>>
    get_cells(milvus::OpContext*,
              const std::vector<cachinglayer::cid_t>&) override {
        return {};
    }
    cachinglayer::Meta*
    meta() override {
        return &meta_;
    }

 private:
    std::string key_;
    cachinglayer::Meta meta_;
};
}  // namespace

TEST(OffsetPredicateTest,
     JsonStatsNonPrefixLikeAndColdMultiChunkSamplingGuard) {
    // 1. JsonKeyStats protects equality/prefix LIKE on fast pre-filter while
    //    admitting non-prefix LIKE (%hit%, %_yy, %hit%yy) for in-filter sampling.
    {
        constexpr int64_t kRows = 64;
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
        auto json_fid = schema->AddDebugField("meta", DataType::JSON);
        schema->set_primary_field_id(pk_fid);

        auto raw = DataGen(schema, kRows, 17);
        for (auto& field : *raw.raw_->mutable_fields_data()) {
            if (field.field_id() == json_fid.get()) {
                auto* out = field.mutable_scalars()->mutable_json_data();
                out->clear_data();
                for (int64_t i = 0; i < kRows; ++i) {
                    out->add_data((i % 4 == 0) ? R"({"tag":"xx_hit_yy"})"
                                               : R"({"tag":"xx_miss_zz"})");
                }
            }
        }
        auto seg = CreateSealedWithFieldDataLoaded(schema, raw);
        auto* impl = dynamic_cast<ChunkedSegmentSealedImpl*>(seg.get());
        ASSERT_NE(impl, nullptr);
        auto slot = cachinglayer::Manager::GetInstance()
                        .CreateCacheSlot<index::JsonKeyStats>(
                            std::make_unique<DummyJsonStatsTranslator>());
        impl->SetJsonStatsForTesting(json_fid, std::move(slot));
        ASSERT_TRUE(seg->HasJsonStats(json_fid));

        QueryContext qctx(DEAFULT_QUERY_ID, seg.get(), kRows, MAX_TIMESTAMP);
        EXPECT_FALSE(
            OffsetPredicate(
                ParseFilterExpr(schema, "meta['tag'] == 'xx_hit_yy'"), &qctx)
                .SampleFilterRatio(24)
                .has_value());
        EXPECT_FALSE(
            OffsetPredicate(
                ParseFilterExpr(schema, "meta['tag'] like 'xx_hit%'"), &qctx)
                .SampleFilterRatio(24)
                .has_value());
        EXPECT_DOUBLE_EQ(
            *OffsetPredicate(
                 ParseFilterExpr(schema, "meta['tag'] like '%hit%'"), &qctx)
                 .SampleFilterRatio(kRows),
            0.75);
        EXPECT_DOUBLE_EQ(
            *OffsetPredicate(
                 ParseFilterExpr(schema, "meta['tag'] like '%hit%yy'"), &qctx)
                 .SampleFilterRatio(kRows),
            0.75);
    }

    // 2. Unloaded multi-chunk cold column: sampling 24 rows across 8 unloaded
    //    chunks touches at most 2 chunks (first & last) and leaves middle chunks
    //    1..6 completely unpinned/unloaded.
    {
        constexpr int64_t kNumChunks = 8;
        constexpr int64_t kRowsPerChunk = 16;
        constexpr int64_t kTotalRows = kNumChunks * kRowsPerChunk;
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
        auto str_fid = schema->AddDebugField("cold_vc", DataType::VARCHAR);
        schema->set_primary_field_id(pk_fid);
        const auto& meta = (*schema)[str_fid];

        std::vector<int64_t> rows_per_chunk(kNumChunks, kRowsPerChunk);
        std::vector<std::unique_ptr<Chunk>> chunks;
        chunks.reserve(kNumChunks);
        for (int64_t c = 0; c < kNumChunks; ++c) {
            arrow::StringBuilder builder;
            for (int64_t r = 0; r < kRowsPerChunk; ++r) {
                ASSERT_TRUE(
                    builder.Append((r % 4 == 0) ? "xx_hit_yy" : "xx_miss_zz")
                        .ok());
            }
            std::shared_ptr<arrow::Array> arr;
            ASSERT_TRUE(builder.Finish(&arr).ok());
            chunks.push_back(create_chunk(meta, {arr}, false));
        }
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
            std::make_unique<TestChunkTranslator>(
                rows_per_chunk,
                "cold_vc_sample_guard_" +
                    std::to_string(NextSegmentInstanceUid()),
                std::move(chunks)),
            nullptr);
        auto col = std::make_shared<ChunkedVariableColumn<std::string>>(
            std::move(slot), meta);

        ChunkedSegmentSealedImpl seg(
            schema, nullptr, SegcoreConfig::default_config(), 910301);
        auto current = seg.TestGetPublishedStateSnapshot();
        auto runtime = seg.TestCloneMutableRuntimeResourceState();
        ChunkedSegmentSealedImpl::StateDelta initial;
        initial.runtime = seg.TestFreezeRuntimeResourceState(runtime);
        auto staged = seg.TestBuildNextPublishedState(current, initial);
        ChunkedSegmentSealedImpl::StateDelta delta;
        seg.TestStageLoadFieldDataThenPublish(str_fid,
                                              col,
                                              kTotalRows,
                                              DataType::VARCHAR,
                                              schema,
                                              runtime,
                                              staged.get(),
                                              current,
                                              delta,
                                              [] {});
        for (int64_t c = 0; c < kNumChunks; ++c) {
            const int64_t start = c * kRowsPerChunk;
            ASSERT_FALSE(col->CellsLoaded(&start, 1));
        }

        QueryContext qctx(DEAFULT_QUERY_ID, &seg, kTotalRows, MAX_TIMESTAMP);
        OffsetPredicate pred(ParseFilterExpr(schema, "cold_vc like '%hit%'"),
                             &qctx);
        const auto ratio = pred.SampleFilterRatio(24);
        ASSERT_TRUE(ratio.has_value());
        EXPECT_NEAR(*ratio, 0.75, 0.15);

        int loaded_chunks = 0;
        for (int64_t c = 0; c < kNumChunks; ++c) {
            const int64_t start = c * kRowsPerChunk;
            if (col->CellsLoaded(&start, 1)) {
                ++loaded_chunks;
            }
        }
        EXPECT_LE(loaded_chunks, 2);
        for (int64_t c = 1; c < kNumChunks - 1; ++c) {
            const int64_t start = c * kRowsPerChunk;
            EXPECT_FALSE(col->CellsLoaded(&start, 1))
                << "middle cold chunk " << c << " should not be loaded";
        }
    }
}

TEST(OffsetPredicateTest, StandaloneElementFilterObservabilityAndFallback) {
    constexpr int kDim = 8;
    constexpr size_t kDocs = 16;
    constexpr int kArrayLen = 3;
    constexpr int kTopK = 4;

    auto schema = std::make_shared<Schema>();
    schema->AddDebugVectorArrayField("structA[array_vec]",
                                     DataType::VECTOR_FLOAT,
                                     kDim,
                                     knowhere::metric::L2);
    auto price_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);

    auto run_for_array_len = [&](int array_len) {
        auto raw_data = DataGen(schema, kDocs, 42, 0, 1, array_len);
        for (int i = 0; i < raw_data.raw_->fields_data_size(); ++i) {
            auto* fd = raw_data.raw_->mutable_fields_data(i);
            if (fd->field_id() == price_fid.get()) {
                fd->mutable_scalars()
                    ->mutable_array_data()
                    ->mutable_data()
                    ->Clear();
                for (size_t row = 0; row < kDocs; ++row) {
                    auto* arr = fd->mutable_scalars()
                                    ->mutable_array_data()
                                    ->mutable_data()
                                    ->Add();
                    for (int elem = 0; elem < array_len; ++elem) {
                        arr->mutable_int_data()->mutable_data()->Add(
                            static_cast<int>(row * 10 + elem + 1));
                    }
                }
                break;
            }
        }

        auto segment = CreateGrowingSegment(schema, empty_index_meta);
        segment->PreInsert(kDocs);
        segment->Insert(0,
                        kDocs,
                        raw_data.row_ids_.data(),
                        raw_data.timestamps_.data(),
                        raw_data.SharedRaw());

        ScopedSchemaHandle handle(*schema);
        const std::string expr = "element_filter(structA, $[price_array] > 20)";
        auto make_elem_plan = [&](const std::string& params_json,
                                  const std::string& hints = "") {
            auto bytes = handle.ParseSearch(expr,
                                            "structA[array_vec]",
                                            kTopK,
                                            knowhere::metric::L2,
                                            params_json,
                                            3,
                                            hints);
            return CreateSearchPlanByExpr(schema, bytes.data(), bytes.size());
        };

        auto pre_plan = make_elem_plan(R"({"ef": 32})");
        auto in_hint_plan = make_elem_plan(R"({"ef": 32})", "in_filter");
        ASSERT_NE(pre_plan, nullptr);
        ASSERT_NE(in_hint_plan, nullptr);

        auto ph_raw =
            CreatePlaceholderGroup<milvus::FloatVector>(1, kDim, 1024, true);
        auto ph =
            ParsePlaceholderGroup(pre_plan.get(), ph_raw.SerializeAsString());

        auto prev_provider =
            opentelemetry::trace::Provider::GetTracerProvider();
        auto prev_root = tracer::GetRootSpan();
        const bool prev_trace_enabled = tracer::IsTraceEnabled();
        auto restore_trace = folly::makeGuard([&]() {
            tracer::TraceConfig restore_cfg{};
            restore_cfg.exporter = prev_trace_enabled ? "stdout" : "noop";
            tracer::initTelemetry(restore_cfg);
            opentelemetry::trace::Provider::SetTracerProvider(prev_provider);
            tracer::SetRootSpan(prev_root);
        });
        tracer::SetRootSpan(nullptr);
        tracer::TraceConfig trace_cfg{};
        trace_cfg.exporter = "stdout";
        trace_cfg.sampleFraction = 1.0;
        tracer::initTelemetry(trace_cfg);

        auto capture_search = [&](const Plan* plan) {
            testing::internal::CaptureStdout();
            auto guard = folly::makeGuard(
                [] { testing::internal::GetCapturedStdout(); });
            segment->Search(plan, ph.get(), MAX_TIMESTAMP);
            auto provider = opentelemetry::trace::Provider::GetTracerProvider();
            if (auto* sdk =
                    dynamic_cast<opentelemetry::sdk::trace::TracerProvider*>(
                        provider.get())) {
                EXPECT_TRUE(sdk->ForceFlush());
            }
            auto text = testing::internal::GetCapturedStdout();
            guard.dismiss();
            text.erase(
                std::remove_if(text.begin(),
                               text.end(),
                               [](unsigned char c) { return std::isspace(c); }),
                text.end());
            return text;
        };

        const double pre_before =
            milvus::monitor::
                internal_core_search_filter_strategy_pre_filter_total.Value();
        const double fb_before =
            milvus::monitor::
                internal_core_search_filter_strategy_pre_fallback_total.Value();
        const auto seg_tag =
            "segment_id:" + std::to_string(segment->get_segment_id());

        const auto pre_trace = capture_search(pre_plan.get());
        EXPECT_DOUBLE_EQ(
            milvus::monitor::
                    internal_core_search_filter_strategy_pre_filter_total
                        .Value() -
                pre_before,
            1.0);
        EXPECT_NE(pre_trace.find("PhyVectorSearchNode::Execute"),
                  std::string::npos);
        EXPECT_NE(pre_trace.find(seg_tag), std::string::npos);
        EXPECT_NE(pre_trace.find("filter_strategy:pre_filter"),
                  std::string::npos);

        const auto fb_trace = capture_search(in_hint_plan.get());
        EXPECT_DOUBLE_EQ(
            milvus::monitor::
                    internal_core_search_filter_strategy_pre_fallback_total
                        .Value() -
                fb_before,
            1.0);
        EXPECT_NE(fb_trace.find("PhyVectorSearchNode::Execute"),
                  std::string::npos);
        EXPECT_NE(fb_trace.find(seg_tag), std::string::npos);
        EXPECT_NE(fb_trace.find("filter_strategy:pre_fallback"),
                  std::string::npos);
    };

    run_for_array_len(kArrayLen);
    run_for_array_len(0);
}
