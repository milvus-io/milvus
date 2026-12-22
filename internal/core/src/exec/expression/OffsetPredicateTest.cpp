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
#include <gtest/gtest.h>

#include <atomic>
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
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "exec/Driver.h"
#include "exec/QueryContext.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/OffsetPredicate.h"
#include "index/BitmapIndex.h"
#include "index/InvertedIndexTantivy.h"
#include "index/NgramInvertedIndex.h"
#include "index/ScalarIndexSort.h"
#include "index/StringIndexSort.h"
#include "index/IndexFactory.h"
#include "index/VectorDiskIndex.h"
#include "index/VectorIndexValidDataUtils.h"
#include "index/VectorMemIndex.h"
#include "knowhere/comp/index_param.h"
#include "pb/plan.pb.h"
#include "pb/segcore.pb.h"
#include "mmap/ChunkedColumn.h"
#include "query/Plan.h"
#include "query/PlanNode.h"
#include "query/PlanProto.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentSealed.h"
#include "index/json_stats/JsonKeyStats.h"
#include "segcore/segcore_init_c.h"
#include "test_utils/DataGen.h"
#include "test_utils/cachinglayer_test_utils.h"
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
    auto vec_idx = GenVecIndexing(
        rows, dim, vec_data, knowhere::IndexEnum::INDEX_HNSW, false);
    LoadIndexInfo vec_info{};
    vec_info.field_id = vec_fid.get();
    vec_info.field_type = DataType::VECTOR_FLOAT;
    vec_info.index_params["index_type"] = knowhere::IndexEnum::INDEX_HNSW;
    vec_info.index_params["metric_type"] = knowhere::metric::L2;
    vec_info.cache_index = CreateTestCacheIndex("vec_hnsw", std::move(vec_idx));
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

    auto sort_str_idx = index::CreateStringIndexSort();
    sort_str_idx->Build(kChunkRows, str_vals.data());
    LoadIndexInfo sort_str_info{};
    sort_str_info.field_id = str_fid.get();
    sort_str_info.field_type = DataType::VARCHAR;
    sort_str_info.index_params = GenIndexParams(sort_str_idx.get());
    sort_str_info.cache_index =
        CreateTestCacheIndex("str_sort", std::move(sort_str_idx));
    idx_seg->LoadIndex(sort_str_info);

    auto sort_num_idx = index::CreateScalarIndexSort<int64_t>();
    sort_num_idx->Build(kChunkRows, num_vals.data());
    LoadIndexInfo sort_num_info{};
    sort_num_info.field_id = num_fid.get();
    sort_num_info.field_type = DataType::INT64;
    sort_num_info.index_params = GenIndexParams(sort_num_idx.get());
    sort_num_info.cache_index =
        CreateTestCacheIndex("num_sort", std::move(sort_num_idx));
    idx_seg->LoadIndex(sort_num_info);

    auto inv_idx = std::make_unique<index::InvertedIndexTantivy<std::string>>();
    inv_idx->BuildWithRawDataForUT(kChunkRows, str_vals.data());
    LoadIndexInfo inv_info{};
    inv_info.field_id = inv_fid.get();
    inv_info.field_type = DataType::VARCHAR;
    inv_info.index_params = GenIndexParams(inv_idx.get());
    inv_info.cache_index = CreateTestCacheIndex("inv_only", std::move(inv_idx));
    idx_seg->LoadIndex(inv_info);

    auto ngram_idx = std::make_unique<index::NgramInvertedIndex>(
        storage::FileManagerContext(),
        index::NgramParams{
            .loading_index = false, .min_gram = 2, .max_gram = 4});
    ngram_idx->BuildWithRawDataForUT(
        kChunkRows, str_vals.data(), Config{{"min_gram", 2}, {"max_gram", 4}});
    LoadIndexInfo ngram_info{};
    ngram_info.field_id = ngram_fid.get();
    ngram_info.field_type = DataType::VARCHAR;
    ngram_info.index_params = {
        {index::INDEX_TYPE, index::NGRAM_INDEX_TYPE},
        {index::MIN_GRAM, "2"},
        {index::MAX_GRAM, "4"},
    };
    ngram_info.cache_index =
        CreateTestCacheIndex("ngram_text", std::move(ngram_idx));
    idx_seg->LoadIndex(ngram_info);

    auto json_idx =
        std::make_unique<index::InvertedIndexTantivy<std::string>>();
    json_idx->BuildWithRawDataForUT(kChunkRows, str_vals.data());
    LoadIndexInfo json_info{};
    json_info.field_id = json_fid.get();
    json_info.field_type = DataType::JSON;
    json_info.index_id = 2001;
    json_info.index_params = {
        {index::INDEX_TYPE, index::INVERTED_INDEX_TYPE},
        {JSON_PATH, "/tag"},
        {JSON_CAST_TYPE, "VARCHAR"},
    };
    json_info.cache_index =
        CreateTestCacheIndex("json_inv", std::move(json_idx));
    idx_seg->LoadIndex(json_info);

    auto inv_raw_idx =
        std::make_unique<index::InvertedIndexTantivy<std::string>>();
    inv_raw_idx->BuildWithRawDataForUT(kChunkRows, str_vals.data());
    LoadIndexInfo inv_raw_info{};
    inv_raw_info.field_id = inv_raw_fid.get();
    inv_raw_info.field_type = DataType::VARCHAR;
    inv_raw_info.index_params = GenIndexParams(inv_raw_idx.get());
    inv_raw_info.cache_index =
        CreateTestCacheIndex("inv_raw", std::move(inv_raw_idx));
    idx_seg->LoadIndex(inv_raw_info);

    auto bmp_idx = std::make_unique<index::BitmapIndex<std::string>>();
    bmp_idx->Build(kChunkRows, str_vals.data());
    ASSERT_TRUE(bmp_idx->HasRawData());
    ASSERT_FALSE(bmp_idx->SupportFastReverseLookup());
    LoadIndexInfo bmp_info{};
    bmp_info.field_id = bmp_fid.get();
    bmp_info.field_type = DataType::VARCHAR;
    bmp_info.index_params = GenIndexParams(bmp_idx.get());
    bmp_info.cache_index =
        CreateTestCacheIndex("bmp_nocache", std::move(bmp_idx));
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
    const bool refine_capable = segment->IsIndexRefineEnabled(nullptr, vec_fid);
    const bool in_filter_supported = segment->SupportsFilterStrategy(
        nullptr, vec_fid, knowhere::FilterStrategy::In);

    auto inv_idx = std::make_unique<index::InvertedIndexTantivy<std::string>>();
    inv_idx->BuildWithRawDataForUT(kRows, texts.data());
    LoadIndexInfo inv_info{};
    inv_info.field_id = inv_fid.get();
    inv_info.field_type = DataType::VARCHAR;
    inv_info.index_params = GenIndexParams(inv_idx.get());
    inv_info.cache_index = CreateTestCacheIndex("inv_only", std::move(inv_idx));
    segment->LoadIndex(inv_info);
    LoadGeneratedDataIntoSegment(
        raw, segment.get(), /*with_mmap=*/false, {inv_fid.get()});
    ASSERT_FALSE(segment->HasFieldData(inv_fid));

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
    EXPECT_EQ(segment->Search(rejected_plan.get(), ph.get(), MAX_TIMESTAMP)
                  ->seg_offsets_,
              pre_res->seg_offsets_);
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

TEST(OffsetPredicateTest,
     AllNullNullableVectorFieldBypassesDeferredFilterAdmission) {
    static std::atomic<int> g_all_null_hook_calls{0};
    g_all_null_hook_calls.store(0, std::memory_order_relaxed);
    SegcoreRegisterInFilterDecisionHook(
        [](double, int64_t, int64_t, bool) -> bool {
            g_all_null_hook_calls.fetch_add(1, std::memory_order_relaxed);
            return true;
        });
    struct HookGuard {
        ~HookGuard() {
            SegcoreRegisterInFilterDecisionHook(nullptr);
        }
    } hook_guard;

    constexpr int kDim = 16;
    constexpr int64_t kRows = 32;
    constexpr int64_t kTopK = 4;
    const auto engine_ver =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    std::vector<uint8_t> all_null_bitmap((kRows + 7) / 8, 0);
    auto all_null_ds = index::GenIdMapDataset(
        0,
        kDim,
        index::ValidDataView{
            true, static_cast<size_t>(kRows), all_null_bitmap.data()});

    // 1. VectorMemIndex (HNSW): all-NULL build + valid_data-only reload skips native Deserialize
    //    and must reject FilterStrategy::In while keeping FilterStrategy::Pre.
    auto mem_idx = std::make_unique<index::VectorMemIndex<float>>(
        DataType::NONE,
        knowhere::IndexEnum::INDEX_HNSW,
        knowhere::metric::L2,
        engine_ver,
        false);
    Config mem_build_conf{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::meta::DIM, std::to_string(kDim)},
        {knowhere::indexparam::M, "16"},
        {knowhere::indexparam::EFCONSTRUCTION, "40"},
    };
    ASSERT_NO_THROW(mem_idx->BuildWithDataset(all_null_ds, mem_build_conf));
    EXPECT_TRUE(mem_idx->SupportsFilterStrategy(knowhere::FilterStrategy::Pre));
    EXPECT_FALSE(mem_idx->SupportsFilterStrategy(knowhere::FilterStrategy::In));

    auto binset = mem_idx->Serialize({});
    ASSERT_TRUE(index::ContainsOnlyValidData(binset));
    auto reloaded_mem_idx = std::make_unique<index::VectorMemIndex<float>>(
        DataType::NONE,
        knowhere::IndexEnum::INDEX_HNSW,
        knowhere::metric::L2,
        engine_ver,
        false);
    ASSERT_NO_THROW(reloaded_mem_idx->Load(
        binset, Config{{DIM_KEY, std::to_string(kDim)}}));
    EXPECT_TRUE(reloaded_mem_idx->SupportsFilterStrategy(
        knowhere::FilterStrategy::Pre));
    EXPECT_FALSE(
        reloaded_mem_idx->SupportsFilterStrategy(knowhere::FilterStrategy::In));

    // 2. VectorDiskAnnIndex (DISKANN): all-NULL build + valid_data-only reload skips native Deserialize
    //    and must also reject FilterStrategy::In.
    {
        auto storage_config = get_default_local_storage_config();
        auto chunk_manager = storage::CreateChunkManager(storage_config);
        auto fs = storage::InitArrowFileSystem(storage_config);
        auto field_meta = gen_field_meta(
            910401, 2, 3, 100, DataType::VECTOR_FLOAT, DataType::NONE, true);
        storage::IndexMeta index_meta{
            3, 100, 1001, 1, "key", "vec", DataType::VECTOR_FLOAT, kDim};
        storage::FileManagerContext fmc(
            field_meta, index_meta, chunk_manager, fs);
        index::CreateIndexInfo create_info{};
        create_info.field_type = DataType::VECTOR_FLOAT;
        create_info.index_type = knowhere::IndexEnum::INDEX_DISKANN;
        create_info.metric_type = knowhere::metric::L2;
        create_info.index_engine_version = engine_ver;

        auto disk_idx =
            index::IndexFactory::GetInstance().CreateIndex(create_info, fmc);
        auto* disk_vec = dynamic_cast<index::VectorIndex*>(disk_idx.get());
        ASSERT_NE(disk_vec, nullptr);
        Config disk_build_conf{
            {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
            {knowhere::meta::DIM, std::to_string(kDim)},
            {index::DISK_ANN_MAX_DEGREE, "24"},
            {index::DISK_ANN_SEARCH_LIST_SIZE, "56"},
            {index::DISK_ANN_PQ_CODE_BUDGET, "0.001"},
            {index::DISK_ANN_BUILD_DRAM_BUDGET, "2"},
            {index::DISK_ANN_BUILD_THREAD_NUM, "2"},
        };
        ASSERT_NO_THROW(
            disk_vec->BuildWithDataset(all_null_ds, disk_build_conf));
        EXPECT_TRUE(
            disk_vec->SupportsFilterStrategy(knowhere::FilterStrategy::Pre));
        EXPECT_FALSE(
            disk_vec->SupportsFilterStrategy(knowhere::FilterStrategy::In));

        auto stats = disk_idx->Upload();
        auto files = stats->GetIndexFiles();
        disk_idx.reset();

        auto reloaded_disk =
            index::IndexFactory::GetInstance().CreateIndex(create_info, fmc);
        auto* reloaded_disk_vec =
            dynamic_cast<index::VectorIndex*>(reloaded_disk.get());
        ASSERT_NE(reloaded_disk_vec, nullptr);
        Config disk_load_conf{
            {"index_files", files},
            {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
            {knowhere::meta::DIM, std::to_string(kDim)},
            {index::DISK_ANN_LOAD_THREAD_NUM, "2"},
            {index::DISK_ANN_SEARCH_CACHE_BUDGET, "0"},
            {LOAD_PRIORITY, proto::common::LoadPriority::HIGH},
        };
        ASSERT_NO_THROW(
            reloaded_disk_vec->Load(tracer::TraceContext{}, disk_load_conf));
        EXPECT_TRUE(reloaded_disk_vec->SupportsFilterStrategy(
            knowhere::FilterStrategy::Pre));
        EXPECT_FALSE(reloaded_disk_vec->SupportsFilterStrategy(
            knowhere::FilterStrategy::In));
    }

    // 3. End-to-end sealed segment search with all-NULL nullable vector index:
    //    bypasses deferred-filter admission (no decision-hook call) and returns empty results
    //    through SearchWithSnapshot() without recursive segment mutex locking.
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, kDim, knowhere::metric::L2, true);
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto str_fid = schema->AddDebugField("text", DataType::VARCHAR);
    schema->set_primary_field_id(pk_fid);

    auto raw = DataGen(schema, kRows, 7);
    for (int i = 0; i < raw.raw_->fields_data_size(); ++i) {
        auto* fd = raw.raw_->mutable_fields_data(i);
        if (fd->field_id() == vec_fid.get()) {
            fd->mutable_vectors()->mutable_float_vector()->clear_data();
            auto* vd = fd->mutable_vectors()->mutable_valid_data();
            vd->Clear();
            for (int64_t r = 0; r < kRows; ++r) {
                vd->Add(false);
            }
        }
    }
    std::vector<std::string> texts(kRows, "alpha_keep_omega");
    SetStringField(raw, str_fid, texts);

    auto segment = CreateSealedSegment(schema);
    LoadIndexInfo vec_info{};
    vec_info.field_id = vec_fid.get();
    vec_info.field_type = DataType::VECTOR_FLOAT;
    vec_info.index_params["index_type"] = knowhere::IndexEnum::INDEX_HNSW;
    vec_info.index_params["metric_type"] = knowhere::metric::L2;
    vec_info.cache_index =
        CreateTestCacheIndex("all_null_vec_hnsw", std::move(reloaded_mem_idx));
    segment->LoadIndex(vec_info);
    LoadGeneratedDataIntoSegment(
        raw, segment.get(), /*with_mmap=*/false, {vec_fid.get()});

    EXPECT_TRUE(segment->SupportsFilterStrategy(
        nullptr, vec_fid, knowhere::FilterStrategy::Pre));
    EXPECT_FALSE(segment->SupportsFilterStrategy(
        nullptr, vec_fid, knowhere::FilterStrategy::In));

    ScopedSchemaHandle handle(*schema);
    auto ph_raw = CreatePlaceholderGroup(1, kDim, 77);
    for (
        const auto& [params, hints] :
        std::vector<std::pair<std::string, std::string>>{
            {R"({"ef":64,"__auto_in_filter":true,"__auto_in_filter_sample_rows":16})",
             ""},
            {R"({"ef":64})", "in_filter"}}) {
        auto bytes = handle.ParseSearch(
            "text like '%keep%'", "vec", kTopK, "L2", params, -1, hints);
        auto plan = CreateSearchPlanByExpr(schema, bytes.data(), bytes.size());
        auto ph = ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());
        auto res = segment->Search(plan.get(), ph.get(), MAX_TIMESTAMP);
        ASSERT_EQ(res->seg_offsets_.size(), static_cast<size_t>(kTopK));
        for (auto off : res->seg_offsets_) {
            EXPECT_EQ(off, INVALID_SEG_OFFSET);
        }
    }
    EXPECT_EQ(g_all_null_hook_calls.load(std::memory_order_relaxed), 0);
}
