// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>

#include "common/ClusterSearchHints.h"
#include "index/Families.h"
#include "query/ClusterQueryBatch.h"
#include "query/Plan.h"
#include "segcore/SegmentSealed.h"
#include "test_utils/DataGen.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/index_test_utils.h"
#include "test_utils/storage_test_utils.h"

namespace milvus::query {
namespace {
ClusterSearchHintsPtr
Hints(knowhere::BatchSearchHints queries) {
    auto hints = std::make_shared<ClusterSearchHints>();
    hints->expected_rows = 80;
    hints->field_id = 101;
    hints->queries = std::move(queries);
    return hints;
}
}  // namespace

TEST(ClusterQueryBatch,
     CopiesThreeStateModesBudgetsAndRejectsMalformedMetadata) {
    uint8_t modes[] = {
        kClusterHintModeUnconstrainedFallback,
        kClusterHintModePrunedEmpty,
        kClusterHintModeClusterList,
    };
    int64_t boundaries[] = {0, 0, 0, 2};
    int32_t ids[] = {123456789, 19};  // distance-first order preserved!
    int64_t total_mccc[] = {0, 0, 5000};
    int64_t budget_k[] = {0, 0, 50};
    int32_t minimal_k[] = {20, 0, 20};
    auto hints = CopyClusterSearchHints(
        80, 101, modes, 3, boundaries, ids, 2, total_mccc, budget_k, minimal_k);
    ASSERT_NE(hints, nullptr);
    ASSERT_FALSE(hints->queries[0]);
    ASSERT_TRUE(hints->queries[1]);
    ASSERT_TRUE(hints->queries[1]->clusters.empty());
    ASSERT_TRUE(hints->queries[2]);
    EXPECT_EQ(hints->queries[2]->clusters,
              (std::vector<int64_t>{123456789, 19}));
    ASSERT_EQ(hints->budgets.size(), 3U);
    EXPECT_EQ(hints->budgets[0].total_mccc, 0);
    EXPECT_EQ(hints->budgets[0].minimal_k, 20);
    EXPECT_EQ(hints->budgets[2].total_mccc, 5000);
    EXPECT_EQ(hints->budgets[2].budget_k, 50);
    EXPECT_EQ(hints->budgets[2].minimal_k, 20);
    ids[0] = 0;
    EXPECT_EQ(hints->queries[2]->clusters[0], 123456789);
    EXPECT_FALSE(hints->Valid(79, 101, 3));
    EXPECT_FALSE(hints->Valid(80, 102, 3));
    EXPECT_EQ(CopyClusterSearchHints(80, 101, modes, 3, boundaries, ids, 2),
              nullptr);
    ids[0] = 19;
    // CLUSTER_LIST with 0 cluster IDs must be rejected.
    modes[1] = kClusterHintModeClusterList;
    EXPECT_EQ(CopyClusterSearchHints(80, 101, modes, 3, boundaries, ids, 2),
              nullptr);
    // PRUNED_EMPTY or UNCONSTRAINED_FALLBACK with non-empty cluster IDs must be rejected.
    modes[1] = kClusterHintModePrunedEmpty;
    modes[2] = kClusterHintModePrunedEmpty;
    EXPECT_EQ(CopyClusterSearchHints(80, 101, modes, 3, boundaries, ids, 2),
              nullptr);
    // Unknown mode value 3 must be rejected.
    modes[2] = 3;
    EXPECT_EQ(CopyClusterSearchHints(80, 101, modes, 3, boundaries, ids, 2),
              nullptr);
}

TEST(ClusterQueryBatch, AllActiveReusesOriginalTensorAndHints) {
    const float vectors[] = {1, 2, 3, 4};
    auto hints = Hints({std::nullopt, knowhere::SearchHint{{17}}});
    ClusterQueryBatch batch(vectors, 2, 2 * sizeof(float), hints);
    EXPECT_TRUE(batch.AllActive());
    EXPECT_EQ(batch.NQ(), 2);
    EXPECT_EQ(batch.Vectors(), vectors);
    EXPECT_EQ(batch.Hints(), hints);
}

TEST(ClusterQueryBatch, UnaddressableOptionalHintsFallBackBeforeCopy) {
    const uint8_t mode = kClusterHintModePrunedEmpty;
    const int64_t offsets[] = {0, 0};
    const int32_t ids[] = {1};
    const auto too_many = std::numeric_limits<int64_t>::max();
    EXPECT_EQ(
        CopyClusterSearchHints(80, 101, &mode, too_many, offsets, nullptr, 0),
        nullptr);
    EXPECT_EQ(CopyClusterSearchHints(80, 101, &mode, 1, offsets, ids, too_many),
              nullptr);
}

TEST(ClusterQueryBatch, AllEmptyHasNoANNQueries) {
    const float vectors[] = {1, 2, 3, 4};
    ClusterQueryBatch batch(
        vectors,
        2,
        2 * sizeof(float),
        Hints({knowhere::SearchHint{}, knowhere::SearchHint{}}));
    EXPECT_EQ(batch.NQ(), 0);
}

TEST(ClusterQueryBatch,
     GatherPreservesTypedBytesAndScatterMetricAwareSentinels) {
    const uint16_t vectors[] = {0x1234, 0x5678, 0xABCD, 0xEF12, 0x3456, 0x789A};
    ClusterQueryBatch batch(vectors,
                            3,
                            2 * sizeof(uint16_t),
                            Hints({knowhere::SearchHint{{17}},
                                   knowhere::SearchHint{},
                                   std::nullopt}));
    ASSERT_EQ(batch.NQ(), 2);
    const auto* compact = static_cast<const uint16_t*>(batch.Vectors());
    EXPECT_EQ(compact[0], vectors[0]);
    EXPECT_EQ(compact[1], vectors[1]);
    EXPECT_EQ(compact[2], vectors[4]);
    EXPECT_EQ(compact[3], vectors[5]);
    ASSERT_EQ(batch.Hints()->queries.size(), 2);
    EXPECT_FALSE(batch.Hints()->queries[1]);

    // L2 uses +FLT_MAX before segment_c's -1 flip; IP/COSINE uses -FLT_MAX.
    SearchResult l2_res;
    l2_res.total_nq_ = 2;
    l2_res.unity_topK_ = 2;
    l2_res.seg_offsets_ = {7, 9, 11, INVALID_SEG_OFFSET};
    l2_res.distances_ = {1, 2, 3, 0};
    batch.Scatter(l2_res, "L2");
    EXPECT_EQ(l2_res.total_nq_, 3);
    EXPECT_EQ(l2_res.seg_offsets_,
              (std::vector<int64_t>{7,
                                    9,
                                    INVALID_SEG_OFFSET,
                                    INVALID_SEG_OFFSET,
                                    11,
                                    INVALID_SEG_OFFSET}));
    EXPECT_EQ(l2_res.distances_,
              (std::vector<float>{1,
                                  2,
                                  std::numeric_limits<float>::max(),
                                  std::numeric_limits<float>::max(),
                                  3,
                                  0}));

    SearchResult ip_res;
    ip_res.total_nq_ = 2;
    ip_res.unity_topK_ = 2;
    ip_res.seg_offsets_ = {7, 9, 11, INVALID_SEG_OFFSET};
    ip_res.distances_ = {1, 2, 3, 0};
    batch.Scatter(ip_res, "IP");
    EXPECT_EQ(ip_res.distances_,
              (std::vector<float>{1,
                                  2,
                                  -std::numeric_limits<float>::max(),
                                  -std::numeric_limits<float>::max(),
                                  3,
                                  0}));
}

TEST(ClusterQueryBatch, WhitelistsSupportedKnowhereCpuAnnIndexTypesOnly) {
    EXPECT_TRUE(
        IsClusterSupportedKnowhereIndexType(knowhere::IndexEnum::INDEX_HNSW));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_HNSW_SQ));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_HNSW_PQ));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_HNSW_PRQ));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_FAISS_IVFSQ8));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_FAISS_IVFPQ));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_FAISS_IVFRABITQ));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_FAISS_SCANN));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_DISKANN));
    EXPECT_TRUE(
        IsClusterSupportedKnowhereIndexType(knowhere::IndexEnum::INDEX_AISAQ));

    // Exact brute-force, GPU, binary, and sparse index types must always be excluded.
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_FAISS_IDMAP));
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_SVS_FLAT));
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_GPU_BRUTEFORCE));
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_CUVS_BRUTEFORCE));
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_GPU_IVFFLAT));
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_CUVS_IVFFLAT));
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_GPU_CAGRA));
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_CUVS_CAGRA));
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_FAISS_BIN_IVFFLAT));
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX));
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(""));
}

TEST(ClusterQueryBatch,
     ExecPlanNodeVisitorSkipsPrunedEmptyFastReturnOnFlatIndex) {
    constexpr int64_t rows = 16;
    constexpr int dim = 8;
    constexpr int topK = 3;
    constexpr int nq = 2;

    auto run_with_index = [&](const knowhere::IndexType& index_type) {
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
        auto vec_fid = schema->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
        schema->set_primary_field_id(pk_fid);

        auto data = segcore::DataGen(schema, rows);
        auto segment = CreateSealedWithFieldDataLoaded(schema, data);
        auto vectors = data.get_col<float>(vec_fid);
        auto reader = BuildTestVectorIndex<float>(
            rows,
            dim,
            vectors.data(),
            index_type,
            knowhere::metric::L2,
            knowhere::Json{{knowhere::indexparam::NLIST, "4"},
                           {knowhere::meta::DEVICE_ID, 0}});
        segcore::LoadIndexInfo load_index{};
        load_index.field_id = vec_fid.get();
        load_index.field_type = DataType::VECTOR_FLOAT;
        load_index.index_params = GenIndexParams(reader.get());
        SetTestIndexMetadata(
            load_index, *reader, milvus::index::families::kVectorMem);
        load_index.index = CreateTestIndex("test-vec", std::move(reader));
        segment->LoadIndex(load_index);
        segment->DropFieldData(vec_fid);

        segcore::ScopedSchemaHandle handle(*schema);
        auto plan_bytes =
            handle.ParseSearch("", "vec", topK, "L2", R"({"nprobe": 4})", 3);
        auto plan = CreateSearchPlanByExpr(
            schema, plan_bytes.data(), plan_bytes.size());
        auto ph_raw = segcore::CreatePlaceholderGroup(nq, dim, 42);
        auto ph_group =
            ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

        auto ordinary = segment->Search(plan.get(), ph_group.get(), 1ULL << 62);
        auto empty_hints = std::make_shared<ClusterSearchHints>();
        empty_hints->expected_rows = rows;
        empty_hints->field_id = vec_fid.get();
        empty_hints->queries = {knowhere::SearchHint{}, knowhere::SearchHint{}};
        auto hinted = segment->Search(plan.get(),
                                      ph_group.get(),
                                      1ULL << 62,
                                      folly::CancellationToken(),
                                      0,
                                      0,
                                      0,
                                      false,
                                      false,
                                      nullptr,
                                      nullptr,
                                      empty_hints);
        return std::make_pair(std::move(ordinary), std::move(hinted));
    };

    // 1. Native FLAT (INDEX_FAISS_IDMAP) must NOT short-circuit to empty; it must fall back to full search.
    auto [flat_ordinary, flat_hinted] =
        run_with_index(knowhere::IndexEnum::INDEX_FAISS_IDMAP);
    ASSERT_NE(flat_ordinary, nullptr);
    ASSERT_NE(flat_hinted, nullptr);
    EXPECT_EQ(flat_hinted->unity_topK_, topK);
    EXPECT_EQ(flat_hinted->seg_offsets_, flat_ordinary->seg_offsets_);
    EXPECT_EQ(flat_hinted->distances_, flat_ordinary->distances_);

    // 2. Supported CPU ANN (INDEX_FAISS_IVFFLAT) DOES take the zero-I/O PRUNED_EMPTY short-circuit.
    auto [ann_ordinary, ann_hinted] =
        run_with_index(knowhere::IndexEnum::INDEX_FAISS_IVFFLAT);
    ASSERT_NE(ann_ordinary, nullptr);
    ASSERT_NE(ann_hinted, nullptr);
    EXPECT_EQ(ann_ordinary->unity_topK_, topK);
    EXPECT_EQ(ann_hinted->unity_topK_, 0);
    EXPECT_TRUE(ann_hinted->seg_offsets_.empty());
}

TEST(
    ClusterQueryBatch,
    SealedSearchWithoutClusterLayoutAndColumnScanRunSurvivingQueriesAsOrdinary) {
    constexpr int64_t rows = 16;
    constexpr int dim = 8;
    constexpr int topK = 3;
    constexpr int nq = 2;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto vec_fid = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
    schema->set_primary_field_id(pk_fid);

    auto data = segcore::DataGen(schema, rows);
    segcore::ScopedSchemaHandle handle(*schema);
    auto plan_bytes =
        handle.ParseSearch("", "vec", topK, "L2", R"({"nprobe": 4})", 3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_bytes.data(), plan_bytes.size());
    auto ph_raw = segcore::CreatePlaceholderGroup(nq, dim, 77);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

    auto mixed_hints = std::make_shared<ClusterSearchHints>();
    mixed_hints->expected_rows = rows;
    mixed_hints->field_id = vec_fid.get();
    mixed_hints->queries = {knowhere::SearchHint{{1}}, knowhere::SearchHint{}};

    // 1. Unindexed sealed segment (SearchOnSealedColumn): q0 runs ordinary brute-force column scan,
    //    q1 is pruned empty before scanning.
    auto col_segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto col_ordinary =
        col_segment->Search(plan.get(), ph_group.get(), 1ULL << 62);
    auto col_hinted = col_segment->Search(plan.get(),
                                          ph_group.get(),
                                          1ULL << 62,
                                          folly::CancellationToken(),
                                          0,
                                          0,
                                          0,
                                          false,
                                          false,
                                          nullptr,
                                          nullptr,
                                          mixed_hints);
    ASSERT_NE(col_ordinary, nullptr);
    ASSERT_NE(col_hinted, nullptr);
    ASSERT_EQ(col_hinted->seg_offsets_.size(), static_cast<size_t>(nq * topK));
    for (int k = 0; k < topK; ++k) {
        EXPECT_EQ(col_hinted->seg_offsets_[k], col_ordinary->seg_offsets_[k]);
        EXPECT_FLOAT_EQ(col_hinted->distances_[k], col_ordinary->distances_[k]);
        EXPECT_EQ(col_hinted->seg_offsets_[topK + k], INVALID_SEG_OFFSET);
    }

    // 2. Indexed segment whose index ignores intra-segment cluster hints (IVF_FLAT):
    //    q0 runs ordinary full-index search, q1 is pruned empty by ClusterQueryBatch.
    auto idx_segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto vectors = data.get_col<float>(vec_fid);
    auto reader = BuildTestVectorIndex<float>(
        rows,
        dim,
        vectors.data(),
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
        knowhere::metric::L2,
        knowhere::Json{{knowhere::indexparam::NLIST, "4"},
                       {knowhere::meta::DEVICE_ID, 0}});
    segcore::LoadIndexInfo load_index{};
    load_index.field_id = vec_fid.get();
    load_index.field_type = DataType::VECTOR_FLOAT;
    load_index.index_params = GenIndexParams(reader.get());
    SetTestIndexMetadata(
        load_index, *reader, milvus::index::families::kVectorMem);
    load_index.index = CreateTestIndex("test-vec-no-layout", std::move(reader));
    idx_segment->LoadIndex(load_index);
    idx_segment->DropFieldData(vec_fid);

    auto idx_ordinary =
        idx_segment->Search(plan.get(), ph_group.get(), 1ULL << 62);
    auto idx_hinted = idx_segment->Search(plan.get(),
                                          ph_group.get(),
                                          1ULL << 62,
                                          folly::CancellationToken(),
                                          0,
                                          0,
                                          0,
                                          false,
                                          false,
                                          nullptr,
                                          nullptr,
                                          mixed_hints);
    ASSERT_NE(idx_ordinary, nullptr);
    ASSERT_NE(idx_hinted, nullptr);
    ASSERT_EQ(idx_hinted->seg_offsets_.size(), static_cast<size_t>(nq * topK));
    for (int k = 0; k < topK; ++k) {
        EXPECT_EQ(idx_hinted->seg_offsets_[k], idx_ordinary->seg_offsets_[k]);
        EXPECT_FLOAT_EQ(idx_hinted->distances_[k], idx_ordinary->distances_[k]);
        EXPECT_EQ(idx_hinted->seg_offsets_[topK + k], INVALID_SEG_OFFSET);
    }
}

TEST(ClusterQueryBatch, ClampMinimalScopeSearchParamsOnGroupHitFallback) {
    ClusterSearchHints fallback_hints;
    fallback_hints.expected_rows = 100;
    fallback_hints.field_id = 101;
    fallback_hints.queries = {std::nullopt, std::nullopt};
    fallback_hints.budgets = {{0, 0, 20}, {0, 0, 24}};

    // 1. HNSW clamps ef = min(128, max(topK=10, max_minimal_k=24)) = 24.
    nlohmann::json hnsw_params = {{"ef", 128}};
    EXPECT_TRUE(ClampClusterMinimalScopeSearchParams(
        hnsw_params, knowhere::IndexEnum::INDEX_HNSW, 10, fallback_hints));
    EXPECT_EQ(hnsw_params.at("ef").get<int64_t>(), 24);

    // When topK=32 > max_minimal_k=24, floor stays >= topK (32).
    nlohmann::json hnsw_topk_floor = {{"ef", 128}};
    EXPECT_TRUE(
        ClampClusterMinimalScopeSearchParams(hnsw_topk_floor,
                                             knowhere::IndexEnum::INDEX_HNSW_SQ,
                                             32,
                                             fallback_hints));
    EXPECT_EQ(hnsw_topk_floor.at("ef").get<int64_t>(), 32);

    // 2. DISKANN / AISAQ clamp both search_list and search_list_size.
    nlohmann::json disk_params = {{"search_list", 150}};
    EXPECT_TRUE(ClampClusterMinimalScopeSearchParams(
        disk_params, knowhere::IndexEnum::INDEX_DISKANN, 10, fallback_hints));
    EXPECT_EQ(disk_params.at("search_list").get<int64_t>(), 24);
    EXPECT_EQ(disk_params.at("search_list_size").get<int64_t>(), 24);

    // 3. IVF & SCANN clamp nprobe = 1 (and SCANN clamps explicit reorder_k).
    nlohmann::json ivf_params = {{"nprobe", 32}};
    EXPECT_TRUE(ClampClusterMinimalScopeSearchParams(
        ivf_params,
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
        10,
        fallback_hints));
    EXPECT_EQ(ivf_params.at("nprobe").get<int64_t>(), 1);

    nlohmann::json scann_params = {{"nprobe", 32}, {"reorder_k", 200}};
    EXPECT_TRUE(ClampClusterMinimalScopeSearchParams(
        scann_params,
        knowhere::IndexEnum::INDEX_FAISS_SCANN,
        10,
        fallback_hints));
    EXPECT_EQ(scann_params.at("nprobe").get<int64_t>(), 1);
    EXPECT_EQ(scann_params.at("reorder_k").get<int64_t>(), 24);

    // 4. Mixed CLUSTER_LIST + UNCONSTRAINED_FALLBACK or ordinary fallback (minimal_k == 0) must NOT clamp.
    ClusterSearchHints mixed = fallback_hints;
    mixed.queries[0] = knowhere::SearchHint{{3}};
    nlohmann::json untouched = {{"ef", 128}};
    EXPECT_FALSE(ClampClusterMinimalScopeSearchParams(
        untouched, knowhere::IndexEnum::INDEX_HNSW, 10, mixed));
    EXPECT_EQ(untouched.at("ef").get<int64_t>(), 128);

    ClusterSearchHints fail_open = fallback_hints;
    fail_open.budgets[1].minimal_k = 0;
    EXPECT_FALSE(ClampClusterMinimalScopeSearchParams(
        untouched, knowhere::IndexEnum::INDEX_HNSW, 10, fail_open));
    EXPECT_EQ(untouched.at("ef").get<int64_t>(), 128);
}
}  // namespace milvus::query
