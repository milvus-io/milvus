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
#include "segcore/reduce/Reduce.h"
#include "test_utils/DataGen.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/index_test_utils.h"
#include "test_utils/storage_test_utils.h"

namespace milvus::query {
namespace {
ClusterSearchHintsPtr
Hints(int64_t original_nq,
      std::vector<int64_t> active_indices,
      knowhere::BatchSearchHints queries) {
    auto hints = std::make_shared<ClusterSearchHints>();
    hints->expected_rows = 80;
    hints->field_id = 101;
    hints->original_nq = original_nq;
    hints->active_indices = std::move(active_indices);
    hints->queries = std::move(queries);
    return hints;
}
}  // namespace

TEST(ClusterQueryBatch,
     CopiesSparseCSRPerQueryBudgetsAndRejectsMalformedMetadata) {
    // q0: UNCONSTRAINED_FALLBACK (count=0), q1: omitted PRUNED_EMPTY, q2: CLUSTER_LIST [123456789, 19] (topk=35, budget=192)
    uint32_t query_indices[] = {0, 2};
    uint32_t cluster_counts[] = {0, 2};
    int32_t ids[] = {123456789, 19};  // distance-first order preserved!
    int32_t topks[] = {0, 35};
    int32_t budgets[] = {0, 192};

    auto hints = CopyClusterSearchHints(80,
                                        101,
                                        3,
                                        query_indices,
                                        cluster_counts,
                                        2,
                                        ids,
                                        2,
                                        topks,
                                        2,
                                        budgets,
                                        2);
    ASSERT_NE(hints, nullptr);
    EXPECT_EQ(hints->original_nq, 3);
    EXPECT_EQ(hints->active_indices, (std::vector<int64_t>{0, 2}));
    ASSERT_EQ(hints->queries.size(), 2U);
    EXPECT_FALSE(hints->queries[0].has_value());
    ASSERT_TRUE(hints->queries[1].has_value());
    EXPECT_EQ(hints->queries[1]->clusters,
              (std::vector<int32_t>{123456789, 19}));
    EXPECT_EQ(hints->queries[1]->topk, 35U);
    EXPECT_EQ(hints->queries[1]->search_budget, 192U);

    // Mutation of caller buffers must not affect copied hints.
    ids[0] = 0;
    EXPECT_EQ(hints->queries[1]->clusters[0], 123456789);
    EXPECT_FALSE(hints->Valid(79, 101, 3));
    EXPECT_FALSE(hints->Valid(80, 102, 3));
    EXPECT_FALSE(hints->Valid(80, 101, 4));
    // Cluster ID 0 rejected.
    EXPECT_EQ(CopyClusterSearchHints(
                  80, 101, 3, query_indices, cluster_counts, 2, ids, 2),
              nullptr);
    ids[0] = 19;

    // Negative topk or negative search_budget rejected.
    int32_t bad_topks[] = {0, -1};
    EXPECT_EQ(CopyClusterSearchHints(80,
                                     101,
                                     3,
                                     query_indices,
                                     cluster_counts,
                                     2,
                                     ids,
                                     2,
                                     bad_topks,
                                     2,
                                     budgets,
                                     2),
              nullptr);
    int32_t bad_budgets[] = {0, -5};
    EXPECT_EQ(CopyClusterSearchHints(80,
                                     101,
                                     3,
                                     query_indices,
                                     cluster_counts,
                                     2,
                                     ids,
                                     2,
                                     topks,
                                     2,
                                     bad_budgets,
                                     2),
              nullptr);

    // Non-ascending or out-of-bounds query_indices rejected.
    uint32_t dup_q[] = {1, 1};
    EXPECT_EQ(
        CopyClusterSearchHints(80, 101, 3, dup_q, cluster_counts, 2, ids, 2),
        nullptr);
    uint32_t oob_q[] = {0, 3};
    EXPECT_EQ(
        CopyClusterSearchHints(80, 101, 3, oob_q, cluster_counts, 2, ids, 2),
        nullptr);

    // Mismatched cluster_counts sum rejected.
    uint32_t bad_counts[] = {0, 1};
    EXPECT_EQ(CopyClusterSearchHints(
                  80, 101, 3, query_indices, bad_counts, 2, ids, 2),
              nullptr);

    // Valid all-PRUNED_EMPTY batch (active_count == 0, id_count == 0).
    auto all_empty =
        CopyClusterSearchHints(80, 101, 3, nullptr, nullptr, 0, nullptr, 0);
    ASSERT_NE(all_empty, nullptr);
    EXPECT_TRUE(all_empty->active_indices.empty());
    EXPECT_TRUE(all_empty->queries.empty());
    EXPECT_TRUE(all_empty->Valid(80, 101, 3));
}

TEST(ClusterQueryBatch, AllActiveReusesOriginalTensorAndHints) {
    const float vectors[] = {1, 2, 3, 4};
    auto hints =
        Hints(2, {0, 1}, {std::nullopt, knowhere::SearchHint{{17}, 24, 96}});
    ClusterQueryBatch batch(vectors, 2, 2 * sizeof(float), hints);
    EXPECT_TRUE(batch.AllActive());
    EXPECT_EQ(batch.NQ(), 2);
    EXPECT_EQ(batch.Vectors(), vectors);
    EXPECT_EQ(batch.Hints(), hints);
    ASSERT_TRUE(batch.Hints()->queries[1].has_value());
    EXPECT_EQ(batch.Hints()->queries[1]->topk, 24U);
    EXPECT_EQ(batch.Hints()->queries[1]->search_budget, 96U);
}

TEST(ClusterQueryBatch, UnaddressableOptionalHintsFallBackBeforeCopy) {
    const uint32_t qi = 0;
    const uint32_t cc = 1;
    const int32_t ids[] = {1};
    const auto too_many = std::numeric_limits<int64_t>::max();
    EXPECT_EQ(CopyClusterSearchHints(80, 101, too_many, &qi, &cc, 1, ids, 1),
              nullptr);
    EXPECT_EQ(CopyClusterSearchHints(80, 101, 1, &qi, &cc, 1, ids, too_many),
              nullptr);
}

TEST(ClusterQueryBatch, AllEmptyHasNoANNQueries) {
    const float vectors[] = {1, 2, 3, 4};
    ClusterQueryBatch batch(vectors, 2, 2 * sizeof(float), Hints(2, {}, {}));
    EXPECT_EQ(batch.NQ(), 0);
}

TEST(ClusterQueryBatch,
     GatherPreservesTypedBytesAndScatterMetricAwareSentinels) {
    const uint16_t vectors[] = {0x1234, 0x5678, 0xABCD, 0xEF12, 0x3456, 0x789A};
    ClusterQueryBatch batch(
        vectors,
        3,
        2 * sizeof(uint16_t),
        Hints(3, {0, 2}, {knowhere::SearchHint{{17}, 19, 64}, std::nullopt}));
    ASSERT_EQ(batch.NQ(), 2);
    const auto* compact = static_cast<const uint16_t*>(batch.Vectors());
    EXPECT_EQ(compact[0], vectors[0]);
    EXPECT_EQ(compact[1], vectors[1]);
    EXPECT_EQ(compact[2], vectors[4]);
    EXPECT_EQ(compact[3], vectors[5]);
    ASSERT_EQ(batch.Hints()->queries.size(), 2U);
    EXPECT_EQ(batch.Hints()->queries[0]->topk, 19U);
    EXPECT_FALSE(batch.Hints()->queries[1].has_value());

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

TEST(ClusterQueryBatch, BlacklistsOnlyExactBruteForceFlatKnowhereIndexTypes) {
    // Every registered Knowhere index must match `!FeatureCheck(name, feature::KNN)`.
    const auto& feature_map = knowhere::IndexFactory::GetIndexFeatures();
    ASSERT_FALSE(feature_map.empty());
    for (const auto& [name, features] : feature_map) {
        const bool is_exact_knn = (features & knowhere::feature::KNN) != 0;
        EXPECT_EQ(IsClusterSupportedKnowhereIndexType(name), !is_exact_knn)
            << "index=" << name << " features=" << features;
    }

    EXPECT_TRUE(
        IsClusterSupportedKnowhereIndexType(knowhere::IndexEnum::INDEX_HNSW));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_HNSW_SQ));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_FAISS_SCANN));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_DISKANN));
    EXPECT_TRUE(
        IsClusterSupportedKnowhereIndexType(knowhere::IndexEnum::INDEX_AISAQ));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_GPU_CAGRA));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType("CUSTOM_ANN_PLUGIN"));
    EXPECT_TRUE(IsClusterSupportedKnowhereIndexType("AUTOINDEX"));

    // Registered exact KNN indexes and empty index_type are excluded.
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_FAISS_IDMAP));
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(
        knowhere::IndexEnum::INDEX_FAISS_BIN_IDMAP));
    EXPECT_FALSE(IsClusterSupportedKnowhereIndexType("BINFLAT"));
    if (feature_map.count(knowhere::IndexEnum::INDEX_SVS_FLAT) > 0) {
        EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(
            knowhere::IndexEnum::INDEX_SVS_FLAT));
    }
    for (const auto& gpu_exact : {knowhere::IndexEnum::INDEX_FAISS_GPU_IDMAP,
                                  knowhere::IndexEnum::INDEX_GPU_BRUTEFORCE,
                                  knowhere::IndexEnum::INDEX_CUVS_BRUTEFORCE}) {
        if (feature_map.count(gpu_exact) > 0) {
            EXPECT_FALSE(IsClusterSupportedKnowhereIndexType(gpu_exact));
        }
    }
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
        empty_hints->original_nq = nq;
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

    auto [flat_ordinary, flat_hinted] =
        run_with_index(knowhere::IndexEnum::INDEX_FAISS_IDMAP);
    ASSERT_NE(flat_ordinary, nullptr);
    ASSERT_NE(flat_hinted, nullptr);
    EXPECT_EQ(flat_hinted->unity_topK_, topK);
    EXPECT_EQ(flat_hinted->seg_offsets_, flat_ordinary->seg_offsets_);
    EXPECT_EQ(flat_hinted->distances_, flat_ordinary->distances_);

    auto [ann_ordinary, ann_hinted] =
        run_with_index(knowhere::IndexEnum::INDEX_FAISS_IVFFLAT);
    ASSERT_NE(ann_ordinary, nullptr);
    ASSERT_NE(ann_hinted, nullptr);
    EXPECT_EQ(ann_ordinary->unity_topK_, topK);
    EXPECT_EQ(ann_hinted->unity_topK_, 0);
    EXPECT_TRUE(ann_hinted->seg_offsets_.empty());
}

TEST(ClusterQueryBatch,
     PerSegmentHeterogeneousTopKShrinksSegmentUnityTopKAndReducesToGlobalTopK) {
    constexpr int64_t rows = 16;
    constexpr int dim = 8;
    constexpr int global_topK = 5;
    constexpr int nq = 2;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto vec_fid = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
    schema->set_primary_field_id(pk_fid);

    auto make_indexed_seg = [&](int seed) {
        auto data = segcore::DataGen(schema, rows, seed);
        auto seg = CreateSealedWithFieldDataLoaded(schema, data);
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
        load_index.index = CreateTestIndex("test-ivf", std::move(reader));
        seg->LoadIndex(load_index);
        seg->DropFieldData(vec_fid);
        return seg;
    };

    auto seg1 = make_indexed_seg(11);
    auto seg2 = make_indexed_seg(29);

    segcore::ScopedSchemaHandle handle(*schema);
    auto plan_bytes =
        handle.ParseSearch("", "vec", global_topK, "L2", R"({"nprobe": 4})", 3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_bytes.data(), plan_bytes.size());
    auto ph_raw = segcore::CreatePlaceholderGroup(nq, dim, 77);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

    // Heterogeneous per-query budgets across two segments:
    // Seg 1: q0 active (topk=2, budget=4), q1 pruned (omitted from active_indices) -> unity_topK_ = 2, q1 scattered -1.
    // Seg 2: q0 active (topk=1, budget=4), q1 active (topk=4, budget=4) on the SAME segment -> unity_topK_ shrunk from 5 to 4.
    const uint32_t q_idx1[] = {0};
    const uint32_t c_cnt1[] = {1};
    const int32_t c_ids1[] = {1};
    const int32_t topks1[] = {2};
    const int32_t budgets1[] = {4};
    auto hints1 = CopyClusterSearchHints(rows,
                                         vec_fid.get(),
                                         nq,
                                         q_idx1,
                                         c_cnt1,
                                         1,
                                         c_ids1,
                                         1,
                                         topks1,
                                         1,
                                         budgets1,
                                         1);
    ASSERT_NE(hints1, nullptr);

    const uint32_t q_idx2[] = {0, 1};
    const uint32_t c_cnt2[] = {1, 1};
    const int32_t c_ids2[] = {1, 2};
    const int32_t topks2[] = {1, 4};
    const int32_t budgets2[] = {4, 4};
    auto hints2 = CopyClusterSearchHints(rows,
                                         vec_fid.get(),
                                         nq,
                                         q_idx2,
                                         c_cnt2,
                                         2,
                                         c_ids2,
                                         2,
                                         topks2,
                                         2,
                                         budgets2,
                                         2);
    ASSERT_NE(hints2, nullptr);

    auto res1 = seg1->Search(plan.get(),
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
                             hints1);
    auto res2 = seg2->Search(plan.get(),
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
                             hints2);
    ASSERT_NE(res1, nullptr);
    ASSERT_NE(res2, nullptr);
    EXPECT_EQ(res1->unity_topK_, 2);
    EXPECT_EQ(res1->seg_offsets_.size(), static_cast<size_t>(nq * 2));
    EXPECT_EQ(res1->seg_offsets_[2], INVALID_SEG_OFFSET);
    EXPECT_EQ(res1->seg_offsets_[3], INVALID_SEG_OFFSET);

    EXPECT_EQ(res2->unity_topK_, 4);
    EXPECT_EQ(res2->seg_offsets_.size(), static_cast<size_t>(nq * 4));
    const bool per_query_truncated =
        (res2->seg_offsets_[1] == INVALID_SEG_OFFSET);
    EXPECT_NE(res2->seg_offsets_[0], INVALID_SEG_OFFSET);
    if (per_query_truncated) {
        EXPECT_EQ(res2->seg_offsets_[1], INVALID_SEG_OFFSET);
        EXPECT_EQ(res2->seg_offsets_[2], INVALID_SEG_OFFSET);
        EXPECT_EQ(res2->seg_offsets_[3], INVALID_SEG_OFFSET);
    } else {
        EXPECT_NE(res2->seg_offsets_[2], INVALID_SEG_OFFSET);
        EXPECT_NE(res2->seg_offsets_[3], INVALID_SEG_OFFSET);
    }
    EXPECT_NE(res2->seg_offsets_[4], INVALID_SEG_OFFSET);
    // Shared plan global topk_ must remain untouched!
    EXPECT_EQ(plan->plan_node_->search_info_.topk_, global_topK);

    res1->segment_ = seg1.get();
    res2->segment_ = seg2.get();
    std::vector<SearchResult*> results = {res1.get(), res2.get()};
    int64_t slice_nqs[] = {nq};
    int64_t slice_topKs[] = {global_topK};
    milvus::segcore::ReduceHelper reducer(results,
                                          plan.get(),
                                          ph_group.get(),
                                          slice_nqs,
                                          slice_topKs,
                                          1,
                                          nullptr);
    reducer.PreReduce();
    EXPECT_EQ(res1->topk_per_nq_prefix_sum_, (std::vector<size_t>{0, 2, 2}));
    EXPECT_EQ(res1->primary_keys_.size(), 2U);
    if (per_query_truncated) {
        EXPECT_EQ(res2->topk_per_nq_prefix_sum_,
                  (std::vector<size_t>{0, 1, 5}));
        EXPECT_EQ(res2->primary_keys_.size(), 5U);
    } else {
        EXPECT_EQ(res2->topk_per_nq_prefix_sum_,
                  (std::vector<size_t>{0, 4, 8}));
        EXPECT_EQ(res2->primary_keys_.size(), 8U);
    }
}
}  // namespace milvus::query
