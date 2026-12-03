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

// Copyright (C) 2019-2026 Zilliz. All rights reserved.

#include <gtest/gtest.h>

#include "common/PrometheusClient.h"
#include "index/contracts/query/IVectorReader.h"
#include "index/vector/ClusterData.h"
#include "indexbuilder/ClusterStatsInput.h"
#include "indexbuilder/test_utils/SourceBuildTestUtils.h"
#include "query/SearchOnSealed.h"

namespace milvus::indexbuilder::test {
namespace {
double
LeafCounter(const std::string& family_name, const std::string& outcome) {
    for (const auto& family :
         milvus::monitor::getPrometheusClient().GetRegistry().Collect()) {
        if (family.name == family_name) {
            for (const auto& metric : family.metric) {
                for (const auto& label : metric.label) {
                    if (label.name == "outcome" && label.value == outcome) {
                        return metric.counter.value;
                    }
                }
            }
        }
    }
    return 0;
}

std::vector<uint8_t>
EncodeStats(const std::vector<int64_t>& ids,
            const std::vector<float>& distances) {
    std::vector<uint8_t> bytes(20 + ids.size() * 12);
    std::memcpy(bytes.data(), "MCLV", 4);
    const auto write = [&](size_t offset, uint64_t value, size_t width) {
        for (size_t i = 0; i < width; ++i) {
            bytes[offset + i] = static_cast<uint8_t>(value >> (i * 8));
        }
    };
    write(4, 1, 4);
    write(8, ids.size(), 8);
    for (size_t i = 0; i < ids.size(); ++i) {
        write(20 + 12 * i, ids[i], 8);
        write(28 + 12 * i, std::bit_cast<uint32_t>(distances[i]), 4);
    }
    write(16, storage::Crc32cValue(bytes.data() + 20, bytes.size() - 20), 4);
    return bytes;
}

TEST(ClusterStatsCodecTest, PreservesStableIdsDistancesAndChunkOrder) {
    auto a = EncodeStats({901, 33}, {0.25F, 4.0F});
    auto b = EncodeStats({901}, {0.0F});
    knowhere::ClusterData result;
    AppendClusterStats(a, 3, result);
    AppendClusterStats(b, 1, result);
    EXPECT_EQ(result.cluster_ids, (std::vector<int64_t>{901, 33, 901}));
    EXPECT_EQ(result.cluster_distances, (std::vector<float>{0.25F, 4.0F, 0}));
}

TEST(ClusterStatsCodecTest, RejectsCorruptAndInvalidRows) {
    const auto check_bad = [](const std::vector<uint8_t>& bytes, size_t rows) {
        knowhere::ClusterData result;
        EXPECT_ANY_THROW(AppendClusterStats(bytes, rows, result));
    };
    auto bytes = EncodeStats({10}, {0.25F});
    check_bad(bytes, 0);
    bytes.back() ^= 1;
    check_bad(bytes, 1);
    bytes = EncodeStats({10}, {0.25F});
    std::memcpy(bytes.data(), "MCLS", 4);
    check_bad(bytes, 1);  // Scalar IDs cannot enter a vector index.
    bytes = EncodeStats({10}, {0.25F});
    bytes[4] = 2;
    check_bad(bytes, 1);
    bytes = EncodeStats({10}, {0.25F});
    bytes.pop_back();
    check_bad(bytes, 1);
    check_bad(EncodeStats({0}, {0}), 1);
    check_bad(EncodeStats({-1}, {0}), 1);
    check_bad(EncodeStats({1}, {-0.1F}), 1);
    check_bad(EncodeStats({1}, {std::numeric_limits<float>::infinity()}), 1);
    check_bad(EncodeStats({1}, {std::numeric_limits<float>::quiet_NaN()}), 1);
}

TEST(ClusterStatsCodecTest, RejectsWrongVectorRowDomain) {
    auto data = std::make_shared<knowhere::ClusterData>();
    data->cluster_ids = {101, 7};
    data->cluster_distances = {1, 0};
    EXPECT_NO_THROW(index::ValidateClusterData<float>(data, 2, false, false));
    EXPECT_NO_THROW(index::ValidateClusterData<float16>(data, 2, false, false));
    EXPECT_NO_THROW(
        index::ValidateClusterData<bfloat16>(data, 2, false, false));
    EXPECT_ANY_THROW(index::ValidateClusterData<int8>(data, 2, false, false));
    EXPECT_ANY_THROW(index::ValidateClusterData<float>(data, 1, false, false));
    EXPECT_ANY_THROW(index::ValidateClusterData<float>(data, 2, true, false));
    EXPECT_ANY_THROW(index::ValidateClusterData<float>(data, 2, false, true));
}

class ClusterStatsBuildTest : public SourceBuildTest {};

class GlobalClusterPipelineTest : public SourceBuildTest {
 protected:
    template <typename T, DataType type>
    void
    Check(const std::string& metric,
          int32_t version =
              knowhere::Version::GetMaximumVersion().VersionNumber(),
          bool expect_directory = true) {
        constexpr int64_t rows = 128, dim = 16, count = 4;
        auto prepared = Prepare(type,
                                DataType::NONE,
                                false,
                                knowhere::IndexEnum::INDEX_HNSW,
                                rows,
                                dim,
                                {{knowhere::meta::METRIC_TYPE, metric},
                                 {"search_quant_type", "NONE"},
                                 {"refine_quant_type", "NONE"},
                                 {"max_degree", 16}},
                                3,
                                version);
        std::vector<T> values(rows * dim);
        for (int64_t r = 0; r < rows; ++r) {
            for (int64_t d = 0; d < dim; ++d) {
                values[r * dim + d] = T(std::sin(float(r * 37 + d * 13)) +
                                        float((r % 4) * (d % 3)));
            }
        }
        auto field = storage::CreateFieldData(type, DataType::NONE, false, dim);
        field->FillFieldData(values.data(), rows);
        WriteInsert(prepared, field);
        auto& manager = *prepared.file_manager_context.chunkManagerPtr;
        std::vector<int64_t> stable_ids(rows);
        std::vector<float> distances(rows);
        for (int64_t r = 0; r < rows; ++r) {
            stable_ids[r] = 10001 + 100 * (r % count);
            distances[r] = static_cast<float>(r % 7);
        }
        const auto stats_path = directory_->Path() + "/cluster/17";
        auto stats_bytes = EncodeStats(stable_ids, distances);
        manager.Write(stats_path, stats_bytes.data(), stats_bytes.size());
        prepared.request.cluster_stats_files = {stats_path};
        prepared.request.cluster_stats_rows = {rows};
        const auto stats = Publish(prepared);
        auto owner = Open(prepared, stats);
        auto* reader = dynamic_cast<const index::IVectorReader*>(owner.get());
        ASSERT_NE(reader, nullptr);
        constexpr int64_t query_row = 7;
        std::vector<T> queries(3 * dim);
        for (int q = 0; q < 3; ++q) {
            std::copy_n(
                values.data() + query_row * dim, dim, queries.data() + q * dim);
        }
        FieldMeta field_meta(FieldName("values"),
                             FieldId(100),
                             type,
                             dim,
                             metric,
                             false,
                             std::nullopt);
        SearchInfo search;
        search.topk_ = 1;
        search.field_id_ = FieldId(100);
        search.metric_type_ = metric;
        search.search_params_ = {{"metric_type", metric}, {"ef", 128}};
        SearchResult ordinary;
        query::SearchOnSealedIndex(field_meta,
                                   *reader,
                                   search,
                                   queries.data(),
                                   nullptr,
                                   3,
                                   {},
                                   ordinary);
        auto hints = std::make_shared<ClusterSearchHints>();
        hints->field_id = 100;
        hints->expected_rows = rows;
        hints->queries = {knowhere::SearchHint{{10001, 10101, 10201, 10301}},
                          std::nullopt,
                          knowhere::SearchHint{}};
        search.cluster_search_hints = hints;
        const auto batches = "internal_cluster_leaf_batches_total";
        const auto decisions = "internal_cluster_leaf_queries_total";
        const auto mixed = LeafCounter(batches, "mixed");
        const auto ordinary_rows = LeafCounter(decisions, "fallback");
        const auto partial_rows = LeafCounter(decisions, "mixed_fallback");
        SearchResult result;
        query::SearchOnSealedIndex(field_meta,
                                   *reader,
                                   search,
                                   queries.data(),
                                   nullptr,
                                   3,
                                   {},
                                   result);
        ASSERT_EQ(ordinary.seg_offsets_.size(), 3);
        ASSERT_EQ(ordinary.distances_.size(), 3);
        ASSERT_EQ(result.seg_offsets_.size(), 3);
        ASSERT_EQ(result.distances_.size(), 3);
        EXPECT_EQ(result.seg_offsets_[0], ordinary.seg_offsets_[0]);
        EXPECT_FLOAT_EQ(result.distances_[0], ordinary.distances_[0]);
        EXPECT_EQ(result.seg_offsets_[1], ordinary.seg_offsets_[1]);
        if (metric != "IP") {
            EXPECT_EQ(result.seg_offsets_[0], query_row);
        }
#ifdef MILVUS_TEST_CLUSTER_BACKEND
        if (!expect_directory) {
            EXPECT_EQ(result.seg_offsets_, ordinary.seg_offsets_);
            EXPECT_EQ(LeafCounter(decisions, "fallback"), ordinary_rows + 3);
            return;
        }
        EXPECT_EQ(LeafCounter(batches, "mixed"), mixed + 1);
        EXPECT_EQ(LeafCounter(decisions, "mixed_fallback"), partial_rows + 1);
        EXPECT_EQ(result.seg_offsets_[2], -1);
        hints->queries = {knowhere::SearchHint{
                              { 10001 }},
                          knowhere::SearchHint{
                              { 999999 }},
                          std::nullopt};
        SearchResult restricted;
        query::SearchOnSealedIndex(field_meta,
                                   *reader,
                                   search,
                                   queries.data(),
                                   nullptr,
                                   3,
                                   {},
                                   restricted);
        ASSERT_EQ(restricted.seg_offsets_.size(), 3);
        ASSERT_GE(restricted.seg_offsets_[0], 0);
        ASSERT_LT(restricted.seg_offsets_[0], rows);
        EXPECT_EQ(stable_ids[restricted.seg_offsets_[0]], 10001);
        EXPECT_EQ(restricted.seg_offsets_[1], -1);
        EXPECT_EQ(restricted.seg_offsets_[2], ordinary.seg_offsets_[2]);
        hints->queries = {knowhere::SearchHint{
                              { 10001,
                                10101,
                                10201,
                                10301 }},
                          std::nullopt,
                          knowhere::SearchHint {}};
        BitsetType filtered(rows);
        filtered[query_row] = true;
        SearchResult filtered_result;
        query::SearchOnSealedIndex(field_meta,
                                   *reader,
                                   search,
                                   queries.data(),
                                   nullptr,
                                   3,
                                   BitsetView(filtered),
                                   filtered_result);
        ASSERT_EQ(filtered_result.seg_offsets_.size(), 3);
        EXPECT_NE(filtered_result.seg_offsets_[0], query_row);
        EXPECT_NE(filtered_result.seg_offsets_[1], query_row);
        EXPECT_EQ(filtered_result.seg_offsets_[2], -1);
        const auto pruned = LeafCounter(batches, "pruned");
        hints->queries.assign(3, knowhere::SearchHint{});
        SearchResult no_candidates;
        query::SearchOnSealedIndex(field_meta,
                                   *reader,
                                   search,
                                   queries.data(),
                                   nullptr,
                                   3,
                                   {},
                                   no_candidates);
        EXPECT_EQ(no_candidates.seg_offsets_,
                  (std::vector<int64_t>{-1, -1, -1}));
        EXPECT_EQ(LeafCounter(batches, "pruned"), pruned + 1);
#else
        EXPECT_EQ(result.seg_offsets_[2], ordinary.seg_offsets_[2]);
#endif
    }
};

TEST_F(GlobalClusterPipelineTest, FP32L2) {
    Check<float, DataType::VECTOR_FLOAT>("L2");
}
TEST_F(GlobalClusterPipelineTest, LegacyHnswBuildAndSearchRemainOrdinary) {
    Check<float, DataType::VECTOR_FLOAT>("L2", 8, false);
}
TEST_F(GlobalClusterPipelineTest, InnerProductUsesClusterHints) {
    Check<float, DataType::VECTOR_FLOAT>("IP");
}
TEST_F(GlobalClusterPipelineTest, FP32Cosine) {
    Check<float, DataType::VECTOR_FLOAT>("COSINE");
}
TEST_F(GlobalClusterPipelineTest, FP16L2) {
    Check<float16, DataType::VECTOR_FLOAT16>("L2");
}
TEST_F(GlobalClusterPipelineTest, FP16Cosine) {
    Check<float16, DataType::VECTOR_FLOAT16>("COSINE");
}
TEST_F(GlobalClusterPipelineTest, BF16L2) {
    Check<bfloat16, DataType::VECTOR_BFLOAT16>("L2");
}
TEST_F(GlobalClusterPipelineTest, BF16Cosine) {
    Check<bfloat16, DataType::VECTOR_BFLOAT16>("COSINE");
}

TEST_F(ClusterStatsBuildTest,
       ReadOrderedLogsAndRejectIncompleteOrCorruptInput) {
    auto prepared =
        Prepare(DataType::VECTOR_FLOAT,
                DataType::NONE,
                false,
                knowhere::IndexEnum::INDEX_FAISS_IDMAP,
                3,
                2,
                {{knowhere::meta::METRIC_TYPE, "L2"}},
                3,
                knowhere::Version::GetMaximumVersion().VersionNumber());
    auto& manager = *prepared.file_manager_context.chunkManagerPtr;
    const auto a = directory_->Path() + "/stats/20";
    const auto b = directory_->Path() + "/stats/1";
    auto bytes_a = EncodeStats({901, 33}, {0.25F, 4.0F});
    auto bytes_b = EncodeStats({901}, {0.0F});
    manager.Write(a, bytes_a.data(), bytes_a.size());
    manager.Write(b, bytes_b.data(), bytes_b.size());
    auto loaded = ReadClusterStats(manager, {a, b}, {2, 1}, 3);
    EXPECT_EQ(loaded->cluster_ids, (std::vector<int64_t>{901, 33, 901}));
    EXPECT_ANY_THROW(ReadClusterStats(manager, {a}, {2}, 3));
    EXPECT_ANY_THROW(ReadClusterStats(manager, {b, b, b}, {1, 1, 1}, 3));
    EXPECT_ANY_THROW(ReadClusterStats(manager, {a, b}, {1, 2}, 3));
    prepared.request.cluster_stats_files = {a, b};
    prepared.request.cluster_stats_rows = {2, 1};
    auto vectors = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, false, 2);
    const float values[] = {1, 0, 0, 1, 2, 0};
    vectors->FillFieldData(values, 3);
    WriteInsert(prepared, vectors);
    EXPECT_FALSE(Publish(prepared).Files().empty());
    bytes_b.back() ^= 1;
    manager.Write(b, bytes_b.data(), bytes_b.size());
    EXPECT_ANY_THROW(Publish(prepared));
}
}  // namespace
}  // namespace milvus::indexbuilder::test
