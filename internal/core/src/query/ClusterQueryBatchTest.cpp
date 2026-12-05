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
#include "query/ClusterQueryBatch.h"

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

TEST(ClusterQueryBatch, CopiesCGoBuffersAndRejectsMalformedMetadata) {
    uint8_t presence[] = {0, 1, 1};
    int64_t boundaries[] = {0, 0, 0, 2};
    int64_t ids[] = {19, 123456789};
    auto hints =
        CopyClusterSearchHints(80, 101, presence, 3, boundaries, ids, 2);
    ASSERT_NE(hints, nullptr);
    ASSERT_FALSE(hints->queries[0]);
    ASSERT_TRUE(hints->queries[1]);
    ASSERT_TRUE(hints->queries[1]->clusters.empty());
    ids[0] = 0;
    EXPECT_EQ(hints->queries[2]->clusters[0], 19);
    EXPECT_FALSE(hints->Valid(79, 101, 3));
    EXPECT_FALSE(hints->Valid(80, 102, 3));
    EXPECT_EQ(CopyClusterSearchHints(80, 101, presence, 3, boundaries, ids, 2),
              nullptr);
    ids[0] = 19;
    presence[2] = 0;
    EXPECT_EQ(CopyClusterSearchHints(80, 101, presence, 3, boundaries, ids, 2),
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
    const uint8_t presence = 1;
    const int64_t offsets[] = {0, 0};
    const auto too_many = std::numeric_limits<int64_t>::max();
    EXPECT_EQ(CopyClusterSearchHints(
                  80, 101, &presence, too_many, offsets, nullptr, 0),
              nullptr);
    EXPECT_EQ(CopyClusterSearchHints(
                  80, 101, &presence, 1, offsets, offsets, too_many),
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

TEST(ClusterQueryBatch, GatherPreservesTypedBytesAndScatterOriginalPositions) {
    // Both FP16 and BF16 use exactly these two-byte element boundaries; no
    // conversion to float occurs during query compaction.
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
    SearchResult result;
    result.total_nq_ = 2;
    result.unity_topK_ = 2;
    result.seg_offsets_ = {7, 9, 11, INVALID_SEG_OFFSET};
    result.distances_ = {1, 2, 3, 0};
    batch.Scatter(result);
    EXPECT_EQ(result.total_nq_, 3);
    EXPECT_EQ(result.seg_offsets_,
              (std::vector<int64_t>{7,
                                    9,
                                    INVALID_SEG_OFFSET,
                                    INVALID_SEG_OFFSET,
                                    11,
                                    INVALID_SEG_OFFSET}));
    EXPECT_EQ(result.distances_, (std::vector<float>{1, 2, 0, 0, 3, 0}));
}
}  // namespace milvus::query

#include "common/Schema.h"
#include "query/Plan.h"
#include "query/PlanImpl.h"
#include "segcore/SegmentSealed.h"
#include "test_utils/DataGen.h"
#include "test_utils/storage_test_utils.h"

namespace milvus::query {
template <typename T>
void
CheckClusterBatchExecution(DataType dtype,
                           proto::common::PlaceholderType placeholder_type,
                           const std::string& metric = "L2") {
    constexpr int64_t rows = 32, dim = 4, nq = 3, topk = 5;
    auto schema = std::make_shared<Schema>();
    auto vec = schema->AddDebugField("vec", dtype, dim, metric);
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto data = segcore::DataGen(schema, rows);
    auto segment = segcore::CreateSealedSegment(schema, empty_index_meta, 9182);
    LoadGeneratedDataIntoSegment(data, segment.get(), false, {});
    auto pks = data.get_col<int64_t>(pk);
    auto deleted = segcore::GenPKs(pks.begin() + 11, pks.begin() + 12);
    auto timestamps = segcore::GenTss(1, 1000);
    ASSERT_TRUE(segment->Delete(1, deleted.get(), timestamps.data()).ok());
    segcore::ScopedSchemaHandle handle(*schema);
    auto serialized =
        handle.ParseSearch("pk >= 10", "vec", topk, metric, "{}", 3);
    auto plan =
        CreateSearchPlanByExpr(schema, serialized.data(), serialized.size());
    proto::common::PlaceholderGroup raw;
    auto* ph = raw.add_placeholders();
    ph->set_tag("$0");
    ph->set_type(placeholder_type);
    for (int q = 0; q < nq; ++q) {
        std::vector<T> vector(dim, T(q));
        ph->add_values(vector.data(), vector.size() * sizeof(T));
    }
    auto queries = ParsePlaceholderGroup(plan.get(), raw.SerializeAsString());
    auto search = [&](ClusterSearchHintsPtr hints) {
        return segment->Search(plan.get(),
                               queries.get(),
                               1000000,
                               folly::CancellationToken(),
                               0,
                               0,
                               0,
                               false,
                               false,
                               nullptr,
                               hints);
    };
    auto ordinary = search(nullptr);
    auto hints = std::make_shared<ClusterSearchHints>();
    hints->field_id = vec.get();
    hints->expected_rows = rows;
    hints->queries = {
        knowhere::SearchHint{{111}}, knowhere::SearchHint{}, std::nullopt};
    auto result = search(hints);
    ASSERT_EQ(result->total_nq_, nq);
    ASSERT_EQ(result->seg_offsets_.size(), nq * topk);
    for (int64_t q = 0; q < nq; ++q) {
        for (int64_t k = 0; k < topk; ++k) {
            auto i = q * topk + k;
            EXPECT_EQ(result->seg_offsets_[i], ordinary->seg_offsets_[i]);
            EXPECT_FLOAT_EQ(result->distances_[i], ordinary->distances_[i]);
            if (result->seg_offsets_[i] != INVALID_SEG_OFFSET) {
                EXPECT_GE(pks[result->seg_offsets_[i]], 10);
                EXPECT_NE(result->seg_offsets_[i], 11);
            }
        }
    }
    // Per-segment request hints never mutate the shared immutable plan.
    EXPECT_EQ(search(nullptr)->seg_offsets_, ordinary->seg_offsets_);
    hints->field_id++;
    EXPECT_EQ(search(hints)->seg_offsets_, ordinary->seg_offsets_);
    hints->field_id--;
    hints->queries.assign(nq, knowhere::SearchHint{});
    result = search(hints);
    EXPECT_EQ(result->total_nq_, nq);
    EXPECT_EQ(result->seg_offsets_, ordinary->seg_offsets_);
    EXPECT_EQ(result->distances_, ordinary->distances_);
}
TEST(ClusterQueryBatch,
     UnsupportedSealedColumnPreservesSharedFilterAndDeletes) {
    CheckClusterBatchExecution<float>(DataType::VECTOR_FLOAT,
                                      proto::common::FloatVector);
    CheckClusterBatchExecution<knowhere::fp16>(DataType::VECTOR_FLOAT16,
                                               proto::common::Float16Vector);
    CheckClusterBatchExecution<knowhere::bf16>(DataType::VECTOR_BFLOAT16,
                                               proto::common::BFloat16Vector);
}
TEST(ClusterQueryBatch, SealedExecutionDelegatesMetricSupport) {
    CheckClusterBatchExecution<float>(
        DataType::VECTOR_FLOAT, proto::common::FloatVector, "IP");
}
}  // namespace milvus::query
