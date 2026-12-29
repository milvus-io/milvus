// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <folly/futures/Future.h>
#include <arrow/api.h>
#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>

#include <folly/CancellationToken.h>
#include <folly/ScopeGuard.h>
#include <folly/system/ThreadName.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include "cachinglayer/Manager.h"
#include "common/Consts.h"
#include "common/IndexMeta.h"
#include "common/PrometheusClient.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/Json.h"
#include "exec/QueryContext.h"
#include "futures/Executor.h"
#include "gtest/gtest.h"
#include "knowhere/comp/index_param.h"
#include "monitor/Monitor.h"
#include "pb/plan.pb.h"
#include "pb/cgo_msg.pb.h"
#include "query/PlanImpl.h"
#include "query/PlanNode.h"
#include "query/PlanProto.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/Utils.h"
#include "segcore/reduce/Reduce.h"
#include "segcore/search_result_export_c.h"
#include "storage/LoadPriority.h"
#include "storage/ThreadPools.h"
#include "test_utils/DataGen.h"
#include "test_utils/output_field_test_utils.h"
#include "test_utils/skip_metrics_test_utils.h"
#include "test_utils/storage_test_utils.h"

using milvus::DataType;
using milvus::FieldId;
using milvus::GroupByValueType;
using milvus::PkType;
using milvus::Schema;
using milvus::SearchResult;
using milvus::query::Plan;
using milvus::query::VectorPlanNode;
using milvus::segcore::ReduceHelper;
using milvus::segcore::SortEqualScoresByPks;
using milvus::test::AssertCompletesInChild;

static std::string
BuildSimpleVectorSearchPlan(milvus::FieldId vec_fid, int topk);

static arrow::Result<std::shared_ptr<arrow::RecordBatch>>
ImportExportedRecordBatch(ArrowArray* array, ArrowSchema* schema) {
    ARROW_ASSIGN_OR_RAISE(auto imported_schema, arrow::ImportSchema(schema));
    return arrow::ImportRecordBatch(array, imported_schema);
}

static milvus::proto::cgo::FunctionChainInput
ScalarInputProjection(FieldId field_id,
                      DataType data_type,
                      std::string_view name) {
    milvus::proto::cgo::FunctionChainInput input;
    input.set_source_field_id(field_id.get());
    input.set_target_data_type(
        static_cast<milvus::proto::schema::DataType>(data_type));
    input.set_logical_name(std::string(name));
    return input;
}

static milvus::proto::cgo::FunctionChainInput
JSONInputProjection(FieldId field_id,
                    DataType data_type,
                    std::string_view name,
                    const std::vector<std::string>& path) {
    auto input = ScalarInputProjection(field_id, data_type, name);
    input.set_is_json_path(true);
    for (const auto& token : path) {
        input.add_nested_path(token);
    }
    return input;
}

static std::string
SerializeInputPlan(
    std::initializer_list<milvus::proto::cgo::FunctionChainInput> inputs) {
    milvus::proto::cgo::FunctionChainInputPlan plan;
    for (const auto& input : inputs) {
        *plan.add_inputs() = input;
    }
    return plan.SerializeAsString();
}

static void
ReleaseChunkSizes(int64_t* chunk_sizes) {
    free(chunk_sizes);
}

using ChunkSizesPtr = std::unique_ptr<int64_t, decltype(&ReleaseChunkSizes)>;

static ChunkSizesPtr
AdoptChunkSizes(int64_t* chunk_sizes) {
    return ChunkSizesPtr(chunk_sizes, ReleaseChunkSizes);
}

static uint64_t
CGOCallMetricCount(std::string_view metrics, std::string_view function) {
    auto marker = std::string("milvus_cgocall_duration_seconds_count{func=\"") +
                  std::string(function) + "\"} ";
    auto value_begin = metrics.find(marker);
    if (value_begin == std::string_view::npos) {
        return 0;
    }
    value_begin += marker.size();
    auto value_end = metrics.find('\n', value_begin);
    return std::stoull(
        std::string(metrics.substr(value_begin, value_end - value_begin)));
}

static void
AttachSealedRequestLease(SearchResult& result,
                         milvus::segcore::SegmentInterface* segment,
                         bool pin_snapshot = true) {
    auto* sealed =
        dynamic_cast<milvus::segcore::ChunkedSegmentSealedImpl*>(segment);
    ASSERT_NE(sealed, nullptr);
    result.segment_ = segment;
    result.read_lease_ = sealed->AcquireReadLease(folly::CancellationToken());
    if (pin_snapshot) {
        // Pin the request snapshot so the export fill paths exercise the
        // snapshot-backed branch instead of the per-call fallback.
        result.read_snapshot_ = sealed->CaptureReadSnapshot();
    }
}

class BlockingSearchOutputColumn : public milvus::TestMetricsColumn {
 public:
    BlockingSearchOutputColumn(
        std::shared_ptr<milvus::ChunkStorage> column,
        std::function<void(milvus::OpContext*)> before_read,
        std::function<void(milvus::OpContext*)> after_read = {})
        : TestMetricsColumn(std::move(column), {}),
          before_read_(std::move(before_read)),
          after_read_(std::move(after_read)) {
    }

    TakeResultPtr
    Take(milvus::OpContext* op_ctx, TakeOptions options) const override {
        before_read_(op_ctx);
        auto result = TestMetricsColumn::Take(op_ctx, std::move(options));
        if (after_read_) {
            after_read_(op_ctx);
        }
        return result;
    }

 private:
    std::function<void(milvus::OpContext*)> before_read_;
    std::function<void(milvus::OpContext*)> after_read_;
};

class InstrumentedGrowingSearchSegment
    : public milvus::segcore::SegmentGrowingImpl {
 public:
    explicit InstrumentedGrowingSearchSegment(milvus::SchemaPtr schema)
        : SegmentGrowingImpl(std::move(schema),
                             nullptr,
                             milvus::segcore::SegcoreConfig::default_config(),
                             101) {
    }

    using SegmentGrowingImpl::bulk_subscript;

    std::unique_ptr<milvus::DataArray>
    bulk_subscript(milvus::OpContext* ctx,
                   FieldId field_id,
                   const int64_t* offsets,
                   int64_t count) const override {
        if (before_read) {
            before_read(field_id, ctx);
        }
        return SegmentGrowingImpl::bulk_subscript(
            ctx, field_id, offsets, count);
    }

    std::function<void(FieldId, milvus::OpContext*)> before_read;
};

TEST(SearchResultExport, TraceBelongsToTheExecutingQuery) {
    milvus::SearchInfo shared{};
    milvus::exec::QueryContext first("a", nullptr, 0, 0);
    milvus::exec::QueryContext second("b", nullptr, 0, 0);
    milvus::tracer::TraceContext trace_a{nullptr, nullptr, 1};
    milvus::tracer::TraceContext trace_b{nullptr, nullptr, 2};
    first.set_search_info(shared, &trace_a);
    second.set_search_info(shared, &trace_b);
    EXPECT_EQ(first.get_search_info().trace_ctx_.traceFlags, 1);
    EXPECT_EQ(second.get_search_info().trace_ctx_.traceFlags, 2);
    EXPECT_EQ(shared.trace_ctx_.traceFlags, 0);
}

TEST(SearchResultExport, SplitRejectsAlreadyReducedOffsets) {
    milvus::SearchResult result;
    result.total_nq_ = 1;
    result.unity_topK_ = 0;
    result.result_offsets_ = {0};
    int64_t nq = 1;
    CSearchResult output{};
    auto status = SplitSearchResultByNQ(&result, &nq, 1, &output);
    ASSERT_NE(status.error_code, 0);
    EXPECT_EQ(output, nullptr);
    free(const_cast<char*>(status.error_msg));
    EXPECT_EQ(GetSearchResultFeatureBits(nullptr), 0);
}

TEST(SearchResultExport, SplitNQPreservesElementRowsAndGroupBoundaries) {
    milvus::SearchResult raw;
    raw.total_nq_ = 3;
    raw.unity_topK_ = 2;
    raw.element_level_ = true;
    raw.seg_offsets_ = {10, 20, 20};
    raw.distances_ = {0.5f, 0.4f, 0.3f};
    raw.element_indices_ = {2, 4, 7};
    raw.group_size_ = 2;
    raw.composite_group_by_values_.emplace(3);
    raw.topk_per_nq_prefix_sum_ = {0, 1, 1, 3};

    const int64_t nqs[] = {1, 2};
    CSearchResult outputs[2]{};
    auto status = SplitSearchResultByNQ(&raw, nqs, 2, outputs);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    std::unique_ptr<milvus::SearchResult> first(
        static_cast<milvus::SearchResult*>(outputs[0]));
    std::unique_ptr<milvus::SearchResult> second(
        static_cast<milvus::SearchResult*>(outputs[1]));
    EXPECT_EQ(first->element_indices_, (std::vector<int32_t>{2}));
    EXPECT_EQ(second->element_indices_, (std::vector<int32_t>{4, 7}));
    EXPECT_EQ(second->seg_offsets_, (std::vector<int64_t>{20, 20}));
    EXPECT_EQ(second->topk_per_nq_prefix_sum_, (std::vector<size_t>{0, 0, 2}));
    ASSERT_TRUE(second->composite_group_by_values_.has_value());
    EXPECT_EQ(second->composite_group_by_values_->size(), 2);
    EXPECT_TRUE(second->element_level_);
}

// ---------------------------------------------------------------------------
// SortEqualScoresByPks
// ---------------------------------------------------------------------------

TEST(SearchResultExport, SortEqualScoresByPks_Basic) {
    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 4;

    // Scores: all equal → should sort by PK ASC
    sr.distances_ = {1.0f, 1.0f, 1.0f, 1.0f};
    sr.seg_offsets_ = {30, 10, 40, 20};
    sr.primary_keys_ = {PkType(int64_t(300)),
                        PkType(int64_t(100)),
                        PkType(int64_t(400)),
                        PkType(int64_t(200))};

    // Build prefix sum (required by SortEqualScoresByPks)
    sr.topk_per_nq_prefix_sum_ = {0, 4};

    SortEqualScoresByPks(&sr);

    // After sort: PKs should be in ASC order
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[0]), 100);
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[1]), 200);
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[2]), 300);
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[3]), 400);

    // seg_offsets should follow the same permutation
    EXPECT_EQ(sr.seg_offsets_[0], 10);
    EXPECT_EQ(sr.seg_offsets_[1], 20);
    EXPECT_EQ(sr.seg_offsets_[2], 30);
    EXPECT_EQ(sr.seg_offsets_[3], 40);
}

TEST(SearchResultExport, SortEqualScoresByPks_StringPk) {
    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 4;

    sr.distances_ = {1.0f, 1.0f, 1.0f, 1.0f};
    sr.seg_offsets_ = {30, 10, 40, 20};
    sr.primary_keys_ = {PkType(std::string("pk-300")),
                        PkType(std::string("pk-100")),
                        PkType(std::string("pk-400")),
                        PkType(std::string("pk-200"))};
    sr.topk_per_nq_prefix_sum_ = {0, 4};

    SortEqualScoresByPks(&sr);

    EXPECT_EQ(std::get<std::string>(sr.primary_keys_[0]), "pk-100");
    EXPECT_EQ(std::get<std::string>(sr.primary_keys_[1]), "pk-200");
    EXPECT_EQ(std::get<std::string>(sr.primary_keys_[2]), "pk-300");
    EXPECT_EQ(std::get<std::string>(sr.primary_keys_[3]), "pk-400");

    EXPECT_EQ(sr.seg_offsets_[0], 10);
    EXPECT_EQ(sr.seg_offsets_[1], 20);
    EXPECT_EQ(sr.seg_offsets_[2], 30);
    EXPECT_EQ(sr.seg_offsets_[3], 40);
}

TEST(SearchResultExport, SortEqualScoresByPks_MixedScores) {
    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 6;

    // Two equal-score groups: [5.0, 5.0, 5.0] and [3.0, 3.0, 3.0]
    sr.distances_ = {5.0f, 5.0f, 5.0f, 3.0f, 3.0f, 3.0f};
    sr.seg_offsets_ = {30, 10, 20, 60, 40, 50};
    sr.primary_keys_ = {PkType(int64_t(300)),
                        PkType(int64_t(100)),
                        PkType(int64_t(200)),
                        PkType(int64_t(600)),
                        PkType(int64_t(400)),
                        PkType(int64_t(500))};
    sr.topk_per_nq_prefix_sum_ = {0, 6};

    SortEqualScoresByPks(&sr);

    // First group (score=5.0): PKs sorted ASC
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[0]), 100);
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[1]), 200);
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[2]), 300);
    // Second group (score=3.0): PKs sorted ASC
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[3]), 400);
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[4]), 500);
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[5]), 600);

    // Distances unchanged (all equal within groups)
    EXPECT_FLOAT_EQ(sr.distances_[0], 5.0f);
    EXPECT_FLOAT_EQ(sr.distances_[3], 3.0f);
}

TEST(SearchResultExport, SortEqualScoresByPks_CloseScoresKeepRowAssociation) {
    const float low = 0.042794593f;
    const float high =
        std::nextafter(low, std::numeric_limits<float>::infinity());
    ASSERT_GT(high, low);

    for (bool string_pk : {false, true}) {
        SCOPED_TRACE(string_pk);
        SearchResult sr;
        sr.total_nq_ = 1;
        sr.unity_topK_ = 4;
        sr.distances_ = {high, high, low, low};
        sr.seg_offsets_ = {40, 30, 20, 10};
        sr.element_level_ = true;
        sr.element_indices_ = {4, 3, 2, 1};
        sr.topk_per_nq_prefix_sum_ = {0, 4};
        auto make_pk = [string_pk](int64_t id) -> PkType {
            if (string_pk) {
                return std::to_string(id);
            }
            return id;
        };
        sr.primary_keys_ = {
            make_pk(7176), make_pk(7175), make_pk(5990), make_pk(5989)};
        sr.composite_group_by_values_.emplace();
        for (int64_t value : {4, 3, 2, 1}) {
            milvus::CompositeGroupKey key;
            key.Add(GroupByValueType(value));
            sr.composite_group_by_values_->push_back(std::move(key));
        }

        SortEqualScoresByPks(&sr);

        // Exact ties still use PK ASC, but distinct adjacent float32 scores
        // must keep their original PK/offset/element/group-by association.
        const std::vector<PkType> expected_pks = {
            make_pk(7175), make_pk(7176), make_pk(5989), make_pk(5990)};
        EXPECT_EQ(sr.primary_keys_, expected_pks);
        EXPECT_EQ(sr.seg_offsets_, std::vector<int64_t>({30, 40, 10, 20}));
        EXPECT_EQ(sr.element_indices_, std::vector<int32_t>({3, 4, 1, 2}));
        const std::vector<float> expected_scores = {high, high, low, low};
        const std::vector<int64_t> expected_groups = {3, 4, 1, 2};
        for (size_t i = 0; i < expected_scores.size(); ++i) {
            // EXPECT_FLOAT_EQ tolerates several ULPs and would miss this bug.
            EXPECT_EQ(sr.distances_[i], expected_scores[i]);
            EXPECT_EQ(std::get<int64_t>(
                          sr.composite_group_by_values_->at(i)[0].value()),
                      expected_groups[i]);
        }
    }
}

TEST(SearchResultExport, SortEqualScoresByPks_EqualInfiniteScores) {
    SearchResult sr;
    sr.total_nq_ = 2;
    sr.unity_topK_ = 2;
    const float inf = std::numeric_limits<float>::infinity();
    sr.distances_ = {inf, inf, -inf, -inf};
    sr.seg_offsets_ = {20, 10, 40, 30};
    sr.primary_keys_ = {PkType(int64_t(2)),
                        PkType(int64_t(1)),
                        PkType(int64_t(4)),
                        PkType(int64_t(3))};
    sr.topk_per_nq_prefix_sum_ = {0, 2, 4};

    SortEqualScoresByPks(&sr);

    EXPECT_EQ(
        sr.primary_keys_,
        std::vector<PkType>({int64_t(1), int64_t(2), int64_t(3), int64_t(4)}));
    EXPECT_EQ(sr.seg_offsets_, std::vector<int64_t>({10, 20, 30, 40}));
}

TEST(SearchResultExport, SortEqualScoresByPks_WithElementIndices) {
    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 3;
    sr.element_level_ = true;

    sr.distances_ = {1.0f, 1.0f, 1.0f};
    sr.seg_offsets_ = {30, 10, 20};
    sr.primary_keys_ = {
        PkType(int64_t(300)), PkType(int64_t(100)), PkType(int64_t(200))};
    sr.element_indices_ = {33, 11, 22};
    sr.topk_per_nq_prefix_sum_ = {0, 3};

    SortEqualScoresByPks(&sr);

    // element_indices should follow the same permutation as PKs
    EXPECT_EQ(sr.element_indices_[0], 11);  // was at index 1 (PK=100)
    EXPECT_EQ(sr.element_indices_[1], 22);  // was at index 2 (PK=200)
    EXPECT_EQ(sr.element_indices_[2], 33);  // was at index 0 (PK=300)
}

TEST(SearchResultExport, SortEqualScoresByPks_WithGroupBy) {
    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 3;

    sr.distances_ = {1.0f, 1.0f, 1.0f};
    sr.seg_offsets_ = {30, 10, 20};
    sr.primary_keys_ = {
        PkType(int64_t(300)), PkType(int64_t(100)), PkType(int64_t(200))};
    auto make_composite = [](int64_t v) {
        milvus::CompositeGroupKey key;
        key.Add(milvus::GroupByValueType(v));
        return key;
    };
    sr.composite_group_by_values_ = std::vector<milvus::CompositeGroupKey>{
        make_composite(3), make_composite(1), make_composite(2)};
    sr.topk_per_nq_prefix_sum_ = {0, 3};

    SortEqualScoresByPks(&sr);

    // composite_group_by_values should follow the same permutation
    auto& gbv = sr.composite_group_by_values_.value();
    EXPECT_EQ(std::get<int64_t>(gbv[0][0].value()), 1);
    EXPECT_EQ(std::get<int64_t>(gbv[1][0].value()), 2);
    EXPECT_EQ(std::get<int64_t>(gbv[2][0].value()), 3);
}

TEST(SearchResultExport, SortEqualScoresByPks_MultiNQ) {
    SearchResult sr;
    sr.total_nq_ = 2;
    sr.unity_topK_ = 3;

    // NQ0: 3 results with equal scores, unsorted PKs
    // NQ1: 3 results with equal scores, unsorted PKs
    sr.distances_ = {1.0f, 1.0f, 1.0f, 2.0f, 2.0f, 2.0f};
    sr.seg_offsets_ = {30, 10, 20, 60, 40, 50};
    sr.primary_keys_ = {PkType(int64_t(30)),
                        PkType(int64_t(10)),
                        PkType(int64_t(20)),
                        PkType(int64_t(60)),
                        PkType(int64_t(40)),
                        PkType(int64_t(50))};
    sr.topk_per_nq_prefix_sum_ = {0, 3, 6};

    SortEqualScoresByPks(&sr);

    // NQ0: sorted
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[0]), 10);
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[1]), 20);
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[2]), 30);
    // NQ1: sorted
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[3]), 40);
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[4]), 50);
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[5]), 60);
}

TEST(SearchResultExport, SortEqualScoresByPks_EmptyElementIndices) {
    // element_level_ is true but element_indices_ is empty — should not crash
    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 2;
    sr.element_level_ = true;

    sr.distances_ = {1.0f, 1.0f};
    sr.seg_offsets_ = {20, 10};
    sr.primary_keys_ = {PkType(int64_t(200)), PkType(int64_t(100))};
    // element_indices_ intentionally left empty
    sr.topk_per_nq_prefix_sum_ = {0, 2};

    // Should not crash (the fix checks !element_indices_.empty())
    SortEqualScoresByPks(&sr);

    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[0]), 100);
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[1]), 200);
}

TEST(SearchResultExport, SortEqualScoresByPks_SingleElement) {
    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 1;

    sr.distances_ = {1.0f};
    sr.seg_offsets_ = {10};
    sr.primary_keys_ = {PkType(int64_t(100))};
    sr.topk_per_nq_prefix_sum_ = {0, 1};

    // Single element — should be a no-op
    SortEqualScoresByPks(&sr);
    EXPECT_EQ(std::get<int64_t>(sr.primary_keys_[0]), 100);
}

TEST(SearchResultExport,
     ExportSearchResultAsArrowRecordBatchWithInputPlan_RejectsUnpreparedRows) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();

    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 1;
    sr.seg_offsets_ = {10};
    sr.distances_ = {1.0f};
    sr.primary_keys_ = {PkType(int64_t(100))};

    ArrowSchema stream_schema{};
    ArrowArray stream_array{};
    int64_t* stream_chunk_sizes = nullptr;
    int64_t stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&sr),
        reinterpret_cast<CSearchPlan>(&plan),
        nullptr,
        0,
        &stream_schema,
        &stream_array,
        &stream_chunk_sizes,
        &stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto stream_chunk_sizes_guard =
        AdoptChunkSizes(stream_chunk_sizes);
    EXPECT_NE(status.error_code, 0);
    ASSERT_NE(status.error_msg, nullptr);
    EXPECT_NE(std::string(status.error_msg).find("topk_per_nq_prefix_sum_"),
              std::string::npos)
        << status.error_msg;
    free(const_cast<char*>(status.error_msg));
}

TEST(
    SearchResultExport,
    ExportSearchResultAsArrowRecordBatchWithInputPlan_AllowsEmptyResultWithoutPrefix) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();

    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 0;

    ArrowSchema stream_schema{};
    ArrowArray stream_array{};
    int64_t* stream_chunk_sizes = nullptr;
    int64_t stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&sr),
        reinterpret_cast<CSearchPlan>(&plan),
        nullptr,
        0,
        &stream_schema,
        &stream_array,
        &stream_chunk_sizes,
        &stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto stream_chunk_sizes_guard =
        AdoptChunkSizes(stream_chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch_result =
        ImportExportedRecordBatch(&stream_array, &stream_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    EXPECT_EQ((*batch_result)->num_rows(), 0);
    EXPECT_EQ((*batch_result)->num_columns(), 3);
}

TEST(
    SearchResultExport,
    ExportSearchResultAsArrowRecordBatchWithInputPlan_EmptyPlanPreservesChunksAndCancellation) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();

    SearchResult sr;
    sr.total_nq_ = 3;
    sr.unity_topK_ = 2;
    sr.pk_type_ = DataType::INT64;
    sr.seg_offsets_ = {10, 20, 30};
    sr.distances_ = {0.9f, 0.8f, 0.7f};
    sr.primary_keys_ = {
        PkType(int64_t(100)), PkType(int64_t(200)), PkType(int64_t(300))};
    sr.topk_per_nq_prefix_sum_ = {0, 2, 2, 3};

    for (bool cancelled : {false, true}) {
        folly::CancellationSource cancellation;
        if (cancelled) {
            cancellation.requestCancellation();
        }
        ArrowSchema out_schema{};
        ArrowArray out_array{};
        int64_t* chunk_sizes = nullptr;
        int64_t num_chunks = 0;
        auto before = CGOCallMetricCount(
            milvus::monitor::getPrometheusClient().GetMetrics(),
            "ExportSearchResultAsArrowRecordBatchWithInputPlan");
        auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
            reinterpret_cast<CSearchResult>(&sr),
            reinterpret_cast<CSearchPlan>(&plan),
            nullptr,
            0,
            &out_schema,
            &out_array,
            &chunk_sizes,
            &num_chunks,
            &cancellation);
        [[maybe_unused]] auto chunks_guard = AdoptChunkSizes(chunk_sizes);
        EXPECT_EQ(CGOCallMetricCount(
                      milvus::monitor::getPrometheusClient().GetMetrics(),
                      "ExportSearchResultAsArrowRecordBatchWithInputPlan"),
                  before + 1);
        if (cancelled) {
            EXPECT_EQ(status.error_code,
                      static_cast<int>(milvus::ErrorCode::FollyCancel));
            EXPECT_EQ(out_schema.release, nullptr);
            EXPECT_EQ(out_array.release, nullptr);
            EXPECT_EQ(chunk_sizes, nullptr);
            EXPECT_EQ(num_chunks, 0);
            free(const_cast<char*>(status.error_msg));
            continue;
        }
        ASSERT_EQ(status.error_code, 0) << status.error_msg;
        ASSERT_EQ(num_chunks, 3);
        EXPECT_EQ(chunk_sizes[0], 2);
        EXPECT_EQ(chunk_sizes[1], 0);
        EXPECT_EQ(chunk_sizes[2], 1);
        auto batch = ImportExportedRecordBatch(&out_array, &out_schema);
        ASSERT_TRUE(batch.ok()) << batch.status().ToString();
        ASSERT_EQ((*batch)->num_columns(), 3);
        ASSERT_EQ((*batch)->num_rows(), 3);
        EXPECT_EQ((*batch)->schema()->field(0)->name(), "$id");
        EXPECT_EQ((*batch)->schema()->field(1)->name(), "$score");
        EXPECT_EQ((*batch)->schema()->field(2)->name(), "$seg_offset");
        auto ids =
            std::static_pointer_cast<arrow::Int64Array>((*batch)->column(0));
        auto scores =
            std::static_pointer_cast<arrow::FloatArray>((*batch)->column(1));
        auto offsets =
            std::static_pointer_cast<arrow::Int64Array>((*batch)->column(2));
        for (int row = 0; row < 3; ++row) {
            EXPECT_EQ(ids->Value(row), (row + 1) * 100);
            EXPECT_FLOAT_EQ(scores->Value(row), sr.distances_[row]);
            EXPECT_EQ(offsets->Value(row), sr.seg_offsets_[row]);
        }
    }
}

TEST(
    SearchResultExport,
    ExportSearchResultAsArrowRecordBatchWithInputPlan_EmptyElementLevelResultHasElementIndices) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();

    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 0;
    sr.element_level_ = true;

    ArrowSchema stream_schema{};
    ArrowArray stream_array{};
    int64_t* stream_chunk_sizes = nullptr;
    int64_t stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&sr),
        reinterpret_cast<CSearchPlan>(&plan),
        nullptr,
        0,
        &stream_schema,
        &stream_array,
        &stream_chunk_sizes,
        &stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto stream_chunk_sizes_guard =
        AdoptChunkSizes(stream_chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;

    auto batch_result =
        ImportExportedRecordBatch(&stream_array, &stream_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    EXPECT_EQ((*batch_result)->num_rows(), 0);
    ASSERT_EQ((*batch_result)->num_columns(), 4);
    EXPECT_EQ((*batch_result)->schema()->field(3)->name(), "$element_indices");
    EXPECT_TRUE(
        (*batch_result)->schema()->field(3)->type()->Equals(arrow::int32()));
}

TEST(
    SearchResultExport,
    ExportSearchResultAsArrowRecordBatchWithInputPlan_TieElementOrderAndCloseScores) {
    const float low = 0.042794593f;
    const float high =
        std::nextafter(low, std::numeric_limits<float>::infinity());
    ASSERT_GT(high, low);

    for (bool string_pk : {false, true}) {
        SCOPED_TRACE(string_pk);
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField(
            "pk", string_pk ? DataType::VARCHAR : DataType::INT64);
        schema->set_primary_field_id(pk_fid);
        Plan plan(schema);
        plan.plan_node_ = std::make_unique<VectorPlanNode>();

        auto make_pk = [string_pk](int64_t id) -> PkType {
            if (string_pk) {
                return std::to_string(id);
            }
            return id;
        };

        // 2 near-epsilon distinct-score hits followed by > 16 tied hits on the
        // same PK (exceeding libstdc++'s 16-element insertion-sort threshold)
        // plus a smaller PK at the same tied score. Use 4-digit IDs so int64
        // and lexicographic string ordering agree (1050 < 1100 < 1200).
        SearchResult sr;
        sr.total_nq_ = 1;
        sr.element_level_ = true;
        sr.pk_type_ = string_pk ? DataType::VARCHAR : DataType::INT64;

        // Higher close score (larger PK 1200) must remain ahead of `low`.
        for (int32_t elem : {2, 0}) {
            sr.distances_.push_back(high);
            sr.primary_keys_.push_back(make_pk(1200));
            sr.seg_offsets_.push_back(2000 + elem);
            sr.element_indices_.push_back(elem);
        }
        // 20 tied elements for PK 1100 in descending element_index order.
        for (int32_t elem = 19; elem >= 0; --elem) {
            sr.distances_.push_back(low);
            sr.primary_keys_.push_back(make_pk(1100));
            sr.seg_offsets_.push_back(1000 + elem);
            sr.element_indices_.push_back(elem);
        }
        // 2 tied elements for smaller PK 1050 at the same score `low`.
        for (int32_t elem : {3, 1}) {
            sr.distances_.push_back(low);
            sr.primary_keys_.push_back(make_pk(1050));
            sr.seg_offsets_.push_back(500 + elem);
            sr.element_indices_.push_back(elem);
        }

        const size_t total_rows = sr.distances_.size();
        sr.unity_topK_ = static_cast<int64_t>(total_rows);
        sr.topk_per_nq_prefix_sum_ = {0, total_rows};

        ArrowSchema stream_schema{};
        ArrowArray stream_array{};
        int64_t* stream_chunk_sizes = nullptr;
        int64_t stream_num_chunks = 0;
        auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
            reinterpret_cast<CSearchResult>(&sr),
            reinterpret_cast<CSearchPlan>(&plan),
            nullptr,
            0,
            &stream_schema,
            &stream_array,
            &stream_chunk_sizes,
            &stream_num_chunks,
            nullptr);
        [[maybe_unused]] auto stream_chunk_sizes_guard =
            AdoptChunkSizes(stream_chunk_sizes);
        ASSERT_EQ(status.error_code, 0) << status.error_msg;

        auto batch_result =
            ImportExportedRecordBatch(&stream_array, &stream_schema);
        ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
        auto batch = *batch_result;
        ASSERT_EQ(batch->num_rows(), static_cast<int64_t>(total_rows));
        ASSERT_EQ(batch->num_columns(), 4);

        auto scores =
            std::static_pointer_cast<arrow::FloatArray>(batch->column(1));
        auto offsets =
            std::static_pointer_cast<arrow::Int64Array>(batch->column(2));
        auto elem_indices =
            std::static_pointer_cast<arrow::Int32Array>(batch->column(3));

        auto check_row = [&](int64_t row,
                             float exp_score,
                             int64_t exp_pk,
                             int32_t exp_elem,
                             int64_t exp_offset) {
            EXPECT_EQ(scores->Value(row), exp_score);
            if (string_pk) {
                auto ids = std::static_pointer_cast<arrow::StringArray>(
                    batch->column(0));
                EXPECT_EQ(ids->GetString(row), std::to_string(exp_pk));
            } else {
                auto ids = std::static_pointer_cast<arrow::Int64Array>(
                    batch->column(0));
                EXPECT_EQ(ids->Value(row), exp_pk);
            }
            EXPECT_EQ(elem_indices->Value(row), exp_elem);
            EXPECT_EQ(offsets->Value(row), exp_offset);
        };

        // Exact `high` run: (1200, 0), (1200, 2)
        check_row(0, high, 1200, 0, 2000);
        check_row(1, high, 1200, 2, 2002);
        // Exact `low` run: (1050, 1), (1050, 3), then (1100, 0..19)
        check_row(2, low, 1050, 1, 501);
        check_row(3, low, 1050, 3, 503);
        for (int32_t elem = 0; elem < 20; ++elem) {
            check_row(4 + elem, low, 1100, elem, 1000 + elem);
        }
    }
}

TEST(
    SearchResultExport,
    ExportSearchResultAsArrowRecordBatchWithInputPlan_MultiFieldGroupByColumns) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto group_fid_1 = schema->AddDebugField("group1", DataType::INT64);
    auto group_fid_2 = schema->AddDebugField("group2", DataType::VARCHAR);
    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();
    plan.plan_node_->search_info_.group_by_field_ids_ = {group_fid_1,
                                                         group_fid_2};

    auto make_group_key = [](GroupByValueType first, GroupByValueType second) {
        milvus::CompositeGroupKey key;
        key.Add(std::move(first));
        key.Add(std::move(second));
        return key;
    };

    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 2;
    sr.pk_type_ = DataType::INT64;
    sr.seg_offsets_ = {10, 20};
    sr.distances_ = {0.9f, 0.8f};
    sr.primary_keys_ = {PkType(int64_t(100)), PkType(int64_t(200))};
    sr.topk_per_nq_prefix_sum_ = {0, 2};
    sr.composite_group_by_values_ = std::vector<milvus::CompositeGroupKey>{
        make_group_key(GroupByValueType(int64_t(10)),
                       GroupByValueType(std::string("a"))),
        make_group_key(GroupByValueType(int64_t(20)),
                       GroupByValueType(std::string("b")))};

    ArrowSchema stream_schema{};
    ArrowArray stream_array{};
    int64_t* stream_chunk_sizes = nullptr;
    int64_t stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&sr),
        reinterpret_cast<CSearchPlan>(&plan),
        nullptr,
        0,
        &stream_schema,
        &stream_array,
        &stream_chunk_sizes,
        &stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto stream_chunk_sizes_guard =
        AdoptChunkSizes(stream_chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch_result =
        ImportExportedRecordBatch(&stream_array, &stream_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    ASSERT_EQ((*batch_result)->num_columns(), 5);

    auto group_by_field_1 = (*batch_result)->schema()->field(3);
    EXPECT_EQ(group_by_field_1->name(),
              "$group_by_" + std::to_string(group_fid_1.get()));
    EXPECT_EQ(group_by_field_1->type()->id(), arrow::Type::INT64);
    ASSERT_NE(group_by_field_1->metadata(), nullptr);
    auto field_id_result_1 =
        group_by_field_1->metadata()->Get("milvus.field_id");
    ASSERT_TRUE(field_id_result_1.ok())
        << field_id_result_1.status().ToString();
    EXPECT_EQ(*field_id_result_1, std::to_string(group_fid_1.get()));
    auto data_type_result_1 =
        group_by_field_1->metadata()->Get("milvus.data_type");
    ASSERT_TRUE(data_type_result_1.ok())
        << data_type_result_1.status().ToString();
    EXPECT_EQ(*data_type_result_1,
              std::to_string(static_cast<int32_t>(DataType::INT64)));

    auto group_by_field_2 = (*batch_result)->schema()->field(4);
    EXPECT_EQ(group_by_field_2->name(),
              "$group_by_" + std::to_string(group_fid_2.get()));
    EXPECT_EQ(group_by_field_2->type()->id(), arrow::Type::STRING);
    ASSERT_NE(group_by_field_2->metadata(), nullptr);
    auto field_id_result_2 =
        group_by_field_2->metadata()->Get("milvus.field_id");
    ASSERT_TRUE(field_id_result_2.ok())
        << field_id_result_2.status().ToString();
    EXPECT_EQ(*field_id_result_2, std::to_string(group_fid_2.get()));
    auto data_type_result_2 =
        group_by_field_2->metadata()->Get("milvus.data_type");
    ASSERT_TRUE(data_type_result_2.ok())
        << data_type_result_2.status().ToString();
    EXPECT_EQ(*data_type_result_2,
              std::to_string(static_cast<int32_t>(DataType::VARCHAR)));

    auto group_by_array_1 =
        std::static_pointer_cast<arrow::Int64Array>((*batch_result)->column(3));
    EXPECT_EQ(group_by_array_1->Value(0), 10);
    EXPECT_EQ(group_by_array_1->Value(1), 20);
    auto group_by_array_2 = std::static_pointer_cast<arrow::StringArray>(
        (*batch_result)->column(4));
    EXPECT_EQ(group_by_array_2->GetString(0), "a");
    EXPECT_EQ(group_by_array_2->GetString(1), "b");
}

TEST(SearchResultExport,
     ExportSearchResultAsArrowRecordBatchWithInputPlan_EmptyGroupByLayout) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto group_fid = schema->AddDebugField("group", DataType::INT64);
    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();
    plan.plan_node_->search_info_.group_by_field_ids_ = {group_fid};

    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 10;
    sr.pk_type_ = DataType::INT64;
    sr.group_size_ = 3;
    sr.topk_per_nq_prefix_sum_ = {0, 0};
    sr.composite_group_by_values_ = std::vector<milvus::CompositeGroupKey>{};

    ArrowSchema stream_schema{};
    ArrowArray stream_array{};
    int64_t* stream_chunk_sizes = nullptr;
    int64_t stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&sr),
        reinterpret_cast<CSearchPlan>(&plan),
        nullptr,
        0,
        &stream_schema,
        &stream_array,
        &stream_chunk_sizes,
        &stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto stream_chunk_sizes_guard =
        AdoptChunkSizes(stream_chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch_result =
        ImportExportedRecordBatch(&stream_array, &stream_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    EXPECT_EQ((*batch_result)->num_rows(), 0);
    ASSERT_EQ((*batch_result)->num_columns(), 4);

    auto group_by_field = (*batch_result)->schema()->field(3);
    EXPECT_EQ(group_by_field->name(),
              "$group_by_" + std::to_string(group_fid.get()));
    EXPECT_EQ(group_by_field->type()->id(), arrow::Type::INT64);
    EXPECT_TRUE(group_by_field->nullable());

    auto group_by_array =
        std::static_pointer_cast<arrow::Int64Array>((*batch_result)->column(3));
    EXPECT_EQ(group_by_array->length(), 0);
}

TEST(
    SearchResultExport,
    ExportSearchResultAsArrowRecordBatchWithInputPlan_EmptyMultiFieldGroupByLayout) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto group_fid_1 = schema->AddDebugField("group1", DataType::INT64);
    auto group_fid_2 = schema->AddDebugField("group2", DataType::VARCHAR);
    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();
    plan.plan_node_->search_info_.group_by_field_ids_ = {group_fid_1,
                                                         group_fid_2};

    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 10;
    sr.pk_type_ = DataType::INT64;
    sr.group_size_ = 3;
    sr.topk_per_nq_prefix_sum_ = {0, 0};
    sr.composite_group_by_values_ = std::vector<milvus::CompositeGroupKey>{};

    ArrowSchema stream_schema{};
    ArrowArray stream_array{};
    int64_t* stream_chunk_sizes = nullptr;
    int64_t stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&sr),
        reinterpret_cast<CSearchPlan>(&plan),
        nullptr,
        0,
        &stream_schema,
        &stream_array,
        &stream_chunk_sizes,
        &stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto stream_chunk_sizes_guard =
        AdoptChunkSizes(stream_chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch_result =
        ImportExportedRecordBatch(&stream_array, &stream_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    EXPECT_EQ((*batch_result)->num_rows(), 0);
    ASSERT_EQ((*batch_result)->num_columns(), 5);

    auto group_by_field_1 = (*batch_result)->schema()->field(3);
    EXPECT_EQ(group_by_field_1->name(),
              "$group_by_" + std::to_string(group_fid_1.get()));
    EXPECT_EQ(group_by_field_1->type()->id(), arrow::Type::INT64);
    EXPECT_TRUE(group_by_field_1->nullable());
    ASSERT_NE(group_by_field_1->metadata(), nullptr);
    auto field_id_result_1 =
        group_by_field_1->metadata()->Get("milvus.field_id");
    ASSERT_TRUE(field_id_result_1.ok())
        << field_id_result_1.status().ToString();
    EXPECT_EQ(*field_id_result_1, std::to_string(group_fid_1.get()));
    auto data_type_result_1 =
        group_by_field_1->metadata()->Get("milvus.data_type");
    ASSERT_TRUE(data_type_result_1.ok())
        << data_type_result_1.status().ToString();
    EXPECT_EQ(*data_type_result_1,
              std::to_string(static_cast<int32_t>(DataType::INT64)));
    auto group_by_array_1 =
        std::static_pointer_cast<arrow::Int64Array>((*batch_result)->column(3));
    EXPECT_EQ(group_by_array_1->length(), 0);

    auto group_by_field_2 = (*batch_result)->schema()->field(4);
    EXPECT_EQ(group_by_field_2->name(),
              "$group_by_" + std::to_string(group_fid_2.get()));
    EXPECT_EQ(group_by_field_2->type()->id(), arrow::Type::STRING);
    EXPECT_TRUE(group_by_field_2->nullable());
    ASSERT_NE(group_by_field_2->metadata(), nullptr);
    auto field_id_result_2 =
        group_by_field_2->metadata()->Get("milvus.field_id");
    ASSERT_TRUE(field_id_result_2.ok())
        << field_id_result_2.status().ToString();
    EXPECT_EQ(*field_id_result_2, std::to_string(group_fid_2.get()));
    auto data_type_result_2 =
        group_by_field_2->metadata()->Get("milvus.data_type");
    ASSERT_TRUE(data_type_result_2.ok())
        << data_type_result_2.status().ToString();
    EXPECT_EQ(*data_type_result_2,
              std::to_string(static_cast<int32_t>(DataType::VARCHAR)));
    auto group_by_array_2 = std::static_pointer_cast<arrow::StringArray>(
        (*batch_result)->column(4));
    EXPECT_EQ(group_by_array_2->length(), 0);
}

TEST(
    SearchResultExport,
    ExportSearchResultAsArrowRecordBatchWithInputPlan_AllowsSingleJsonFieldWithScalarGroupBy) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto json_fid = schema->AddDebugField("json_group", DataType::JSON);
    auto scalar_fid = schema->AddDebugField("scalar_group", DataType::INT64);
    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();
    plan.plan_node_->search_info_.group_by_field_ids_ = {json_fid, scalar_fid};
    plan.plan_node_->search_info_.json_path_ = "/brand";
    plan.plan_node_->search_info_.json_type_ = DataType::VARCHAR;

    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 10;
    sr.pk_type_ = DataType::INT64;
    sr.group_size_ = 3;
    sr.topk_per_nq_prefix_sum_ = {0, 0};
    sr.composite_group_by_values_ = std::vector<milvus::CompositeGroupKey>{};

    ArrowSchema stream_schema{};
    ArrowArray stream_array{};
    int64_t* stream_chunk_sizes = nullptr;
    int64_t stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&sr),
        reinterpret_cast<CSearchPlan>(&plan),
        nullptr,
        0,
        &stream_schema,
        &stream_array,
        &stream_chunk_sizes,
        &stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto stream_chunk_sizes_guard =
        AdoptChunkSizes(stream_chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch_result =
        ImportExportedRecordBatch(&stream_array, &stream_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    EXPECT_EQ((*batch_result)->num_rows(), 0);
    ASSERT_EQ((*batch_result)->num_columns(), 5);

    auto json_group_by_field = (*batch_result)->schema()->field(3);
    EXPECT_EQ(json_group_by_field->name(),
              "$group_by_" + std::to_string(json_fid.get()));
    EXPECT_EQ(json_group_by_field->type()->id(), arrow::Type::STRING);
    ASSERT_NE(json_group_by_field->metadata(), nullptr);
    auto json_data_type_result =
        json_group_by_field->metadata()->Get("milvus.data_type");
    ASSERT_TRUE(json_data_type_result.ok())
        << json_data_type_result.status().ToString();
    EXPECT_EQ(*json_data_type_result,
              std::to_string(static_cast<int32_t>(DataType::VARCHAR)));

    auto scalar_group_by_field = (*batch_result)->schema()->field(4);
    EXPECT_EQ(scalar_group_by_field->name(),
              "$group_by_" + std::to_string(scalar_fid.get()));
    EXPECT_EQ(scalar_group_by_field->type()->id(), arrow::Type::INT64);
    ASSERT_NE(scalar_group_by_field->metadata(), nullptr);
    auto scalar_data_type_result =
        scalar_group_by_field->metadata()->Get("milvus.data_type");
    ASSERT_TRUE(scalar_data_type_result.ok())
        << scalar_data_type_result.status().ToString();
    EXPECT_EQ(*scalar_data_type_result,
              std::to_string(static_cast<int32_t>(DataType::INT64)));
}

TEST(
    SearchResultExport,
    ExportSearchResultAsArrowRecordBatchWithInputPlan_RejectsMultiJsonFieldGroupBy) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto group_fid_1 = schema->AddDebugField("group1", DataType::JSON);
    auto group_fid_2 = schema->AddDebugField("group2", DataType::JSON);
    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();
    plan.plan_node_->search_info_.group_by_field_ids_ = {group_fid_1,
                                                         group_fid_2};
    plan.plan_node_->search_info_.json_path_ = "/brand";
    plan.plan_node_->search_info_.json_type_ = DataType::VARCHAR;

    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 0;
    sr.topk_per_nq_prefix_sum_ = {0, 0};

    ArrowSchema stream_schema{};
    ArrowArray stream_array{};
    int64_t* stream_chunk_sizes = nullptr;
    int64_t stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&sr),
        reinterpret_cast<CSearchPlan>(&plan),
        nullptr,
        0,
        &stream_schema,
        &stream_array,
        &stream_chunk_sizes,
        &stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto stream_chunk_sizes_guard =
        AdoptChunkSizes(stream_chunk_sizes);
    EXPECT_NE(status.error_code, 0);
    ASSERT_NE(status.error_msg, nullptr);
    EXPECT_NE(
        std::string(status.error_msg).find("at most one JSON group_by field"),
        std::string::npos)
        << status.error_msg;
    free(const_cast<char*>(status.error_msg));
}

TEST(SearchResultExport,
     ExportSearchResultAsArrowRecordBatchWithInputPlan_GroupByMetadata) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto group_fid = schema->AddDebugField("geom", DataType::GEOMETRY);
    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();
    plan.plan_node_->search_info_.group_by_field_ids_ = {group_fid};

    auto make_group_key = [](GroupByValueType value) {
        milvus::CompositeGroupKey key;
        key.Add(std::move(value));
        return key;
    };

    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 2;
    sr.pk_type_ = DataType::INT64;
    sr.seg_offsets_ = {10, 20};
    sr.distances_ = {0.9f, 0.8f};
    sr.primary_keys_ = {PkType(int64_t(100)), PkType(int64_t(200))};
    sr.topk_per_nq_prefix_sum_ = {0, 2};
    sr.composite_group_by_values_ = std::vector<milvus::CompositeGroupKey>{
        make_group_key(GroupByValueType(std::string("wkb"))),
        make_group_key(GroupByValueType{})};

    ArrowSchema stream_schema{};
    ArrowArray stream_array{};
    int64_t* stream_chunk_sizes = nullptr;
    int64_t stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&sr),
        reinterpret_cast<CSearchPlan>(&plan),
        nullptr,
        0,
        &stream_schema,
        &stream_array,
        &stream_chunk_sizes,
        &stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto stream_chunk_sizes_guard =
        AdoptChunkSizes(stream_chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch_result =
        ImportExportedRecordBatch(&stream_array, &stream_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    ASSERT_EQ((*batch_result)->num_columns(), 4);

    auto group_by_field = (*batch_result)->schema()->field(3);
    EXPECT_EQ(group_by_field->name(),
              "$group_by_" + std::to_string(group_fid.get()));
    EXPECT_EQ(group_by_field->type()->id(), arrow::Type::STRING);
    EXPECT_TRUE(group_by_field->nullable());
    ASSERT_NE(group_by_field->metadata(), nullptr);

    auto field_id_result = group_by_field->metadata()->Get("milvus.field_id");
    ASSERT_TRUE(field_id_result.ok()) << field_id_result.status().ToString();
    EXPECT_EQ(*field_id_result, std::to_string(group_fid.get()));

    auto data_type_result = group_by_field->metadata()->Get("milvus.data_type");
    ASSERT_TRUE(data_type_result.ok()) << data_type_result.status().ToString();
    EXPECT_EQ(*data_type_result,
              std::to_string(static_cast<int32_t>(DataType::GEOMETRY)));

    auto group_by_array = (*batch_result)->column(3);
    EXPECT_EQ(group_by_array->null_count(), 1);
}

TEST(
    SearchResultExport,
    ExportSearchResultAsArrowRecordBatchWithInputPlan_NullableExtraFieldPreservesNulls) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto extra_fid =
        schema->AddDebugField("nullable_i64", DataType::INT64, true);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);

    auto raw_data = DataGen(schema, 4, /*seed=*/1);
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/3);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 3;
    sr.pk_type_ = DataType::INT64;
    AttachSealedRequestLease(sr, segment.get());
    sr.seg_offsets_ = {0, 1, 2};
    sr.distances_ = {0.9f, 0.8f, 0.7f};
    sr.primary_keys_ = {
        PkType(int64_t(100)), PkType(int64_t(101)), PkType(int64_t(102))};
    sr.topk_per_nq_prefix_sum_ = {0, 3};

    auto input_plan = SerializeInputPlan({ScalarInputProjection(
        extra_fid,
        schema->operator[](extra_fid).get_data_type(),
        schema->operator[](extra_fid).get_name().get())});
    ArrowSchema stream_schema{};
    ArrowArray stream_array{};
    int64_t* stream_chunk_sizes = nullptr;
    int64_t stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&sr),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        &stream_schema,
        &stream_array,
        &stream_chunk_sizes,
        &stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto stream_chunk_sizes_guard =
        AdoptChunkSizes(stream_chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch_result =
        ImportExportedRecordBatch(&stream_array, &stream_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    ASSERT_EQ((*batch_result)->num_rows(), 3);
    ASSERT_EQ((*batch_result)->num_columns(), 4);

    auto extra_field = (*batch_result)->schema()->field(3);
    EXPECT_EQ(extra_field->name(), "nullable_i64");
    EXPECT_TRUE(extra_field->nullable());

    auto extra_array = (*batch_result)->column(3);
    EXPECT_EQ(extra_array->null_count(), 1);
    EXPECT_FALSE(extra_array->IsNull(0));
    EXPECT_TRUE(extra_array->IsNull(1));
    EXPECT_FALSE(extra_array->IsNull(2));
}

TEST(
    SearchResultExport,
    ExportSearchResultAsArrowRecordBatchWithInputPlan_EmptyExtraFieldNarrowIntsUseDeclaredType) {
    using namespace milvus;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto int8_fid = schema->AddDebugField("extra_i8", DataType::INT8);
    auto int16_fid = schema->AddDebugField("extra_i16", DataType::INT16);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);

    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    SearchResult empty_sr;
    empty_sr.total_nq_ = 1;
    empty_sr.unity_topK_ = 0;
    empty_sr.pk_type_ = DataType::INT64;

    auto input_plan = SerializeInputPlan(
        {ScalarInputProjection(int8_fid, DataType::INT8, "extra_i8"),
         ScalarInputProjection(int16_fid, DataType::INT16, "extra_i16")});
    ArrowSchema stream_schema{};
    ArrowArray stream_array{};
    int64_t* stream_chunk_sizes = nullptr;
    int64_t stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&empty_sr),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        &stream_schema,
        &stream_array,
        &stream_chunk_sizes,
        &stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto stream_chunk_sizes_guard =
        AdoptChunkSizes(stream_chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;

    auto batch_result =
        ImportExportedRecordBatch(&stream_array, &stream_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    ASSERT_EQ((*batch_result)->num_columns(), 5);
    EXPECT_TRUE(
        (*batch_result)->schema()->field(3)->type()->Equals(arrow::int8()));
    EXPECT_TRUE(
        (*batch_result)->schema()->field(4)->type()->Equals(arrow::int16()));
}

TEST(SearchResultExport, FunctionChainInputPlanRejectsMalformedPayload) {
    using namespace milvus;
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("metadata", DataType::JSON);
    auto scalar_fid = schema->AddDebugField("scalar", DataType::INT64);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, 1);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    SearchResult result;
    auto c_result = reinterpret_cast<CSearchResult>(&result);
    auto scalar_with_path =
        ScalarInputProjection(scalar_fid, DataType::INT64, "scalar");
    scalar_with_path.add_nested_path("key");
    const std::vector<std::string> invalid_plans = {
        std::string(1, '\xff'),
        std::string("\x10\x01", 2),  // Unknown field only: no inputs.
        SerializeInputPlan(
            {ScalarInputProjection(scalar_fid, DataType::INT64, "")}),
        SerializeInputPlan({scalar_with_path}),
        SerializeInputPlan(
            {JSONInputProjection(json_fid, DataType::INT64, "value", {})}),
        SerializeInputPlan(
            {JSONInputProjection(json_fid, DataType::JSON, "value", {"key"})}),
        SerializeInputPlan({JSONInputProjection(
            scalar_fid, DataType::INT64, "value", {"key"})}),
        SerializeInputPlan(
            {ScalarInputProjection(scalar_fid, DataType::DOUBLE, "scalar")}),
    };
    for (const auto& blob : invalid_plans) {
        for (bool l0 : {true, false}) {
            ArrowSchema out_schema{};
            ArrowArray out_array{};
            int64_t* chunks = nullptr;
            int64_t num_chunks = 0;
            auto status =
                l0 ? ExportSearchResultAsArrowRecordBatchWithInputPlan(
                         c_result,
                         reinterpret_cast<CSearchPlan>(plan.get()),
                         blob.data(),
                         blob.size(),
                         &out_schema,
                         &out_array,
                         &chunks,
                         &num_chunks,
                         nullptr)
                   : FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
                         &c_result,
                         1,
                         reinterpret_cast<CSearchPlan>(plan.get()),
                         blob.data(),
                         blob.size(),
                         nullptr,
                         nullptr,
                         0,
                         &out_schema,
                         &out_array,
                         nullptr);
            EXPECT_NE(status.error_code, 0);
            EXPECT_NE(status.error_code, milvus::DataFormatBroken);
            EXPECT_EQ(out_schema.release, nullptr);
            EXPECT_EQ(out_array.release, nullptr);
            EXPECT_EQ(chunks, nullptr);
            free(const_cast<char*>(status.error_msg));
        }
    }
}

TEST(SearchResultExport, FunctionChainInputPlanPreservesPathTokens) {
    using namespace milvus;
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto json_fid = schema->AddDebugField("metadata", DataType::JSON);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto raw_data = DataGen(schema, 1, 1);
    for (auto& field : *raw_data.raw_->mutable_fields_data()) {
        if (field.field_id() == json_fid.get()) {
            field.mutable_scalars()->mutable_json_data()->set_data(
                0, R"({"a/b":{"~1":{"中文":{"key":42,"nul\u0000key":43}}}})");
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, 1);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    SearchResult result;
    AttachSealedRequestLease(result, segment.get());
    result.total_nq_ = 1;
    result.unity_topK_ = 1;
    result.pk_type_ = DataType::INT64;
    result.seg_offsets_ = {0};
    result.primary_keys_ = {PkType(int64_t(1))};
    result.distances_ = {1.0f};
    result.topk_per_nq_prefix_sum_ = {0, 1};
    auto c_result = reinterpret_cast<CSearchResult>(&result);
    const auto blob = SerializeInputPlan({
        JSONInputProjection(json_fid,
                            DataType::INT64,
                            "projected",
                            {"a/b", "~1", "中文", "key"}),
        JSONInputProjection(json_fid,
                            DataType::INT64,
                            "escaped",
                            {"a/b", "~1", "中文", std::string("nul\0key", 7)}),
    });
    for (bool l0 : {true, false}) {
        ArrowSchema out_schema{};
        ArrowArray out_array{};
        int64_t* chunks = nullptr;
        int64_t num_chunks = 0;
        int32_t seg_index = 0;
        int64_t offset = 0;
        auto status = l0 ? ExportSearchResultAsArrowRecordBatchWithInputPlan(
                               c_result,
                               reinterpret_cast<CSearchPlan>(plan.get()),
                               blob.data(),
                               blob.size(),
                               &out_schema,
                               &out_array,
                               &chunks,
                               &num_chunks,
                               nullptr)
                         : FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
                               &c_result,
                               1,
                               reinterpret_cast<CSearchPlan>(plan.get()),
                               blob.data(),
                               blob.size(),
                               &seg_index,
                               &offset,
                               1,
                               &out_schema,
                               &out_array,
                               nullptr);
        auto chunks_guard = AdoptChunkSizes(chunks);
        ASSERT_EQ(status.error_code, 0) << status.error_msg;
        auto batch = ImportExportedRecordBatch(&out_array, &out_schema);
        ASSERT_TRUE(batch.ok()) << batch.status().ToString();
        auto values = std::dynamic_pointer_cast<arrow::Int64Array>(
            (*batch)->GetColumnByName("projected"));
        ASSERT_NE(values, nullptr);
        ASSERT_FALSE(values->IsNull(0));
        EXPECT_EQ(values->Value(0), 42);
        // The common On-Demand reader matches raw key text, not an unescaped
        // NUL token against the JSON spelling "nul\\u0000key".
        EXPECT_TRUE((*batch)->GetColumnByName("escaped")->IsNull(0));
    }
}

TEST(SearchResultExport, FunctionChainNarrowIntegersPreserveDeclaredTypes) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto int8_fid = schema->AddDebugField("value_i8", DataType::INT8, true);
    auto int16_fid = schema->AddDebugField("value_i16", DataType::INT16, true);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto raw_data = DataGen(schema, 3, /*seed=*/1);
    for (auto& field : *raw_data.raw_->mutable_fields_data()) {
        if (field.field_id() != int8_fid.get() &&
            field.field_id() != int16_fid.get()) {
            continue;
        }
        auto* values =
            field.mutable_scalars()->mutable_int_data()->mutable_data();
        values->Clear();
        values->Add(field.field_id() == int8_fid.get() ? -128 : -32768);
        values->Add(0);
        values->Add(field.field_id() == int8_fid.get() ? 127 : 32767);
        auto* valid = MutableFieldDataRowValidData(&field);
        valid->Clear();
        valid->Add(true);
        valid->Add(false);
        valid->Add(true);
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/3);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    const auto input_plan = SerializeInputPlan(
        {ScalarInputProjection(int8_fid, DataType::INT8, "value_i8"),
         ScalarInputProjection(int16_fid, DataType::INT16, "value_i16")});

    // Cover empty, all-null, and reordered rows containing both signed limits.
    for (const auto& offsets :
         std::vector<std::vector<int64_t>>{{}, {1}, {2, 1, 0}}) {
        for (bool l0 : {true, false}) {
            SCOPED_TRACE(l0 ? "L0" : "L1");
            SCOPED_TRACE(offsets.size());
            SearchResult result;
            AttachSealedRequestLease(result, segment.get());
            result.total_nq_ = 1;
            result.unity_topK_ = offsets.size();
            result.pk_type_ = DataType::INT64;
            result.seg_offsets_ = offsets;
            result.topk_per_nq_prefix_sum_ = {0, offsets.size()};
            for (auto offset : offsets) {
                result.primary_keys_.emplace_back(int64_t(offset));
                result.distances_.push_back(static_cast<float>(offset));
            }
            CSearchResult c_result = reinterpret_cast<CSearchResult>(&result);
            std::vector<int32_t> segment_indices(offsets.size(), 0);
            ArrowSchema out_schema{};
            ArrowArray out_array{};
            int64_t* chunk_sizes = nullptr;
            int64_t num_chunks = 0;
            auto status =
                l0 ? ExportSearchResultAsArrowRecordBatchWithInputPlan(
                         c_result,
                         reinterpret_cast<CSearchPlan>(plan.get()),
                         input_plan.data(),
                         input_plan.size(),
                         &out_schema,
                         &out_array,
                         &chunk_sizes,
                         &num_chunks,
                         nullptr)
                   : FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
                         &c_result,
                         1,
                         reinterpret_cast<CSearchPlan>(plan.get()),
                         input_plan.data(),
                         input_plan.size(),
                         segment_indices.data(),
                         offsets.data(),
                         offsets.size(),
                         &out_schema,
                         &out_array,
                         nullptr);
            auto chunk_sizes_guard = AdoptChunkSizes(chunk_sizes);
            ASSERT_EQ(status.error_code, 0) << status.error_msg;
            auto batch_result =
                ImportExportedRecordBatch(&out_array, &out_schema);
            ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
            auto batch = *batch_result;
            auto i8 = std::dynamic_pointer_cast<arrow::Int8Array>(
                batch->GetColumnByName("value_i8"));
            auto i16 = std::dynamic_pointer_cast<arrow::Int16Array>(
                batch->GetColumnByName("value_i16"));
            ASSERT_NE(i8, nullptr);
            ASSERT_NE(i16, nullptr);
            ASSERT_EQ(i8->length(), offsets.size());
            ASSERT_EQ(i16->length(), offsets.size());
            for (size_t i = 0; i < offsets.size(); ++i) {
                EXPECT_EQ(i8->IsNull(i), offsets[i] == 1);
                EXPECT_EQ(i16->IsNull(i), offsets[i] == 1);
                if (offsets[i] != 1) {
                    EXPECT_EQ(i8->Value(i), offsets[i] == 0 ? -128 : 127);
                    EXPECT_EQ(i16->Value(i), offsets[i] == 0 ? -32768 : 32767);
                }
            }
        }
    }
}

TEST(
    SearchResultExport,
    ExportSearchResultAsArrowRecordBatchWithInputPlan_EmptyGeometryExtraField) {
    using namespace milvus;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto geom_fid = schema->AddDebugField("extra_geom", DataType::GEOMETRY);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);

    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    SearchResult empty_sr;
    empty_sr.total_nq_ = 1;
    empty_sr.unity_topK_ = 0;
    empty_sr.pk_type_ = DataType::INT64;

    auto input_plan = SerializeInputPlan(
        {ScalarInputProjection(geom_fid, DataType::GEOMETRY, "extra_geom")});
    ArrowSchema stream_schema{};
    ArrowArray stream_array{};
    int64_t* stream_chunk_sizes = nullptr;
    int64_t stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&empty_sr),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        &stream_schema,
        &stream_array,
        &stream_chunk_sizes,
        &stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto stream_chunk_sizes_guard =
        AdoptChunkSizes(stream_chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;

    auto batch_result =
        ImportExportedRecordBatch(&stream_array, &stream_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    auto batch = *batch_result;
    EXPECT_EQ(batch->num_rows(), 0);
    auto geom_col = batch->GetColumnByName("extra_geom");
    ASSERT_NE(geom_col, nullptr);
    EXPECT_TRUE(geom_col->type()->Equals(arrow::binary()));
}

TEST(
    SearchResultExport,
    ExportSearchResultAsArrowRecordBatchWithInputPlan_ExtraFieldOrderMatchesRequest) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto extra_low_fid = schema->AddDebugField("extra_low", DataType::INT64);
    auto extra_high_fid = schema->AddDebugField("extra_high", DataType::INT64);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);

    auto raw_data = DataGen(schema, 4, /*seed=*/1);
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    auto input_plan = SerializeInputPlan(
        {ScalarInputProjection(extra_high_fid, DataType::INT64, "extra_high"),
         ScalarInputProjection(extra_low_fid, DataType::INT64, "extra_low")});

    SearchResult empty_sr;
    empty_sr.total_nq_ = 1;
    empty_sr.unity_topK_ = 0;
    empty_sr.pk_type_ = DataType::INT64;

    ArrowSchema empty_stream_schema{};
    ArrowArray empty_stream_array{};
    int64_t* empty_stream_chunk_sizes = nullptr;
    int64_t empty_stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&empty_sr),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        &empty_stream_schema,
        &empty_stream_array,
        &empty_stream_chunk_sizes,
        &empty_stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto empty_stream_chunk_sizes_guard =
        AdoptChunkSizes(empty_stream_chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto empty_batch_result =
        ImportExportedRecordBatch(&empty_stream_array, &empty_stream_schema);
    ASSERT_TRUE(empty_batch_result.ok())
        << empty_batch_result.status().ToString();
    ASSERT_NE(*empty_batch_result, nullptr);
    ASSERT_EQ((*empty_batch_result)->num_columns(), 5);

    SearchResult non_empty_sr;
    non_empty_sr.total_nq_ = 1;
    non_empty_sr.unity_topK_ = 2;
    non_empty_sr.pk_type_ = DataType::INT64;
    AttachSealedRequestLease(non_empty_sr, segment.get());
    non_empty_sr.seg_offsets_ = {0, 1};
    non_empty_sr.distances_ = {0.9f, 0.8f};
    non_empty_sr.primary_keys_ = {PkType(int64_t(100)), PkType(int64_t(101))};
    non_empty_sr.topk_per_nq_prefix_sum_ = {0, 2};

    ArrowSchema non_empty_stream_schema{};
    ArrowArray non_empty_stream_array{};
    int64_t* non_empty_stream_chunk_sizes = nullptr;
    int64_t non_empty_stream_num_chunks = 0;
    status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&non_empty_sr),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        &non_empty_stream_schema,
        &non_empty_stream_array,
        &non_empty_stream_chunk_sizes,
        &non_empty_stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto non_empty_stream_chunk_sizes_guard =
        AdoptChunkSizes(non_empty_stream_chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto non_empty_batch_result = ImportExportedRecordBatch(
        &non_empty_stream_array, &non_empty_stream_schema);
    ASSERT_TRUE(non_empty_batch_result.ok())
        << non_empty_batch_result.status().ToString();
    ASSERT_NE(*non_empty_batch_result, nullptr);
    ASSERT_EQ((*non_empty_batch_result)->num_columns(), 5);

    EXPECT_EQ((*empty_batch_result)->schema()->field(3)->name(), "extra_high");
    EXPECT_EQ((*empty_batch_result)->schema()->field(4)->name(), "extra_low");
    EXPECT_EQ((*non_empty_batch_result)->schema()->field(3)->name(),
              (*empty_batch_result)->schema()->field(3)->name());
    EXPECT_EQ((*non_empty_batch_result)->schema()->field(4)->name(),
              (*empty_batch_result)->schema()->field(4)->name());
}

TEST(SearchResultExport,
     ExportSearchResultAsArrowRecordBatchWithInputPlan_ExtraFieldIds) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto extra_fid = schema->AddDebugField("extra_i64", DataType::INT64);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);

    auto raw_data = DataGen(schema, 4, /*seed=*/1);
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/3);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = 3;
    sr.pk_type_ = DataType::INT64;
    AttachSealedRequestLease(sr, segment.get());
    sr.seg_offsets_ = {0, 1, 2};
    sr.distances_ = {0.9f, 0.8f, 0.7f};
    sr.primary_keys_ = {
        PkType(int64_t(100)), PkType(int64_t(101)), PkType(int64_t(102))};
    sr.topk_per_nq_prefix_sum_ = {0, 3};

    auto input_plan = SerializeInputPlan({ScalarInputProjection(
        extra_fid,
        schema->operator[](extra_fid).get_data_type(),
        schema->operator[](extra_fid).get_name().get())});
    ArrowSchema stream_schema{};
    ArrowArray stream_array{};
    int64_t* stream_chunk_sizes = nullptr;
    int64_t stream_num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&sr),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        &stream_schema,
        &stream_array,
        &stream_chunk_sizes,
        &stream_num_chunks,
        nullptr);
    [[maybe_unused]] auto stream_chunk_sizes_guard =
        AdoptChunkSizes(stream_chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch_result =
        ImportExportedRecordBatch(&stream_array, &stream_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    ASSERT_EQ((*batch_result)->num_columns(), 4);

    auto extra_field = (*batch_result)->schema()->field(3);
    EXPECT_EQ(extra_field->name(), "extra_i64");
}

TEST(SearchResultExport,
     FillFieldsOrderedAsArrowRecordBatchWithInputPlan_EmptyRowsPreserveSchema) {
    using namespace milvus;

    auto schema = std::make_shared<Schema>();
    auto int8_fid = schema->AddDebugField("empty_i8", DataType::INT8);
    auto int64_fid = schema->AddDebugField("empty_i64", DataType::INT64);
    auto string_fid = schema->AddDebugField("empty_string", DataType::VARCHAR);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto raw_data = milvus::segcore::DataGen(schema, 1, /*seed=*/1);
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/1);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    SearchResult result;
    AttachSealedRequestLease(result, segment.get());
    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&result)};
    const auto input_plan = SerializeInputPlan(
        {ScalarInputProjection(int8_fid, DataType::INT8, "empty_i8"),
         ScalarInputProjection(int64_fid, DataType::INT64, "empty_i64"),
         ScalarInputProjection(string_fid, DataType::VARCHAR, "empty_string")});
    ArrowSchema out_schema{};
    ArrowArray out_array{};

    auto status = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
        c_results.data(),
        c_results.size(),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        nullptr,
        nullptr,
        0,
        &out_schema,
        &out_array,
        nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch_result = ImportExportedRecordBatch(&out_array, &out_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    ASSERT_EQ((*batch_result)->num_rows(), 0);
    ASSERT_EQ((*batch_result)->num_columns(), 3);
    EXPECT_TRUE(
        (*batch_result)->schema()->field(0)->type()->Equals(arrow::int8()));
    EXPECT_TRUE(
        (*batch_result)->schema()->field(1)->type()->Equals(arrow::int64()));
    EXPECT_TRUE(
        (*batch_result)->schema()->field(2)->type()->Equals(arrow::utf8()));
    EXPECT_EQ((*batch_result)->schema()->field(0)->name(), "empty_i8");
    EXPECT_EQ((*batch_result)->schema()->field(1)->name(), "empty_i64");
    EXPECT_EQ((*batch_result)->schema()->field(2)->name(), "empty_string");
}

TEST(
    SearchResultExport,
    FillFieldsOrderedAsArrowRecordBatchWithInputPlan_PreservesFieldOrderAndMetadata) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto int64_fid = schema->AddDebugField("ordered_i64", DataType::INT64);
    auto string_fid =
        schema->AddDebugField("ordered_string", DataType::VARCHAR);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto raw_data = DataGen(schema, 3, /*seed=*/1);
    auto int64_values = raw_data.get_col<int64_t>(int64_fid);
    auto string_values = raw_data.get_col<std::string>(string_fid);
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    SearchResult result;
    AttachSealedRequestLease(result, segment.get());
    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&result)};
    const auto input_plan = SerializeInputPlan(
        {ScalarInputProjection(string_fid, DataType::VARCHAR, "ordered_string"),
         ScalarInputProjection(int64_fid, DataType::INT64, "ordered_i64")});
    int32_t segment_indices[] = {0, 0};
    int64_t segment_offsets[] = {2, 0};
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    milvus::futures::getSearchFanoutCPUExecutor();
    auto submitted_before =
        milvus::monitor::
            internal_storage_pool_task_submitted_total_search_fanout.Value();

    auto status = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
        c_results.data(),
        c_results.size(),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        segment_indices,
        segment_offsets,
        2,
        &out_schema,
        &out_array,
        nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    EXPECT_EQ(milvus::monitor::
                      internal_storage_pool_task_submitted_total_search_fanout
                          .Value() -
                  submitted_before,
              2);
    auto batch_result = ImportExportedRecordBatch(&out_array, &out_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    ASSERT_EQ((*batch_result)->num_columns(), 2);
    EXPECT_EQ((*batch_result)->schema()->field(0)->name(), "ordered_string");
    EXPECT_EQ((*batch_result)->schema()->field(1)->name(), "ordered_i64");
    EXPECT_EQ((*batch_result)->schema()->field(0)->type()->id(),
              arrow::Type::STRING);
    EXPECT_EQ((*batch_result)->schema()->field(1)->type()->id(),
              arrow::Type::INT64);
    for (int i = 0; i < 2; ++i) {
        const auto& field = (*batch_result)->schema()->field(i);
        ASSERT_NE(field->metadata(), nullptr);
        auto field_id_result = field->metadata()->Get("milvus.field_id");
        ASSERT_TRUE(field_id_result.ok())
            << field_id_result.status().ToString();
        auto data_type_result = field->metadata()->Get("milvus.data_type");
        ASSERT_TRUE(data_type_result.ok())
            << data_type_result.status().ToString();
        if (i == 0) {
            EXPECT_EQ(*field_id_result, std::to_string(string_fid.get()));
            EXPECT_EQ(*data_type_result,
                      std::to_string(static_cast<int32_t>(DataType::VARCHAR)));
        } else {
            EXPECT_EQ(*field_id_result, std::to_string(int64_fid.get()));
            EXPECT_EQ(*data_type_result,
                      std::to_string(static_cast<int32_t>(DataType::INT64)));
        }
    }
    auto strings = std::static_pointer_cast<arrow::StringArray>(
        (*batch_result)->column(0));
    auto ints =
        std::static_pointer_cast<arrow::Int64Array>((*batch_result)->column(1));
    EXPECT_EQ(strings->GetString(0), string_values[2]);
    EXPECT_EQ(strings->GetString(1), string_values[0]);
    EXPECT_EQ(ints->Value(0), int64_values[2]);
    EXPECT_EQ(ints->Value(1), int64_values[0]);
}

TEST(SearchResultExport,
     FunctionChainProjectionAPIsProjectJSONPathsAndPreserveScalarFields) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto scalar_fid = schema->AddDebugField("scalar", DataType::INT64);
    auto json_fid = schema->AddDebugField("metadata", DataType::JSON);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);

    auto raw_data = DataGen(schema, 5, /*seed=*/1);
    const std::vector<std::string> json_rows = {
        // Duplicate keys must not append a second value or override the first
        // occurrence, even when the first occurrence is missing/mismatched.
        R"({"i":10,"i":99,"d":1.5,"non_numeric_d":null,"b":true,"items":[{"name":"alpha","name":"ignored"}],"unrelated":1e400})",
        R"({"i":"bad","i":42,"d":-1e-400,"non_numeric_d":false,"b":false,"items":[],"items":[{"name":"ignored"}]})",
        R"({"i":30,"d":1e-400,"non_numeric_d":"bad","b":"bad","items":[{"name":3}]})",
        R"({"d":1e400,"non_numeric_d":{}})",
        R"({"d":0e999999999999999999999999   ,"non_numeric_d":[]})",
    };
    bool found_json = false;
    for (auto& field_data : *raw_data.raw_->mutable_fields_data()) {
        if (field_data.field_id() != json_fid.get()) {
            continue;
        }
        found_json = true;
        auto* values =
            field_data.mutable_scalars()->mutable_json_data()->mutable_data();
        values->Clear();
        for (const auto& row : json_rows) {
            values->Add(std::string(row));
        }
    }
    ASSERT_TRUE(found_json);
    auto scalar_values = raw_data.get_col<int64_t>(scalar_fid);
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/5);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    constexpr auto kIntName = R"(metadata["i"])";
    constexpr auto kIntAliasName = R"(metadata['i'])";
    constexpr auto kDoubleName = R"(metadata["d"])";
    constexpr auto kNestedName = R"(metadata["items"][0]["name"])";
    constexpr auto kBoolName = R"(metadata["b"])";
    constexpr auto kNonNumericDoubleName = R"(metadata["non_numeric_d"])";
    const std::vector<std::string> kIntPath = {"i"};
    const std::vector<std::string> kDoublePath = {"d"};
    const std::vector<std::string> kNestedPath = {"items", "0", "name"};
    const std::vector<std::string> kBoolPath = {"b"};
    const std::vector<std::string> kNonNumericDoublePath = {"non_numeric_d"};
    constexpr auto kScalarName = "scalar";
    const auto input_plan = SerializeInputPlan({
        JSONInputProjection(json_fid, DataType::INT64, kIntName, kIntPath),
        ScalarInputProjection(scalar_fid, DataType::INT64, kScalarName),
        JSONInputProjection(
            json_fid, DataType::DOUBLE, kDoubleName, kDoublePath),
        JSONInputProjection(
            json_fid, DataType::VARCHAR, kNestedName, kNestedPath),
        JSONInputProjection(json_fid, DataType::BOOL, kBoolName, kBoolPath),
        JSONInputProjection(json_fid,
                            DataType::DOUBLE,
                            kNonNumericDoubleName,
                            kNonNumericDoublePath),
        JSONInputProjection(
            json_fid, DataType::DOUBLE, kIntAliasName, kIntPath),
    });

    SearchResult result;
    AttachSealedRequestLease(result, segment.get());
    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&result)};
    int32_t segment_indices[] = {0, 0, 0, 0, 0};
    int64_t segment_offsets[] = {0, 1, 2, 3, 4};
    ArrowSchema ordered_schema{};
    ArrowArray ordered_array{};
    auto metrics_before_ordered =
        milvus::monitor::getPrometheusClient().GetMetrics();
    auto ordered_projection_count =
        CGOCallMetricCount(metrics_before_ordered,
                           "FillFieldsOrderedAsArrowRecordBatchWithInputPlan");
    auto status = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
        c_results.data(),
        c_results.size(),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        segment_indices,
        segment_offsets,
        5,
        &ordered_schema,
        &ordered_array,
        nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto metrics_after_ordered =
        milvus::monitor::getPrometheusClient().GetMetrics();
    EXPECT_EQ(
        CGOCallMetricCount(metrics_after_ordered,
                           "FillFieldsOrderedAsArrowRecordBatchWithInputPlan"),
        ordered_projection_count + 1);
    auto ordered_batch =
        ImportExportedRecordBatch(&ordered_array, &ordered_schema);
    ASSERT_TRUE(ordered_batch.ok()) << ordered_batch.status().ToString();
    ASSERT_EQ((*ordered_batch)->num_columns(), 7);
    EXPECT_EQ((*ordered_batch)->schema()->field(0)->name(), kIntName);
    EXPECT_EQ((*ordered_batch)->schema()->field(1)->name(), kScalarName);
    EXPECT_EQ((*ordered_batch)->schema()->field(2)->name(), kDoubleName);
    EXPECT_EQ((*ordered_batch)->schema()->field(3)->name(), kNestedName);
    EXPECT_EQ((*ordered_batch)->schema()->field(4)->name(), kBoolName);
    EXPECT_EQ((*ordered_batch)->schema()->field(5)->name(),
              kNonNumericDoubleName);
    EXPECT_EQ((*ordered_batch)->schema()->field(6)->name(), kIntAliasName);

    auto ints = std::static_pointer_cast<arrow::Int64Array>(
        (*ordered_batch)->column(0));
    EXPECT_EQ(ints->Value(0), 10);
    EXPECT_TRUE(ints->IsNull(1));
    EXPECT_EQ(ints->Value(2), 30);
    EXPECT_TRUE(ints->IsNull(3));
    EXPECT_TRUE(ints->IsNull(4));
    auto scalar = std::static_pointer_cast<arrow::Int64Array>(
        (*ordered_batch)->column(1));
    for (int64_t row = 0; row < 5; ++row) {
        EXPECT_EQ(scalar->Value(row), scalar_values[row]);
    }
    auto doubles = std::static_pointer_cast<arrow::DoubleArray>(
        (*ordered_batch)->column(2));
    EXPECT_DOUBLE_EQ(doubles->Value(0), 1.5);
    EXPECT_TRUE(doubles->IsValid(1));
    EXPECT_DOUBLE_EQ(doubles->Value(1), 0.0);
    EXPECT_TRUE(std::signbit(doubles->Value(1)));
    EXPECT_TRUE(doubles->IsValid(2));
    EXPECT_DOUBLE_EQ(doubles->Value(2), 0.0);
    EXPECT_FALSE(std::signbit(doubles->Value(2)));
    EXPECT_TRUE(doubles->IsNull(3));
    // No special rescue of zero literals when the parser reports an error.
    EXPECT_TRUE(doubles->IsNull(4));
    auto strings = std::static_pointer_cast<arrow::StringArray>(
        (*ordered_batch)->column(3));
    EXPECT_EQ(strings->GetString(0), "alpha");
    EXPECT_TRUE(strings->IsNull(1));
    EXPECT_TRUE(strings->IsNull(2));
    EXPECT_TRUE(strings->IsNull(3));
    EXPECT_TRUE(strings->IsNull(4));
    auto bools = std::static_pointer_cast<arrow::BooleanArray>(
        (*ordered_batch)->column(4));
    EXPECT_TRUE(bools->Value(0));
    EXPECT_FALSE(bools->Value(1));
    EXPECT_TRUE(bools->IsNull(2));
    EXPECT_TRUE(bools->IsNull(3));
    EXPECT_TRUE(bools->IsNull(4));

    auto non_numeric_doubles = std::static_pointer_cast<arrow::DoubleArray>(
        (*ordered_batch)->column(5));
    EXPECT_EQ(non_numeric_doubles->null_count(), 5);

    auto int_aliases = std::static_pointer_cast<arrow::DoubleArray>(
        (*ordered_batch)->column(6));
    EXPECT_DOUBLE_EQ(int_aliases->Value(0), 10.0);
    EXPECT_TRUE(int_aliases->IsNull(1));
    EXPECT_DOUBLE_EQ(int_aliases->Value(2), 30.0);
    EXPECT_TRUE(int_aliases->IsNull(3));
    EXPECT_TRUE(int_aliases->IsNull(4));

    for (size_t index :
         {size_t{0}, size_t{2}, size_t{3}, size_t{4}, size_t{5}, size_t{6}}) {
        const auto& field = (*ordered_batch)->schema()->field(index);
        ASSERT_NE(field->metadata(), nullptr);
        EXPECT_FALSE(field->metadata()->Get("milvus.field_id").ok());
        EXPECT_TRUE(field->metadata()->Get("milvus.data_type").ok());
    }
    EXPECT_TRUE((*ordered_batch)
                    ->schema()
                    ->field(1)
                    ->metadata()
                    ->Get("milvus.field_id")
                    .ok());

    SearchResult search_result;
    search_result.total_nq_ = 1;
    search_result.unity_topK_ = 5;
    search_result.pk_type_ = DataType::INT64;
    AttachSealedRequestLease(search_result, segment.get());
    search_result.seg_offsets_ = {0, 1, 2, 3, 4};
    search_result.distances_ = {0.9f, 0.8f, 0.7f, 0.6f, 0.5f};
    search_result.primary_keys_ = {PkType(int64_t(100)),
                                   PkType(int64_t(101)),
                                   PkType(int64_t(102)),
                                   PkType(int64_t(103)),
                                   PkType(int64_t(104))};
    search_result.topk_per_nq_prefix_sum_ = {0, 5};
    ArrowSchema search_schema{};
    ArrowArray search_array{};
    int64_t* chunk_sizes = nullptr;
    int64_t num_chunks = 0;
    auto metrics_before_export =
        milvus::monitor::getPrometheusClient().GetMetrics();
    auto export_projection_count =
        CGOCallMetricCount(metrics_before_export,
                           "ExportSearchResultAsArrowRecordBatchWithInputPlan");
    status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&search_result),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        &search_schema,
        &search_array,
        &chunk_sizes,
        &num_chunks,
        nullptr);
    [[maybe_unused]] auto chunk_sizes_guard = AdoptChunkSizes(chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto metrics_after_export =
        milvus::monitor::getPrometheusClient().GetMetrics();
    EXPECT_EQ(
        CGOCallMetricCount(metrics_after_export,
                           "ExportSearchResultAsArrowRecordBatchWithInputPlan"),
        export_projection_count + 1);
    auto search_batch =
        ImportExportedRecordBatch(&search_array, &search_schema);
    ASSERT_TRUE(search_batch.ok()) << search_batch.status().ToString();
    ASSERT_EQ((*search_batch)->num_columns(), 3 + 7);
    EXPECT_EQ((*search_batch)->schema()->field(0)->name(), "$id");
    EXPECT_EQ((*search_batch)->schema()->field(1)->name(), "$score");
    EXPECT_EQ((*search_batch)->schema()->field(2)->name(), "$seg_offset");
    EXPECT_EQ((*search_batch)->schema()->field(3)->name(), kIntName);
    EXPECT_EQ((*search_batch)->schema()->field(4)->name(), kScalarName);
    EXPECT_EQ((*search_batch)->schema()->field(9)->name(), kIntAliasName);
    EXPECT_EQ((*search_batch)->schema()->GetFieldIndex("metadata"), -1);
    EXPECT_TRUE((*search_batch)->column(5)->Equals(doubles));
    EXPECT_TRUE(std::signbit(
        std::static_pointer_cast<arrow::DoubleArray>((*search_batch)->column(5))
            ->Value(1)));
}

TEST(SearchResultExport,
     FunctionChainL0ProjectionEmptyResultPreservesTypedSchema) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto scalar_fid = schema->AddDebugField("scalar", DataType::INT64);
    auto json_fid = schema->AddDebugField("metadata", DataType::JSON);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    constexpr auto kJSONLogicalName = R"(metadata["rank"])";
    const std::vector<std::string> kJSONPath = {"rank"};
    constexpr auto kScalarName = "scalar";
    const auto input_plan = SerializeInputPlan({
        JSONInputProjection(
            json_fid, DataType::INT64, kJSONLogicalName, kJSONPath),
        ScalarInputProjection(scalar_fid, DataType::INT64, kScalarName),
    });

    SearchResult result;
    result.total_nq_ = 1;
    result.unity_topK_ = 0;
    result.pk_type_ = DataType::INT64;
    result.topk_per_nq_prefix_sum_ = {0, 0};

    ArrowSchema out_schema{};
    ArrowArray out_array{};
    int64_t* chunk_sizes = nullptr;
    int64_t num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&result),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        &out_schema,
        &out_array,
        &chunk_sizes,
        &num_chunks,
        nullptr);
    [[maybe_unused]] auto chunk_sizes_guard = AdoptChunkSizes(chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    ASSERT_EQ(num_chunks, 1);
    ASSERT_NE(chunk_sizes, nullptr);
    EXPECT_EQ(chunk_sizes[0], 0);

    auto batch = ImportExportedRecordBatch(&out_array, &out_schema);
    ASSERT_TRUE(batch.ok()) << batch.status().ToString();
    ASSERT_NE(*batch, nullptr);
    EXPECT_EQ((*batch)->num_rows(), 0);
    ASSERT_EQ((*batch)->num_columns(), 3 + 2);
    EXPECT_EQ((*batch)->schema()->field(3)->name(), kJSONLogicalName);
    EXPECT_TRUE((*batch)->schema()->field(3)->type()->Equals(arrow::int64()));
    EXPECT_EQ((*batch)->schema()->field(4)->name(), kScalarName);
    EXPECT_TRUE((*batch)->schema()->field(4)->type()->Equals(arrow::int64()));
    EXPECT_EQ((*batch)->schema()->GetFieldIndex("metadata"), -1);

    const auto& json_field = (*batch)->schema()->field(3);
    ASSERT_NE(json_field->metadata(), nullptr);
    EXPECT_FALSE(json_field->metadata()->Get("milvus.field_id").ok());
    auto json_data_type = json_field->metadata()->Get("milvus.data_type");
    ASSERT_TRUE(json_data_type.ok()) << json_data_type.status().ToString();
    EXPECT_EQ(*json_data_type,
              std::to_string(static_cast<int32_t>(DataType::INT64)));

    const auto& scalar_field = (*batch)->schema()->field(4);
    ASSERT_NE(scalar_field->metadata(), nullptr);
    auto scalar_field_id = scalar_field->metadata()->Get("milvus.field_id");
    ASSERT_TRUE(scalar_field_id.ok()) << scalar_field_id.status().ToString();
    EXPECT_EQ(*scalar_field_id, std::to_string(scalar_fid.get()));
}

TEST(SearchResultExport,
     FunctionChainProjectionReturnsNullForIntMismatchesAndScalarRoots) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("metadata", DataType::JSON);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    const std::vector<std::string> json_rows = {
        R"({"value":7})",
        R"({"value":1.5})",
        R"({"value":1e2})",
        R"({"value":9223372036854775808})",
        R"(null)",
        R"(42)",
        R"("text")",
        R"({})",
        R"({"value":null})",
        R"({"value":{}})",
        R"({"value":[]})",
        R"({"value":"bad","value":8})",
        R"({"value":01})",
        R"({"value":1e+})",
        R"({"value":"\q"})",
        R"({"value":truX})",
    };
    auto raw_data = DataGen(schema, json_rows.size(), /*seed=*/1);
    bool found_json = false;
    for (auto& field_data : *raw_data.raw_->mutable_fields_data()) {
        if (field_data.field_id() != json_fid.get()) {
            continue;
        }
        found_json = true;
        auto* values =
            field_data.mutable_scalars()->mutable_json_data()->mutable_data();
        values->Clear();
        for (const auto& row : json_rows) {
            values->Add(std::string(row));
        }
    }
    ASSERT_TRUE(found_json);
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    auto plan_bytes = BuildSimpleVectorSearchPlan(
        vec_fid, static_cast<int>(json_rows.size()));
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    constexpr auto kLogicalName = R"(metadata["value"])";
    const std::vector<std::string> kNestedPath = {"value"};
    const auto input_plan = SerializeInputPlan({JSONInputProjection(
        json_fid, DataType::INT64, kLogicalName, kNestedPath)});
    SearchResult result;
    AttachSealedRequestLease(result, segment.get());
    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&result)};
    std::vector<int32_t> segment_indices(json_rows.size(), 0);
    std::vector<int64_t> segment_offsets;
    for (size_t row = 0; row < json_rows.size(); ++row) {
        segment_offsets.push_back(static_cast<int64_t>(row));
    }
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    auto status = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
        c_results.data(),
        c_results.size(),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        segment_indices.data(),
        segment_offsets.data(),
        static_cast<int64_t>(json_rows.size()),
        &out_schema,
        &out_array,
        nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch = ImportExportedRecordBatch(&out_array, &out_schema);
    ASSERT_TRUE(batch.ok()) << batch.status().ToString();
    auto values = std::static_pointer_cast<arrow::Int64Array>(
        (*batch)->GetColumnByName(kLogicalName));
    ASSERT_NE(values, nullptr);
    EXPECT_EQ(values->length(), static_cast<int64_t>(json_rows.size()));
    EXPECT_EQ(values->null_count(), static_cast<int64_t>(json_rows.size() - 1));
    ASSERT_TRUE(values->IsValid(0));
    EXPECT_EQ(values->Value(0), 7);

    SearchResult search_result;
    search_result.total_nq_ = 1;
    search_result.unity_topK_ = json_rows.size();
    search_result.pk_type_ = DataType::INT64;
    AttachSealedRequestLease(search_result, segment.get());
    search_result.seg_offsets_ = segment_offsets;
    search_result.distances_.resize(json_rows.size(), 0.5f);
    for (size_t row = 0; row < json_rows.size(); ++row) {
        search_result.primary_keys_.emplace_back(
            PkType(static_cast<int64_t>(row)));
    }
    search_result.topk_per_nq_prefix_sum_ = {0, json_rows.size()};
    ArrowSchema search_schema{};
    ArrowArray search_array{};
    int64_t* chunk_sizes = nullptr;
    int64_t num_chunks = 0;
    status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&search_result),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        &search_schema,
        &search_array,
        &chunk_sizes,
        &num_chunks,
        nullptr);
    [[maybe_unused]] auto chunk_sizes_guard = AdoptChunkSizes(chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto search_batch =
        ImportExportedRecordBatch(&search_array, &search_schema);
    ASSERT_TRUE(search_batch.ok()) << search_batch.status().ToString();
    auto search_values = std::static_pointer_cast<arrow::Int64Array>(
        (*search_batch)->GetColumnByName(kLogicalName));
    ASSERT_NE(search_values, nullptr);
    EXPECT_EQ(search_values->length(), static_cast<int64_t>(json_rows.size()));
    EXPECT_EQ(search_values->null_count(),
              static_cast<int64_t>(json_rows.size() - 1));
    ASSERT_TRUE(search_values->IsValid(0));
    EXPECT_EQ(search_values->Value(0), 7);
}

TEST(SearchResultExport,
     FunctionChainProjectionReleasesUnprojectedJSONBuffers) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto scalar_fid = schema->AddDebugField("scalar", DataType::INT64);
    auto json_fid = schema->AddDebugField("metadata", DataType::JSON);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/1);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    auto raw_data = DataGen(schema, 1, /*seed=*/1);
    const auto json = std::string(R"({"value":7,"padding":")") +
                      std::string(1024 * 1024, 'x') + R"("})";
    for (auto& field : *raw_data.raw_->mutable_fields_data()) {
        if (field.field_id() == json_fid.get()) {
            *field.mutable_scalars()->mutable_json_data()->mutable_data(0) =
                json;
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    SearchResult result;
    AttachSealedRequestLease(result, segment.get());
    result.total_nq_ = 1;
    result.unity_topK_ = 1;
    result.pk_type_ = DataType::INT64;
    result.seg_offsets_ = {0};
    result.distances_ = {1.0f};
    result.primary_keys_ = {PkType(int64_t(1))};
    result.topk_per_nq_prefix_sum_ = {0, 1};
    CSearchResult c_result = reinterpret_cast<CSearchResult>(&result);
    constexpr auto kName = R"(metadata["value"])";
    const auto input_plan = SerializeInputPlan(
        {JSONInputProjection(json_fid, DataType::INT64, kName, {"value"}),
         ScalarInputProjection(scalar_fid, DataType::INT64, "scalar")});

    auto* pool = arrow::default_memory_pool();
    for (bool l0 : {true, false}) {
        SCOPED_TRACE(l0 ? "L0" : "L1");
        const auto baseline = pool->bytes_allocated();
        {
            ArrowSchema out_schema{};
            ArrowArray out_array{};
            int64_t* chunk_sizes = nullptr;
            int64_t num_chunks = 0;
            auto cleanup = folly::makeGuard([&] {
                if (out_array.release)
                    out_array.release(&out_array);
                if (out_schema.release)
                    out_schema.release(&out_schema);
                free(chunk_sizes);
            });
            int32_t seg_index = 0;
            int64_t seg_offset = 0;
            auto status =
                l0 ? ExportSearchResultAsArrowRecordBatchWithInputPlan(
                         c_result,
                         reinterpret_cast<CSearchPlan>(plan.get()),
                         input_plan.data(),
                         input_plan.size(),
                         &out_schema,
                         &out_array,
                         &chunk_sizes,
                         &num_chunks,
                         nullptr)
                   : FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
                         &c_result,
                         1,
                         reinterpret_cast<CSearchPlan>(plan.get()),
                         input_plan.data(),
                         input_plan.size(),
                         &seg_index,
                         &seg_offset,
                         1,
                         &out_schema,
                         &out_array,
                         nullptr);
            ASSERT_EQ(status.error_code, 0) << status.error_msg;
            // Keep the exported scalar/system columns alive: their ownership
            // must not pin the discarded 1 MiB JSON column.
            EXPECT_LT(pool->bytes_allocated() - baseline, 64 * 1024);
            EXPECT_EQ(out_array.length, 1);
            EXPECT_EQ(out_array.n_children, l0 ? 5 : 2);
        }
        EXPECT_EQ(pool->bytes_allocated(), baseline);
    }
}

TEST(SearchResultExport, JSONErrorClassification) {
    using milvus::SimdjsonParseErrorToErrorCode;
    EXPECT_EQ(SimdjsonParseErrorToErrorCode(simdjson::MEMALLOC),
              milvus::MemAllocateFailed);
    EXPECT_EQ(SimdjsonParseErrorToErrorCode(simdjson::IO_ERROR),
              milvus::FileReadFailed);
    EXPECT_EQ(SimdjsonParseErrorToErrorCode(simdjson::DEPTH_ERROR),
              milvus::DataFormatBroken);
    EXPECT_EQ(SimdjsonParseErrorToErrorCode(simdjson::STRING_ERROR),
              milvus::DataFormatBroken);
    for (auto error : {simdjson::CAPACITY,
                       simdjson::UNINITIALIZED,
                       simdjson::INSUFFICIENT_PADDING,
                       simdjson::UNEXPECTED_ERROR,
                       simdjson::PARSER_IN_USE,
                       simdjson::OUT_OF_ORDER_ITERATION}) {
        EXPECT_EQ(SimdjsonParseErrorToErrorCode(error), milvus::UnexpectedError)
            << simdjson::error_message(error);
    }
}

TEST(SearchResultExport, JSONDepthErrorPreservesDataFormatBroken) {
    // The DOM parser enforces its depth limit; the on-demand projection parser
    // does not enforce that limit in release builds.
    const std::string raw =
        std::string(2048, '[') + "0" + std::string(2048, ']');
    const milvus::Json json{simdjson::padded_string(raw)};
    try {
        json.dom_doc();
        FAIL() << "expected the parser depth limit to reject the document";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
    }
}

TEST(SearchResultExport, FunctionChainProjectionReportsJSONReadErrors) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("metadata", DataType::JSON);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/1);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    constexpr auto kLogicalName = R"(metadata["value"])";
    const std::vector<std::string> kNestedPath = {"value"};
    const auto input_plan = SerializeInputPlan({JSONInputProjection(
        json_fid, DataType::VARCHAR, kLogicalName, kNestedPath)});
    const std::vector<std::string> malformed_json = {
        R"({"value":1)",
        R"({"value":"\q"})",
    };
    for (const auto& json : malformed_json) {
        SCOPED_TRACE(json);
        auto raw_data = DataGen(schema, 1, /*seed=*/1);
        for (auto& field_data : *raw_data.raw_->mutable_fields_data()) {
            if (field_data.field_id() == json_fid.get()) {
                auto* values = field_data.mutable_scalars()
                                   ->mutable_json_data()
                                   ->mutable_data();
                *values->Mutable(0) = json;
            }
        }
        auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
        SearchResult result;
        AttachSealedRequestLease(result, segment.get());
        std::vector<CSearchResult> c_results = {
            reinterpret_cast<CSearchResult>(&result)};
        int32_t segment_indices[] = {0};
        int64_t segment_offsets[] = {0};
        ArrowSchema out_schema{};
        ArrowArray out_array{};
        auto* pool = arrow::default_memory_pool();
        const auto baseline = pool->bytes_allocated();
        auto status = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
            c_results.data(),
            c_results.size(),
            reinterpret_cast<CSearchPlan>(plan.get()),
            input_plan.data(),
            input_plan.size(),
            segment_indices,
            segment_offsets,
            1,
            &out_schema,
            &out_array,
            nullptr);
        EXPECT_EQ(status.error_code, milvus::DataFormatBroken)
            << status.error_msg;
        EXPECT_EQ(out_schema.release, nullptr);
        EXPECT_EQ(out_array.release, nullptr);
        ASSERT_NE(status.error_msg, nullptr);
        free(const_cast<char*>(status.error_msg));
        EXPECT_EQ(pool->bytes_allocated(), baseline);

        result.total_nq_ = 1;
        result.unity_topK_ = 1;
        result.pk_type_ = DataType::INT64;
        result.seg_offsets_ = {0};
        result.distances_ = {1.0f};
        result.primary_keys_ = {PkType(int64_t(1))};
        result.topk_per_nq_prefix_sum_ = {0, 1};
        int64_t* chunk_sizes = nullptr;
        int64_t num_chunks = 0;
        status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
            c_results[0],
            reinterpret_cast<CSearchPlan>(plan.get()),
            input_plan.data(),
            input_plan.size(),
            &out_schema,
            &out_array,
            &chunk_sizes,
            &num_chunks,
            nullptr);
        EXPECT_EQ(status.error_code, milvus::DataFormatBroken)
            << status.error_msg;
        EXPECT_EQ(out_schema.release, nullptr);
        EXPECT_EQ(out_array.release, nullptr);
        // Chunk sizes have already been allocated when JSON parsing throws.
        EXPECT_EQ(chunk_sizes, nullptr);
        EXPECT_EQ(num_chunks, 0);
        free(chunk_sizes);
        free(const_cast<char*>(status.error_msg));
        EXPECT_EQ(pool->bytes_allocated(), baseline);
    }
}

TEST(SearchResultExport, FunctionChainProjectionReadsOnlyRequestedPaths) {
    using namespace milvus;
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("metadata", DataType::JSON);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    const std::vector<std::string> rows = {
        R"({"value":7,"unread":"\q"})",
        R"({"value":7,"unread":truX})",
        R"({"value":7,"unread":01})",
        R"({"unread":"\q","value":7})",
        R"({"value":7} {"unread":2})",
    };
    auto raw_data = DataGen(schema, rows.size(), 1);
    for (auto& field : *raw_data.raw_->mutable_fields_data()) {
        if (field.field_id() == json_fid.get()) {
            auto* data =
                field.mutable_scalars()->mutable_json_data()->mutable_data();
            data->Clear();
            for (const auto& row : rows) {
                data->Add(std::string(row));
            }
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, rows.size());
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    SearchResult result;
    AttachSealedRequestLease(result, segment.get());
    auto c_result = reinterpret_cast<CSearchResult>(&result);
    const auto input_plan = SerializeInputPlan(
        {JSONInputProjection(json_fid, DataType::INT64, "value", {"value"})});
    std::vector<int32_t> seg_indices(rows.size(), 0);
    std::vector<int64_t> offsets;
    for (size_t row = 0; row < rows.size(); ++row) {
        offsets.push_back(row);
    }
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    auto status = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
        &c_result,
        1,
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        seg_indices.data(),
        offsets.data(),
        rows.size(),
        &out_schema,
        &out_array,
        nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch = ImportExportedRecordBatch(&out_array, &out_schema);
    ASSERT_TRUE(batch.ok()) << batch.status().ToString();
    auto values =
        std::dynamic_pointer_cast<arrow::Int64Array>((*batch)->column(0));
    ASSERT_NE(values, nullptr);
    ASSERT_EQ(values->null_count(), 0);
    for (int64_t row = 0; row < values->length(); ++row) {
        EXPECT_EQ(values->Value(row), 7);
    }
}

TEST(SearchResultExport, FunctionChainProjectionUsesPublicJsonKeyMatching) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("metadata", DataType::JSON);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto raw_data = DataGen(schema, 1, /*seed=*/1);
    for (auto& field_data : *raw_data.raw_->mutable_fields_data()) {
        if (field_data.field_id() == json_fid.get()) {
            auto* values = field_data.mutable_scalars()
                               ->mutable_json_data()
                               ->mutable_data();
            *values->Mutable(0) = R"({"\u0061":7})";
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/1);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    constexpr auto kLogicalName = R"(metadata["a"])";
    const std::vector<std::string> kNestedPath = {"a"};
    const auto input_plan = SerializeInputPlan({JSONInputProjection(
        json_fid, DataType::INT64, kLogicalName, kNestedPath)});
    SearchResult result;
    AttachSealedRequestLease(result, segment.get());
    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&result)};
    int32_t segment_indices[] = {0};
    int64_t segment_offsets[] = {0};
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    auto status = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
        c_results.data(),
        c_results.size(),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        segment_indices,
        segment_offsets,
        1,
        &out_schema,
        &out_array,
        nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch = ImportExportedRecordBatch(&out_array, &out_schema);
    ASSERT_TRUE(batch.ok()) << batch.status().ToString();
    auto values = std::static_pointer_cast<arrow::Int64Array>(
        (*batch)->GetColumnByName(kLogicalName));
    ASSERT_NE(values, nullptr);
    // Match the existing public reader: the raw key "\\u0061" is not "a".
    EXPECT_TRUE(values->IsNull(0));
}

TEST(SearchResultExport,
     FunctionChainL0ProjectionReturnsNullForFieldAbsentFromOldSegment) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto old_schema = std::make_shared<Schema>();
    old_schema->set_schema_version(1);
    auto old_pk_fid = old_schema->AddDebugField("pk", DataType::INT64);
    old_schema->set_primary_field_id(old_pk_fid);
    auto old_vec_fid = old_schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);

    auto evolved_schema = std::make_shared<Schema>();
    evolved_schema->set_schema_version(2);
    auto pk_fid = evolved_schema->AddDebugField("pk", DataType::INT64);
    evolved_schema->set_primary_field_id(pk_fid);
    auto vec_fid = evolved_schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto json_fid =
        evolved_schema->AddDebugField("added_metadata", DataType::JSON, true);
    ASSERT_EQ(pk_fid, old_pk_fid);
    ASSERT_EQ(vec_fid, old_vec_fid);

    auto raw_data = DataGen(old_schema, 2, /*seed=*/1);
    auto segment = CreateSealedWithFieldDataLoaded(old_schema, raw_data);
    ASSERT_FALSE(segment->is_field_exist(json_fid));
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        evolved_schema, plan_bytes.data(), plan_bytes.size());

    constexpr auto kLogicalName = R"(added_metadata["value"])";
    const std::vector<std::string> kNestedPath = {"value"};
    const auto input_plan = SerializeInputPlan({JSONInputProjection(
        json_fid, DataType::INT64, kLogicalName, kNestedPath)});
    SearchResult result;
    result.total_nq_ = 1;
    result.unity_topK_ = 2;
    result.pk_type_ = DataType::INT64;
    AttachSealedRequestLease(result, segment.get());
    result.seg_offsets_ = {0, 1};
    result.distances_ = {0.9f, 0.8f};
    result.primary_keys_ = {PkType(int64_t(100)), PkType(int64_t(101))};
    result.topk_per_nq_prefix_sum_ = {0, 2};

    ArrowSchema out_schema{};
    ArrowArray out_array{};
    int64_t* chunk_sizes = nullptr;
    int64_t num_chunks = 0;
    auto status = ExportSearchResultAsArrowRecordBatchWithInputPlan(
        reinterpret_cast<CSearchResult>(&result),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        &out_schema,
        &out_array,
        &chunk_sizes,
        &num_chunks,
        nullptr);
    [[maybe_unused]] auto chunk_sizes_guard = AdoptChunkSizes(chunk_sizes);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch = ImportExportedRecordBatch(&out_array, &out_schema);
    ASSERT_TRUE(batch.ok()) << batch.status().ToString();
    auto values = std::static_pointer_cast<arrow::Int64Array>(
        (*batch)->GetColumnByName(kLogicalName));
    ASSERT_NE(values, nullptr);
    EXPECT_EQ(values->length(), 2);
    EXPECT_EQ(values->null_count(), 2);
}

TEST(SearchResultExport,
     FillFieldsOrderedAsArrowRecordBatchWithInputPlan_InterleavesSegments) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto field_fid = schema->AddDebugField("ordered_i64", DataType::INT64);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);

    auto raw_data_a = DataGen(schema, 4, /*seed=*/1);
    auto raw_data_b = DataGen(schema, 4, /*seed=*/2);
    auto values_a = raw_data_a.get_col<int64_t>(field_fid);
    auto values_b = raw_data_b.get_col<int64_t>(field_fid);
    auto segment_a = CreateSealedWithFieldDataLoaded(schema, raw_data_a);
    auto segment_b = CreateSealedWithFieldDataLoaded(schema, raw_data_b);
    std::atomic<int> reads_a{0};
    std::atomic<int> reads_b{0};
    auto count_reads = [field_fid](SegmentInterface* segment,
                                   std::atomic<int>& reads) {
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment);
        ASSERT_NE(sealed, nullptr);
        sealed->SetUseTakeForOutputForTesting(false);
        auto runtime = sealed->TestCloneMutableRuntimeResourceState();
        runtime->fields[field_fid] =
            std::make_shared<BlockingSearchOutputColumn>(
                runtime->GetChunkColumn(field_fid),
                [reads_ptr = &reads](milvus::OpContext*) { ++*reads_ptr; });
        sealed->TestPublishRuntimeResourceState(std::move(runtime));
    };
    count_reads(segment_a.get(), reads_a);
    count_reads(segment_b.get(), reads_b);

    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/3);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    SearchResult result_a;
    AttachSealedRequestLease(result_a, segment_a.get());
    SearchResult result_b;
    AttachSealedRequestLease(result_b, segment_b.get());
    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&result_a),
        reinterpret_cast<CSearchResult>(&result_b)};

    const auto input_plan = SerializeInputPlan(
        {ScalarInputProjection(field_fid, DataType::INT64, "ordered_i64")});
    int32_t seg_indices[] = {1, 0, 1};
    int64_t seg_offsets[] = {2, 1, 0};
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    auto status = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
        c_results.data(),
        c_results.size(),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        seg_indices,
        seg_offsets,
        3,
        &out_schema,
        &out_array,
        nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;

    auto batch_result = ImportExportedRecordBatch(&out_array, &out_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    ASSERT_EQ((*batch_result)->num_rows(), 3);
    ASSERT_EQ((*batch_result)->num_columns(), 1);
    EXPECT_EQ((*batch_result)->schema()->field(0)->name(), "ordered_i64");

    auto values =
        std::static_pointer_cast<arrow::Int64Array>((*batch_result)->column(0));
    EXPECT_EQ(values->Value(0), values_b[2]);
    EXPECT_EQ(values->Value(1), values_a[1]);
    EXPECT_EQ(values->Value(2), values_b[0]);
    EXPECT_EQ(reads_a.load(), 1);
    EXPECT_EQ(reads_b.load(), 1);

    plan->target_entries_ = {field_fid};
    CProto out_proto{};
    status = FillOutputFieldsOrdered(c_results.data(),
                                     c_results.size(),
                                     reinterpret_cast<CSearchPlan>(plan.get()),
                                     seg_indices,
                                     seg_offsets,
                                     3,
                                     &out_proto,
                                     nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    EXPECT_EQ(reads_a.load(), 2);
    EXPECT_EQ(reads_b.load(), 2);
    milvus::proto::schema::SearchResultData result_data;
    ASSERT_TRUE(
        result_data.ParseFromArray(out_proto.proto_blob, out_proto.proto_size));
    ASSERT_EQ(result_data.fields_data_size(), 1);
    EXPECT_EQ(result_data.fields_data(0).scalars().long_data().data(0),
              values_b[2]);
    EXPECT_EQ(result_data.fields_data(0).scalars().long_data().data(1),
              values_a[1]);
    EXPECT_EQ(result_data.fields_data(0).scalars().long_data().data(2),
              values_b[0]);
    free(const_cast<void*>(out_proto.proto_blob));

    CSearchResult single_result = c_results[0];
    int32_t single_seg_index[] = {0};
    int64_t single_seg_offset[] = {1};
    CProto single_proto{};
    status = FillOutputFieldsOrdered(&single_result,
                                     1,
                                     reinterpret_cast<CSearchPlan>(plan.get()),
                                     single_seg_index,
                                     single_seg_offset,
                                     1,
                                     &single_proto,
                                     nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    EXPECT_EQ(reads_a.load(), 3);
    EXPECT_EQ(reads_b.load(), 2);
    milvus::proto::schema::SearchResultData single_result_data;
    ASSERT_TRUE(single_result_data.ParseFromArray(single_proto.proto_blob,
                                                  single_proto.proto_size));
    ASSERT_EQ(single_result_data.fields_data_size(), 1);
    EXPECT_EQ(single_result_data.fields_data(0).scalars().long_data().data(0),
              values_a[1]);
    free(const_cast<void*>(single_proto.proto_blob));
}

TEST(
    SearchResultExport,
    FillFieldsOrderedAsArrowRecordBatchWithInputPlan_NullableValuesFollowInterleavedRows) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto nullable_fid =
        schema->AddDebugField("nullable_i64", DataType::INT64, true);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto raw_data_a = DataGen(schema, 4, /*seed=*/1);
    auto raw_data_b = DataGen(schema, 4, /*seed=*/2);
    auto values_a = raw_data_a.get_col<int64_t>(nullable_fid);
    auto values_b = raw_data_b.get_col<int64_t>(nullable_fid);
    auto valid_a = raw_data_a.get_col_valid(nullable_fid);
    auto valid_b = raw_data_b.get_col_valid(nullable_fid);
    auto segment_a = CreateSealedWithFieldDataLoaded(schema, raw_data_a);
    auto segment_b = CreateSealedWithFieldDataLoaded(schema, raw_data_b);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/3);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    SearchResult result_a;
    AttachSealedRequestLease(result_a, segment_a.get());
    SearchResult result_b;
    AttachSealedRequestLease(result_b, segment_b.get());
    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&result_a),
        reinterpret_cast<CSearchResult>(&result_b)};
    ASSERT_TRUE(valid_a[0]);
    ASSERT_TRUE(valid_a[2]);
    ASSERT_FALSE(valid_a[1]);
    ASSERT_TRUE(valid_b[0]);
    ASSERT_FALSE(valid_b[1]);
    ASSERT_TRUE(valid_b[2]);
    const auto input_plan = SerializeInputPlan(
        {ScalarInputProjection(nullable_fid, DataType::INT64, "nullable_i64")});
    int32_t segment_indices[] = {1, 0, 1, 0, 1, 0};
    int64_t segment_offsets[] = {1, 0, 2, 2, 0, 1};
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    auto status = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
        c_results.data(),
        c_results.size(),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        segment_indices,
        segment_offsets,
        4,
        &out_schema,
        &out_array,
        nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto batch_result = ImportExportedRecordBatch(&out_array, &out_schema);
    ASSERT_TRUE(batch_result.ok()) << batch_result.status().ToString();
    ASSERT_NE(*batch_result, nullptr);
    auto values =
        std::static_pointer_cast<arrow::Int64Array>((*batch_result)->column(0));
    ASSERT_EQ(values->length(), 4);
    const std::vector<int64_t> expected_values = {
        values_b[1], values_a[0], values_b[2], values_a[2]};
    const std::vector<bool> expected_valid = {
        valid_b[1], valid_a[0], valid_b[2], valid_a[2]};
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(values->IsValid(i), expected_valid[i]);
        if (expected_valid[i]) {
            EXPECT_EQ(values->Value(i), expected_values[i]);
        }
    }
    EXPECT_EQ(values->null_count(),
              static_cast<int64_t>(4 - std::count(expected_valid.begin(),
                                                  expected_valid.end(),
                                                  true)));
}

TEST(
    SearchResultExport,
    FillFieldsOrderedAsArrowRecordBatchWithInputPlan_InvalidSegmentIndexReturnsError) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto field_fid = schema->AddDebugField("ordered_i64", DataType::INT64);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto raw_data = DataGen(schema, 1, /*seed=*/1);
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/1);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    SearchResult result;
    AttachSealedRequestLease(result, segment.get());
    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&result)};
    const auto input_plan = SerializeInputPlan(
        {ScalarInputProjection(field_fid, DataType::INT64, "ordered_i64")});
    int32_t segment_indices[] = {1};
    int64_t segment_offsets[] = {0};
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    auto status = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
        c_results.data(),
        c_results.size(),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        segment_indices,
        segment_offsets,
        1,
        &out_schema,
        &out_array,
        nullptr);
    EXPECT_NE(status.error_code, 0);
    EXPECT_EQ(out_schema.release, nullptr);
    EXPECT_EQ(out_array.release, nullptr);
    ASSERT_NE(status.error_msg, nullptr);
    free(const_cast<char*>(status.error_msg));
}

TEST(
    SearchResultExport,
    FillFieldsOrderedAsArrowRecordBatchWithInputPlan_CancellationReturnsFollyCancel) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto field_fid = schema->AddDebugField("ordered_i64", DataType::INT64);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto raw_data = DataGen(schema, 1, /*seed=*/1);
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/1);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    SearchResult result;
    AttachSealedRequestLease(result, segment.get());
    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&result)};
    const auto input_plan = SerializeInputPlan(
        {ScalarInputProjection(field_fid, DataType::INT64, "ordered_i64")});
    int32_t segment_indices[] = {0};
    int64_t segment_offsets[] = {0};
    folly::CancellationSource cancellation_source;
    cancellation_source.requestCancellation();
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    auto status = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
        c_results.data(),
        c_results.size(),
        reinterpret_cast<CSearchPlan>(plan.get()),
        input_plan.data(),
        input_plan.size(),
        segment_indices,
        segment_offsets,
        1,
        &out_schema,
        &out_array,
        &cancellation_source);
    EXPECT_EQ(status.error_code, milvus::FollyCancel);
    EXPECT_NE(status.error_code, 0);
    EXPECT_EQ(out_schema.release, nullptr);
    EXPECT_EQ(out_array.release, nullptr);
    ASSERT_NE(status.error_msg, nullptr);
    free(const_cast<char*>(status.error_msg));
}

TEST(SearchResultExport,
     FillOutputFieldsOrdered_ParallelFieldsWhileMiddleIsSaturated) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto* pool = milvus::futures::getSearchFanoutCPUExecutor();
    auto original_pool_size = pool->numThreads();
    if (original_pool_size < 2) {
        pool->setNumThreads(2);
    }
    auto restore_pool =
        folly::makeGuard([&] { pool->setNumThreads(original_pool_size); });

    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto first = schema->AddDebugField("first", DataType::INT64);
    auto last = schema->AddDebugField("last", DataType::INT64);
    auto vector = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    schema->set_primary_field_id(pk);
    auto data = DataGen(schema, 4, /*seed=*/1);
    auto first_values = data.get_col<int64_t>(first);
    auto last_values = data.get_col<int64_t>(last);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto* chunked = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(chunked, nullptr);
    chunked->SetUseTakeForOutputForTesting(false);

    std::promise<void> last_started;
    auto last_ready = last_started.get_future().share();
    std::atomic<bool> reads_overlapped{false};
    std::atomic<int64_t> expected_remote_bytes{0};
    std::atomic<int64_t> expected_total_bytes{0};
    auto record_cost = [&](milvus::OpContext* ctx) {
        expected_remote_bytes += ctx->storage_usage.scanned_cold_bytes.load();
        expected_total_bytes += ctx->storage_usage.scanned_total_bytes.load();
    };
    auto runtime = chunked->TestCloneMutableRuntimeResourceState();
    runtime->fields[first] = std::make_shared<BlockingSearchOutputColumn>(
        runtime->GetChunkColumn(first),
        [&](milvus::OpContext* ctx) {
            ctx->storage_usage.scanned_cold_bytes += 7;
            ctx->storage_usage.scanned_total_bytes += 11;
            reads_overlapped = last_ready.wait_for(std::chrono::seconds(5)) ==
                               std::future_status::ready;
        },
        record_cost);
    runtime->fields[last] = std::make_shared<BlockingSearchOutputColumn>(
        runtime->GetChunkColumn(last),
        [&](milvus::OpContext* ctx) {
            ctx->storage_usage.scanned_cold_bytes += 7;
            ctx->storage_usage.scanned_total_bytes += 11;
            last_started.set_value();
        },
        record_cost);
    chunked->TestPublishRuntimeResourceState(std::move(runtime));

    auto plan_bytes = BuildSimpleVectorSearchPlan(vector, /*topk=*/2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    plan->target_entries_ = {first, last};
    SearchResult result;
    AttachSealedRequestLease(result, segment.get());
    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&result)};
    int32_t segment_indices[] = {0, 0};
    int64_t segment_offsets[] = {3, 1};
    auto& middle = ThreadPools::GetExecutor(ThreadPoolPriority::MIDDLE);
    const auto original_middle_size = middle.numThreads();
    middle.setNumThreads(2);
    auto restore_middle =
        folly::makeGuard([&] { middle.setNumThreads(original_middle_size); });
    std::promise<void> release_middle;
    auto middle_released = release_middle.get_future().share();
    std::vector<std::promise<void>> middle_started(2);
    std::vector<folly::SemiFuture<folly::Unit>> middle_tasks;
    auto unblock_middle = folly::makeGuard([&] {
        release_middle.set_value();
        for (auto& task : middle_tasks) {
            std::move(task).get();
        }
    });
    for (auto& started : middle_started) {
        auto ready = started.get_future();
        middle_tasks.emplace_back(
            folly::via(&middle, [started = &started, middle_released] {
                started->set_value();
                middle_released.wait_for(std::chrono::seconds(10));
            }).semi());
        ASSERT_EQ(ready.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
    }
    const auto middle_submitted_before =
        milvus::monitor::internal_storage_pool_task_submitted_total_middle
            .Value();
    auto submitted_before =
        milvus::monitor::
            internal_storage_pool_task_submitted_total_search_fanout.Value();

    CProto c_proto{};
    auto pending = std::async(std::launch::async, [&] {
        return FillOutputFieldsOrdered(
            c_results.data(),
            c_results.size(),
            reinterpret_cast<CSearchPlan>(plan.get()),
            segment_indices,
            segment_offsets,
            2,
            &c_proto,
            nullptr);
    });
    const auto completion = pending.wait_for(std::chrono::seconds(5));
    release_middle.set_value();
    unblock_middle.dismiss();
    for (auto& task : middle_tasks) {
        std::move(task).get();
    }
    auto status = pending.get();
    EXPECT_EQ(completion, std::future_status::ready);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    EXPECT_EQ(milvus::monitor::internal_storage_pool_task_submitted_total_middle
                  .Value(),
              middle_submitted_before);
    EXPECT_TRUE(reads_overlapped.load());
    EXPECT_EQ(result.search_storage_cost_.scanned_remote_bytes,
              expected_remote_bytes.load());
    EXPECT_EQ(result.search_storage_cost_.scanned_total_bytes,
              expected_total_bytes.load());
    EXPECT_EQ(milvus::monitor::
                      internal_storage_pool_task_submitted_total_search_fanout
                          .Value() -
                  submitted_before,
              2);

    milvus::proto::schema::SearchResultData result_data;
    ASSERT_TRUE(
        result_data.ParseFromArray(c_proto.proto_blob, c_proto.proto_size));
    ASSERT_EQ(result_data.fields_data_size(), 2);
    EXPECT_EQ(result_data.fields_data(0).field_id(), first.get());
    EXPECT_EQ(result_data.fields_data(1).field_id(), last.get());
    for (int i = 0; i < 2; ++i) {
        EXPECT_EQ(result_data.fields_data(0).scalars().long_data().data(i),
                  first_values[segment_offsets[i]]);
        EXPECT_EQ(result_data.fields_data(1).scalars().long_data().data(i),
                  last_values[segment_offsets[i]]);
    }
    free(const_cast<void*>(c_proto.proto_blob));
}

// Exercise both ordinary Search output and explicit Arrow/function inputs.
class GrowingSearchOutputFieldsTest : public ::testing::TestWithParam<bool> {
 protected:
    void
    SetUp() override {
        auto* pool = milvus::futures::getSearchFanoutCPUExecutor();
        original_pool_size_ = pool->numThreads();
        pool->setNumThreads(2);
        schema_ = std::make_shared<Schema>();
        pk_ = schema_->AddDebugField("pk", DataType::INT64);
        first_ = schema_->AddDebugField("first", DataType::INT64);
        last_ = schema_->AddDebugField("last", DataType::INT64);
        // Concurrent inserts must be able to update variable-field size stats.
        schema_->AddDebugField("variable", DataType::VARCHAR);
        vector_ = schema_->AddDebugField(
            "vector", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
        schema_->set_primary_field_id(pk_);
        data_.emplace(milvus::segcore::DataGen(schema_, 4, /*seed=*/1));
        segment_ = std::make_unique<InstrumentedGrowingSearchSegment>(schema_);
        InsertBatch(segment_.get(), *data_);
        auto plan_bytes = BuildSimpleVectorSearchPlan(vector_, /*topk=*/3);
        plan_ = milvus::query::CreateSearchPlanByExpr(
            schema_, plan_bytes.data(), plan_bytes.size());
        plan_->target_entries_ = {first_, last_};
        result_.segment_ = segment_.get();
    }

    void
    TearDown() override {
        ResetOutput();
        milvus::futures::getSearchFanoutCPUExecutor()->setNumThreads(
            original_pool_size_);
    }

    static void
    InsertBatch(milvus::segcore::SegmentGrowing* segment,
                const milvus::segcore::GeneratedData& data) {
        const auto rows = data.raw_->num_rows();
        const auto offset = segment->PreInsert(rows);
        segment->Insert(
            offset,
            rows,
            data.row_ids_.data(),
            data.timestamps_.data(),
            std::make_shared<milvus::InsertRecordProto>(*data.raw_));
    }

    void
    ResetOutput() {
        free(const_cast<void*>(proto_.proto_blob));
        proto_ = {};
        if (array_.release != nullptr) {
            array_.release(&array_);
        }
        if (arrow_schema_.release != nullptr) {
            arrow_schema_.release(&arrow_schema_);
        }
    }

    CStatus
    Export(std::vector<CSearchResult> results,
           const std::vector<int32_t>& indices,
           const std::vector<int64_t>& offsets,
           folly::CancellationSource* cancellation = nullptr) {
        ResetOutput();
        if (!GetParam()) {
            return FillOutputFieldsOrdered(
                results.data(),
                results.size(),
                reinterpret_cast<CSearchPlan>(plan_.get()),
                indices.data(),
                offsets.data(),
                offsets.size(),
                &proto_,
                cancellation);
        }
        milvus::proto::cgo::FunctionChainInputPlan input_plan;
        for (auto field_id : plan_->target_entries_) {
            const auto& meta = plan_->schema_->operator[](field_id);
            *input_plan.add_inputs() = ScalarInputProjection(
                field_id, meta.get_data_type(), meta.get_name().get());
        }
        const auto bytes = input_plan_override_.empty()
                               ? input_plan.SerializeAsString()
                               : input_plan_override_;
        return FillFieldsOrderedAsArrowRecordBatchWithInputPlan(
            results.data(),
            results.size(),
            reinterpret_cast<CSearchPlan>(plan_.get()),
            bytes.data(),
            bytes.size(),
            indices.data(),
            offsets.data(),
            offsets.size(),
            &arrow_schema_,
            &array_,
            cancellation);
    }

    CStatus
    Export(folly::CancellationSource* cancellation = nullptr) {
        return Export({&result_}, {0, 0, 0}, offsets_, cancellation);
    }

    void
    ExpectValues(const std::vector<std::vector<int64_t>>& expected) {
        if (GetParam()) {
            auto batch = ImportExportedRecordBatch(&array_, &arrow_schema_);
            ASSERT_TRUE(batch.ok()) << batch.status().ToString();
            ASSERT_EQ((*batch)->num_columns(), expected.size());
            for (size_t i = 0; i < expected.size(); ++i) {
                auto values = std::static_pointer_cast<arrow::Int64Array>(
                    (*batch)->column(i));
                ASSERT_EQ(values->length(), expected[i].size());
                for (size_t j = 0; j < expected[i].size(); ++j) {
                    ASSERT_FALSE(values->IsNull(j));
                    ASSERT_EQ(values->Value(j), expected[i][j]);
                }
            }
        } else {
            milvus::proto::schema::SearchResultData output;
            ASSERT_TRUE(
                output.ParseFromArray(proto_.proto_blob, proto_.proto_size));
            ASSERT_EQ(output.fields_data_size(), expected.size());
            for (size_t i = 0; i < expected.size(); ++i) {
                ASSERT_EQ(output.fields_data(i).field_id(),
                          plan_->target_entries_[i].get());
                const auto& values =
                    output.fields_data(i).scalars().long_data();
                ASSERT_EQ(values.data_size(), expected[i].size());
                for (size_t j = 0; j < expected[i].size(); ++j) {
                    ASSERT_EQ(values.data(j), expected[i][j]);
                }
            }
        }
    }

    int original_pool_size_{1};
    milvus::SchemaPtr schema_;
    FieldId pk_{0}, first_{0}, last_{0}, vector_{0};
    std::optional<milvus::segcore::GeneratedData> data_;
    std::unique_ptr<InstrumentedGrowingSearchSegment> segment_;
    std::unique_ptr<Plan> plan_;
    SearchResult result_;
    const std::vector<int64_t> offsets_{3, 1, 3};
    CProto proto_{};
    ArrowSchema arrow_schema_{};
    ArrowArray array_{};
    std::string input_plan_override_;
};

INSTANTIATE_TEST_SUITE_P(OutputFormats,
                         GrowingSearchOutputFieldsTest,
                         ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& param) {
                             return param.param ? "Arrow" : "Proto";
                         });

TEST_P(GrowingSearchOutputFieldsTest, BothPoolsMakeProgressWithOneWorker) {
    AssertCompletesInChild([&] {
        using namespace milvus;
        using namespace milvus::segcore;

        auto second_data = DataGen(schema_, 4, /*seed=*/2);
        // Distinct Growing objects may share the same logical segment id.
        auto second =
            std::make_unique<InstrumentedGrowingSearchSegment>(schema_);
        InsertBatch(second.get(), second_data);
        auto sealed = CreateSealedWithFieldDataLoaded(schema_, second_data);
        static_cast<ChunkedSegmentSealedImpl*>(sealed.get())
            ->SetUseTakeForOutputForTesting(false);
        auto* pool = milvus::futures::getSearchFanoutCPUExecutor();
        pool->setNumThreads(1);
        auto* search = milvus::futures::getSearchCPUExecutor();
        const auto original_search_size = search->numThreads();
        search->setNumThreads(1);
        auto restore_search = folly::makeGuard(
            [&] { search->setNumThreads(original_search_size); });
        const std::vector<std::vector<SegmentInternalInterface*>> layouts = {
            {segment_.get()},
            {segment_.get(), sealed.get()},
            {segment_.get(), second.get()},
            {segment_.get(), segment_.get()},
        };
        for (const auto& layout : layouts) {
            SCOPED_TRACE(::testing::Message() << "segments=" << layout.size()
                                              << ", last=" << layout.back());
            plan_->target_entries_ = {last_};
            if (layout.size() > 1) {
                plan_->target_entries_.push_back(first_);
            }
            std::vector<SearchResult> results(layout.size());
            std::vector<CSearchResult> c_results;
            for (size_t i = 0; i < layout.size(); ++i) {
                if (layout[i]->type() == SegmentType::Sealed) {
                    AttachSealedRequestLease(results[i], layout[i]);
                } else {
                    results[i].segment_ = layout[i];
                }
                c_results.push_back(&results[i]);
            }
            const std::vector<int64_t> offsets{3, 1, 3, 0};
            std::vector<int32_t> indices;
            std::vector<std::vector<int64_t>> expected(
                plan_->target_entries_.size());
            for (size_t i = 0; i < offsets.size(); ++i) {
                indices.push_back(i % layout.size());
                const auto& data = layout[indices.back()] == segment_.get()
                                       ? *data_
                                       : second_data;
                for (size_t j = 0; j < expected.size(); ++j) {
                    expected[j].push_back(data.get_col<int64_t>(
                        plan_->target_entries_[j])[offsets[i]]);
                }
            }
            const auto fanout_before =
                milvus::monitor::
                    internal_storage_pool_task_submitted_total_search_fanout
                        .Value();
            auto pending = std::async(std::launch::async, [&] {
                return Export(c_results, indices, offsets);
            });
            ASSERT_EQ(pending.wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
            auto status = pending.get();
            ASSERT_EQ(status.error_code, 0) << status.error_msg;
            EXPECT_EQ(
                milvus::monitor::
                        internal_storage_pool_task_submitted_total_search_fanout
                            .Value() -
                    fanout_before,
                plan_->target_entries_.size() == 1
                    ? 0
                    : layout.size() * plan_->target_entries_.size());
            ExpectValues(expected);
        }
    });
}

TEST_P(GrowingSearchOutputFieldsTest, FieldReadsOverlap) {
    std::promise<void> last_started;
    auto last_ready = last_started.get_future();
    std::atomic<bool> overlapped{false};
    milvus::OpContext* contexts[2]{};
    segment_->before_read = [&](FieldId field, milvus::OpContext* ctx) {
        EXPECT_TRUE(folly::getCurrentThreadName().value_or("").starts_with(
            "SEGC_SQ_FAN_"));
        contexts[field.get() == first_.get() ? 0 : 1] = ctx;
        if (field.get() == first_.get()) {
            overlapped = last_ready.wait_for(std::chrono::seconds(5)) ==
                         std::future_status::ready;
        } else {
            last_started.set_value();
        }
    };
    auto status = Export();
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    EXPECT_TRUE(overlapped.load());
    EXPECT_NE(contexts[0], nullptr);
    EXPECT_NE(contexts[1], nullptr);
    EXPECT_NE(contexts[0], contexts[1]);
    std::vector<std::vector<int64_t>> expected;
    for (auto field : plan_->target_entries_) {
        const auto values = data_->get_col<int64_t>(field);
        expected.push_back({values[3], values[1], values[3]});
    }
    ExpectValues(expected);
}

TEST_P(GrowingSearchOutputFieldsTest, FailureDrainsOtherFieldsBeforeReturn) {
    using namespace milvus;
    std::promise<void> first_started, last_failed, release_first;
    auto first_ready = first_started.get_future().share();
    auto failure_ready = last_failed.get_future();
    auto released = release_first.get_future().share();
    std::atomic<bool> first_exited{false};
    segment_->before_read = [&](FieldId field, milvus::OpContext*) {
        if (field.get() == first_.get()) {
            first_started.set_value();
            released.wait_for(std::chrono::seconds(5));
            first_exited = true;
        } else {
            EXPECT_EQ(first_ready.wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
            last_failed.set_value();
            throw SegcoreError(FileReadFailed,
                               "injected growing field failure");
        }
    };
    // Collect the failed future first, with the other field still in flight.
    plan_->target_entries_ = {last_, first_};
    auto pending = std::async(std::launch::async, [&] { return Export(); });
    EXPECT_EQ(failure_ready.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    release_first.set_value();
    auto status = pending.get();
    EXPECT_EQ(status.error_code, FileReadFailed);
    free(const_cast<char*>(status.error_msg));
    EXPECT_TRUE(first_exited.load());
    EXPECT_EQ(proto_.proto_blob, nullptr);
    EXPECT_EQ(array_.release, nullptr);
    EXPECT_EQ(arrow_schema_.release, nullptr);
}

TEST_P(GrowingSearchOutputFieldsTest,
       CancellationDrainsRunningFieldsBeforeReturn) {
    using namespace milvus;
    std::promise<void> first_started, last_started, release;
    auto first_ready = first_started.get_future();
    auto last_ready = last_started.get_future();
    auto released = release.get_future().share();
    std::atomic<int> exited{0};
    segment_->before_read = [&](FieldId field, milvus::OpContext* ctx) {
        (field.get() == first_.get() ? first_started : last_started)
            .set_value();
        released.wait_for(std::chrono::seconds(5));
        ++exited;
        segcore::CheckCancellation(ctx, segment_->get_segment_id(), "field");
    };
    folly::CancellationSource cancellation;
    auto pending =
        std::async(std::launch::async, [&] { return Export(&cancellation); });
    EXPECT_EQ(first_ready.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(last_ready.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    cancellation.requestCancellation();
    EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    release.set_value();
    auto status = pending.get();
    EXPECT_EQ(status.error_code, FollyCancel);
    free(const_cast<char*>(status.error_msg));
    EXPECT_EQ(exited.load(), 2);
    EXPECT_EQ(proto_.proto_blob, nullptr);
    EXPECT_EQ(array_.release, nullptr);
    EXPECT_EQ(arrow_schema_.release, nullptr);
}

TEST_P(GrowingSearchOutputFieldsTest, FieldReadsOverlapInsert) {
    using namespace milvus;
    using namespace milvus::segcore;
    std::promise<void> readers_started, writer_started;
    auto readers_ready = readers_started.get_future();
    auto writer_ready = writer_started.get_future().share();
    std::atomic<int> readers{0}, read_batches{0};
    std::atomic<bool> writer_done{false};
    std::map<FieldId, std::string> expected;
    for (auto field : plan_->target_entries_) {
        expected[field] =
            segment_
                ->SegmentGrowingImpl::bulk_subscript(
                    nullptr, field, offsets_.data(), offsets_.size())
                ->SerializeAsString();
    }
    segment_->before_read = [&](FieldId field, milvus::OpContext* ctx) {
        if (++readers == 2) {
            readers_started.set_value();
        }
        EXPECT_EQ(writer_ready.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        do {
            auto value = segment_->SegmentGrowingImpl::bulk_subscript(
                ctx, field, offsets_.data(), offsets_.size());
            EXPECT_EQ(value->SerializeAsString(), expected.at(field));
            ++read_batches;
            std::this_thread::yield();
        } while (!writer_done && std::chrono::steady_clock::now() < deadline);
        EXPECT_TRUE(writer_done.load());
    };
    auto writer = std::async(std::launch::async, [&] {
        auto finished = folly::makeGuard([&] { writer_done = true; });
        EXPECT_EQ(readers_ready.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        writer_started.set_value();
        for (int i = 0; i < 4; ++i) {
            InsertBatch(segment_.get(), *data_);
            std::this_thread::yield();
        }
    });
    auto status = Export();
    writer.get();
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    EXPECT_EQ(readers.load(), 2);
    EXPECT_GT(read_batches.load(), 0);
    EXPECT_EQ(segment_->get_row_count(), 4 * 5);
    std::vector<std::vector<int64_t>> values;
    for (auto field : plan_->target_entries_) {
        const auto data = data_->get_col<int64_t>(field);
        values.push_back({data[3], data[1], data[3]});
    }
    ExpectValues(values);
}

TEST_P(GrowingSearchOutputFieldsTest,
       DynamicAndMissingFieldsPreserveSemantics) {
    using namespace milvus;
    using namespace milvus::segcore;
    auto data_schema = std::make_shared<Schema>(*schema_);
    auto dynamic = data_schema->AddDebugField("$meta", DataType::JSON);
    data_schema->set_dynamic_field_id(dynamic);
    auto data = DataGen(data_schema, 4);
    for (auto& field : *data.raw_->mutable_fields_data()) {
        if (field.field_id() == dynamic.get()) {
            for (auto& json : *field.mutable_scalars()
                                   ->mutable_json_data()
                                   ->mutable_data()) {
                json = R"({"keep":42,"drop":99})";
            }
        }
    }
    segment_ = std::make_unique<InstrumentedGrowingSearchSegment>(data_schema);
    InsertBatch(segment_.get(), data);
    result_.segment_ = segment_.get();
    auto evolved = std::make_shared<Schema>(*data_schema);
    DefaultValueType default_value;
    default_value.set_long_data(123);
    const auto added = evolved->AddDebugFieldWithDefaultValue(
        "added", DataType::INT64, default_value);
    auto bytes = BuildSimpleVectorSearchPlan(vector_, /*topk=*/3);
    plan_ = milvus::query::CreateSearchPlanByExpr(
        evolved, bytes.data(), bytes.size());
    plan_->target_entries_ = {dynamic, added};
    plan_->target_dynamic_fields_ = {"drop"};
    // Arrow needs the full JSON root, not ordinary Search's "drop" extraction.
    input_plan_override_ = SerializeInputPlan(
        {JSONInputProjection(dynamic, DataType::INT64, "keep", {"keep"}),
         ScalarInputProjection(added, DataType::INT64, "added")});
    auto status = Export();
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    if (GetParam()) {
        ExpectValues({{42, 42, 42}, {123, 123, 123}});
    } else {
        proto::schema::SearchResultData output;
        ASSERT_TRUE(
            output.ParseFromArray(proto_.proto_blob, proto_.proto_size));
        ASSERT_EQ(output.fields_data_size(), 2);
        const auto& json = output.fields_data(0).scalars().json_data();
        const auto& defaults = output.fields_data(1).scalars().long_data();
        ASSERT_EQ(json.data_size(), offsets_.size());
        ASSERT_EQ(defaults.data_size(), offsets_.size());
        for (size_t i = 0; i < offsets_.size(); ++i) {
            EXPECT_EQ(json.data(i), R"({"drop":99})");
            EXPECT_EQ(defaults.data(i), 123);
        }
    }
}

TEST(SearchResultExport,
     FillOutputFieldsOrdered_SegmentFailureDrainsOtherSegments) {
    AssertCompletesInChild([&] {
        using namespace milvus;
        using namespace milvus::segcore;

        auto* pool = milvus::futures::getSearchFanoutCPUExecutor();
        auto original_pool_size = pool->numThreads();
        if (original_pool_size < 2) {
            pool->setNumThreads(2);
        }
        auto restore_pool =
            folly::makeGuard([&] { pool->setNumThreads(original_pool_size); });
        auto* search = milvus::futures::getSearchCPUExecutor();
        const auto original_search_size = search->numThreads();
        search->setNumThreads(2);
        auto restore_search = folly::makeGuard(
            [&] { search->setNumThreads(original_search_size); });

        auto schema = std::make_shared<Schema>();
        auto pk = schema->AddDebugField("pk", DataType::INT64);
        auto field = schema->AddDebugField("value", DataType::INT64);
        auto vector = schema->AddDebugField(
            "vector", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
        schema->set_primary_field_id(pk);
        auto data = DataGen(schema, 4, /*seed=*/1);
        auto failed_segment = CreateSealedWithFieldDataLoaded(schema, data);
        auto blocked_segment = CreateSealedWithFieldDataLoaded(schema, data);
        auto* failed =
            dynamic_cast<ChunkedSegmentSealedImpl*>(failed_segment.get());
        auto* blocked =
            dynamic_cast<ChunkedSegmentSealedImpl*>(blocked_segment.get());
        ASSERT_NE(failed, nullptr);
        ASSERT_NE(blocked, nullptr);
        failed->SetUseTakeForOutputForTesting(false);
        blocked->SetUseTakeForOutputForTesting(false);

        std::promise<void> blocked_started, segment_failed, release_blocked;
        auto blocked_ready = blocked_started.get_future().share();
        auto failure_ready = segment_failed.get_future();
        auto released = release_blocked.get_future().share();
        std::atomic<bool> blocked_exited{false};
        auto failed_runtime = failed->TestCloneMutableRuntimeResourceState();
        failed_runtime->fields[field] =
            std::make_shared<BlockingSearchOutputColumn>(
                failed_runtime->GetChunkColumn(field), [&](milvus::OpContext*) {
                    EXPECT_EQ(blocked_ready.wait_for(std::chrono::seconds(5)),
                              std::future_status::ready);
                    segment_failed.set_value();
                    throw SegcoreError(ErrorCode::FileReadFailed,
                                       "injected search segment failure");
                });
        failed->TestPublishRuntimeResourceState(std::move(failed_runtime));
        auto blocked_runtime = blocked->TestCloneMutableRuntimeResourceState();
        blocked_runtime->fields[field] =
            std::make_shared<BlockingSearchOutputColumn>(
                blocked_runtime->GetChunkColumn(field),
                [&](milvus::OpContext*) {
                    blocked_started.set_value();
                    EXPECT_EQ(released.wait_for(std::chrono::seconds(5)),
                              std::future_status::ready);
                    blocked_exited = true;
                });
        blocked->TestPublishRuntimeResourceState(std::move(blocked_runtime));

        auto plan_bytes = BuildSimpleVectorSearchPlan(vector, /*topk=*/2);
        auto plan = milvus::query::CreateSearchPlanByExpr(
            schema, plan_bytes.data(), plan_bytes.size());
        plan->target_entries_ = {field};
        SearchResult failed_result, blocked_result;
        AttachSealedRequestLease(failed_result, failed_segment.get());
        AttachSealedRequestLease(blocked_result, blocked_segment.get());
        CSearchResult c_results[] = {&failed_result, &blocked_result};
        int32_t segment_indices[] = {0, 1};
        int64_t segment_offsets[] = {1, 2};
        CProto c_proto{};
        auto pending = std::async(std::launch::async, [&] {
            return FillOutputFieldsOrdered(
                c_results,
                2,
                reinterpret_cast<CSearchPlan>(plan.get()),
                segment_indices,
                segment_offsets,
                2,
                &c_proto,
                nullptr);
        });
        EXPECT_EQ(failure_ready.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(50)),
                  std::future_status::timeout);
        EXPECT_FALSE(blocked_exited.load());
        release_blocked.set_value();
        auto status = pending.get();
        EXPECT_EQ(status.error_code, ErrorCode::FileReadFailed);
        EXPECT_TRUE(blocked_exited.load());
        EXPECT_EQ(c_proto.proto_blob, nullptr);
        if (status.error_code != 0 && status.error_msg != nullptr) {
            free(const_cast<char*>(status.error_msg));
        }
    });
}

TEST(SearchResultExport,
     FillOutputFieldsOrdered_CancellationDrainsRunningFields) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto* pool = milvus::futures::getSearchFanoutCPUExecutor();
    auto original_pool_size = pool->numThreads();
    if (original_pool_size < 2) {
        pool->setNumThreads(2);
    }
    auto restore_pool =
        folly::makeGuard([&] { pool->setNumThreads(original_pool_size); });

    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto first = schema->AddDebugField("first", DataType::INT64);
    auto last = schema->AddDebugField("last", DataType::INT64);
    auto vector = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    schema->set_primary_field_id(pk);
    auto data = DataGen(schema, 4, /*seed=*/1);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto* chunked = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(chunked, nullptr);
    chunked->SetUseTakeForOutputForTesting(false);

    std::promise<void> first_started;
    auto first_ready = first_started.get_future();
    std::promise<void> last_started;
    auto last_ready = last_started.get_future();
    std::promise<void> release;
    auto released = release.get_future().share();
    std::atomic<int> exited{0};
    auto before_read = [&](std::promise<void>& started,
                           milvus::OpContext* ctx) {
        started.set_value();
        released.wait_for(std::chrono::seconds(5));
        ++exited;
        CheckCancellation(ctx, segment->get_segment_id(), "search field");
    };
    auto runtime = chunked->TestCloneMutableRuntimeResourceState();
    runtime->fields[first] = std::make_shared<BlockingSearchOutputColumn>(
        runtime->GetChunkColumn(first),
        [&](milvus::OpContext* ctx) { before_read(first_started, ctx); });
    runtime->fields[last] = std::make_shared<BlockingSearchOutputColumn>(
        runtime->GetChunkColumn(last),
        [&](milvus::OpContext* ctx) { before_read(last_started, ctx); });
    chunked->TestPublishRuntimeResourceState(std::move(runtime));

    auto plan_bytes = BuildSimpleVectorSearchPlan(vector, /*topk=*/2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    plan->target_entries_ = {first, last};
    SearchResult result;
    AttachSealedRequestLease(result, segment.get());
    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&result)};
    int32_t segment_indices[] = {0};
    int64_t segment_offsets[] = {1};
    folly::CancellationSource source;
    CProto c_proto{};
    auto pending = std::async(std::launch::async, [&] {
        return FillOutputFieldsOrdered(
            c_results.data(),
            c_results.size(),
            reinterpret_cast<CSearchPlan>(plan.get()),
            segment_indices,
            segment_offsets,
            1,
            &c_proto,
            &source);
    });
    EXPECT_EQ(first_ready.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(last_ready.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    source.requestCancellation();
    EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    release.set_value();
    auto status = pending.get();
    EXPECT_EQ(status.error_code, ErrorCode::FollyCancel);
    EXPECT_EQ(exited.load(), 2);
    EXPECT_EQ(c_proto.proto_blob, nullptr);
    if (status.error_msg != nullptr) {
        free(const_cast<char*>(status.error_msg));
    }
}

TEST(SearchResultExport, FillOutputFieldsOrdered_Basic) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto output_fid = schema->AddDebugField("output_i64", DataType::INT64);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);

    auto raw_data = DataGen(schema, 4, /*seed=*/1);
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    plan->target_entries_.push_back(pk_fid);
    plan->target_entries_.push_back(output_fid);
    EXPECT_TRUE(HasTargetEntries(reinterpret_cast<CSearchPlan>(plan.get())));

    SearchResult sr;
    AttachSealedRequestLease(sr, segment.get());

    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&sr)};
    int32_t seg_indices[] = {0, 0};
    int64_t seg_offsets[] = {0, 1};

    CProto c_proto{};
    auto status =
        FillOutputFieldsOrdered(c_results.data(),
                                c_results.size(),
                                reinterpret_cast<CSearchPlan>(plan.get()),
                                seg_indices,
                                seg_offsets,
                                /*total_rows=*/2,
                                &c_proto,
                                nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    ASSERT_GT(c_proto.proto_size, 0);
    milvus::proto::schema::SearchResultData result_data;
    ASSERT_TRUE(
        result_data.ParseFromArray(c_proto.proto_blob, c_proto.proto_size));
    ASSERT_EQ(result_data.fields_data_size(), 2);
    EXPECT_EQ(result_data.fields_data(0).field_id(), pk_fid.get());
    EXPECT_EQ(result_data.fields_data(0).scalars().long_data().data_size(), 2);
    EXPECT_EQ(result_data.fields_data(1).field_id(), output_fid.get());
    EXPECT_EQ(result_data.fields_data(1).scalars().long_data().data_size(), 2);

    free(const_cast<void*>(c_proto.proto_blob));
}

// The export fill must produce identical output whether the SearchResult
// carries the request-pinned read snapshot (snapshot-backed bulk_subscript /
// temp_result threading) or the per-call fallback. Guards the two export-path
// pinned branches that AttachSealedRequestLease(..., true) now exercises.
TEST(SearchResultExport, FillOutputFieldsOrderedPinnedMatchesUnpinned) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto output_fid = schema->AddDebugField("output_i64", DataType::INT64);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);

    auto raw_data = DataGen(schema, 4, /*seed=*/1);
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    plan->target_entries_.push_back(pk_fid);
    plan->target_entries_.push_back(output_fid);

    SearchResult pinned_sr;
    AttachSealedRequestLease(pinned_sr, segment.get(), /*pin_snapshot=*/true);
    ASSERT_NE(pinned_sr.read_snapshot_, nullptr);
    ASSERT_NE(
        ChunkedSegmentSealedImpl::ToPublishedState(pinned_sr.read_snapshot_),
        nullptr);
    SearchResult unpinned_sr;
    AttachSealedRequestLease(
        unpinned_sr, segment.get(), /*pin_snapshot=*/false);
    ASSERT_EQ(unpinned_sr.read_snapshot_, nullptr);

    std::vector<CSearchResult> pinned_results = {
        reinterpret_cast<CSearchResult>(&pinned_sr)};
    std::vector<CSearchResult> unpinned_results = {
        reinterpret_cast<CSearchResult>(&unpinned_sr)};
    int32_t seg_indices[] = {0, 0};
    int64_t seg_offsets[] = {0, 1};

    CProto pinned_proto{};
    auto status =
        FillOutputFieldsOrdered(pinned_results.data(),
                                pinned_results.size(),
                                reinterpret_cast<CSearchPlan>(plan.get()),
                                seg_indices,
                                seg_offsets,
                                /*total_rows=*/2,
                                &pinned_proto,
                                nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;

    CProto unpinned_proto{};
    status = FillOutputFieldsOrdered(unpinned_results.data(),
                                     unpinned_results.size(),
                                     reinterpret_cast<CSearchPlan>(plan.get()),
                                     seg_indices,
                                     seg_offsets,
                                     /*total_rows=*/2,
                                     &unpinned_proto,
                                     nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;

    ASSERT_GT(pinned_proto.proto_size, 0);
    ASSERT_EQ(pinned_proto.proto_size, unpinned_proto.proto_size);
    EXPECT_EQ(std::string(static_cast<const char*>(pinned_proto.proto_blob),
                          pinned_proto.proto_size),
              std::string(static_cast<const char*>(unpinned_proto.proto_blob),
                          unpinned_proto.proto_size));

    free(const_cast<void*>(pinned_proto.proto_blob));
    free(const_cast<void*>(unpinned_proto.proto_blob));
}

TEST(SearchResultExport,
     FillOutputFieldsOrdered_WritesRowValidityToBothLocations) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto nullable_fid =
        schema->AddDebugField("nullable_i64", DataType::INT64, true);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);

    auto raw_data = DataGen(schema, 100, /*seed=*/1);
    auto raw_valid = raw_data.get_col_valid(nullable_fid);
    // Pick one null and one valid row so a swapped or constant mask fails.
    ASSERT_FALSE(raw_valid[99]);
    ASSERT_TRUE(raw_valid[0]);
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    plan->target_entries_.push_back(nullable_fid);

    SearchResult sr;
    AttachSealedRequestLease(sr, segment.get());
    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&sr)};
    int32_t seg_indices[] = {0, 0};
    int64_t seg_offsets[] = {0, 99};

    CProto c_proto{};
    auto status =
        FillOutputFieldsOrdered(c_results.data(),
                                c_results.size(),
                                reinterpret_cast<CSearchPlan>(plan.get()),
                                seg_indices,
                                seg_offsets,
                                /*total_rows=*/2,
                                &c_proto,
                                nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    milvus::proto::schema::SearchResultData result_data;
    ASSERT_TRUE(
        result_data.ParseFromArray(c_proto.proto_blob, c_proto.proto_size));
    free(const_cast<void*>(c_proto.proto_blob));

    ASSERT_EQ(result_data.fields_data_size(), 1);
    const auto& field_data = result_data.fields_data(0);
    ASSERT_EQ(field_data.scalars().valid_data_size(), 2);
    ASSERT_EQ(field_data.valid_data_size(), 2);
    EXPECT_TRUE(field_data.valid_data(0));
    EXPECT_FALSE(field_data.valid_data(1));
    EXPECT_TRUE(field_data.scalars().valid_data(0));
    EXPECT_FALSE(field_data.scalars().valid_data(1));
}

TEST(SearchResultExport,
     FillOutputFieldsOrdered_CancellationReturnsFollyCancel) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto output_fid = schema->AddDebugField("output_i64", DataType::INT64);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto raw_data = DataGen(schema, 1, /*seed=*/1);
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/1);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    plan->target_entries_.push_back(output_fid);
    SearchResult result;
    AttachSealedRequestLease(result, segment.get());
    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&result)};
    int32_t segment_indices[] = {0};
    int64_t segment_offsets[] = {0};
    folly::CancellationSource cancellation_source;
    cancellation_source.requestCancellation();
    CProto c_proto{};
    auto status =
        FillOutputFieldsOrdered(c_results.data(),
                                c_results.size(),
                                reinterpret_cast<CSearchPlan>(plan.get()),
                                segment_indices,
                                segment_offsets,
                                /*total_rows=*/1,
                                &c_proto,
                                &cancellation_source);
    EXPECT_EQ(status.error_code, milvus::FollyCancel) << status.error_msg;
    EXPECT_EQ(c_proto.proto_blob, nullptr);
    EXPECT_EQ(c_proto.proto_size, 0);
    ASSERT_NE(status.error_msg, nullptr);
    free(const_cast<char*>(status.error_msg));
}

TEST(SearchResultExport, HasTargetEntries) {
    using namespace milvus;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);

    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    EXPECT_FALSE(HasTargetEntries(reinterpret_cast<CSearchPlan>(plan.get())));

    plan->target_entries_.push_back(pk_fid);
    EXPECT_TRUE(HasTargetEntries(reinterpret_cast<CSearchPlan>(plan.get())));
}

TEST(SearchResultExport,
     FillOutputFieldsOrdered_EmptyArrayOutputsPreserveElementType) {
    using namespace milvus;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto scalar_fid = schema->AddDebugField("scalar_i64", DataType::INT64);
    auto array_fid =
        schema->AddDebugArrayField("array_i64", DataType::INT64, false);
    auto vector_array_fid = schema->AddDebugVectorArrayField(
        "array_float_vector", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);

    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, /*topk=*/2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    plan->target_entries_.push_back(pk_fid);
    plan->target_entries_.push_back(scalar_fid);
    plan->target_entries_.push_back(vec_fid);
    plan->target_entries_.push_back(array_fid);
    plan->target_entries_.push_back(vector_array_fid);

    CProto c_proto{};
    auto status =
        FillOutputFieldsOrdered(nullptr,
                                0,
                                reinterpret_cast<CSearchPlan>(plan.get()),
                                nullptr,
                                nullptr,
                                /*total_rows=*/0,
                                &c_proto,
                                nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;

    ASSERT_GT(c_proto.proto_size, 0);
    milvus::proto::schema::SearchResultData result_data;
    ASSERT_TRUE(
        result_data.ParseFromArray(c_proto.proto_blob, c_proto.proto_size));
    ASSERT_EQ(result_data.fields_data_size(), 5);

    const auto& pk_field = result_data.fields_data(0);
    EXPECT_EQ(pk_field.field_id(), pk_fid.get());
    EXPECT_EQ(pk_field.type(), milvus::proto::schema::DataType::Int64);
    EXPECT_TRUE(pk_field.has_scalars());
    EXPECT_TRUE(pk_field.scalars().has_long_data());

    const auto& scalar_field = result_data.fields_data(1);
    EXPECT_EQ(scalar_field.field_id(), scalar_fid.get());
    EXPECT_EQ(scalar_field.type(), milvus::proto::schema::DataType::Int64);
    EXPECT_TRUE(scalar_field.has_scalars());
    EXPECT_TRUE(scalar_field.scalars().has_long_data());

    const auto& vector_field = result_data.fields_data(2);
    EXPECT_EQ(vector_field.field_id(), vec_fid.get());
    EXPECT_EQ(vector_field.type(),
              milvus::proto::schema::DataType::FloatVector);
    EXPECT_TRUE(vector_field.has_vectors());
    EXPECT_TRUE(vector_field.vectors().has_float_vector());

    const auto& array_field = result_data.fields_data(3);
    EXPECT_EQ(array_field.field_id(), array_fid.get());
    EXPECT_EQ(array_field.type(), milvus::proto::schema::DataType::Array);
    EXPECT_TRUE(array_field.has_scalars());
    EXPECT_TRUE(array_field.scalars().has_array_data());
    EXPECT_EQ(array_field.scalars().array_data().element_type(),
              milvus::proto::schema::DataType::Int64);

    const auto& vector_array_field = result_data.fields_data(4);
    EXPECT_EQ(vector_array_field.field_id(), vector_array_fid.get());
    EXPECT_EQ(vector_array_field.type(),
              milvus::proto::schema::DataType::ArrayOfVector);
    EXPECT_TRUE(vector_array_field.has_vectors());
    EXPECT_TRUE(vector_array_field.vectors().has_vector_array());
    EXPECT_EQ(vector_array_field.vectors().vector_array().element_type(),
              milvus::proto::schema::DataType::FloatVector);

    free(const_cast<void*>(c_proto.proto_blob));
}

// ---------------------------------------------------------------------------
// PrepareSearchResultsForExport — CGO entry for the pre-export reduce phase
// (filter invalid rows + optional Global Refine truncate/refine + fill PKs).
// Exercised end-to-end via real segment construction from DataGen.
// ---------------------------------------------------------------------------

TEST(SearchResultExport, PrepareSearchResultsForExport_NumSegmentsZero) {
    // Must assert when num_segments <= 0. No segment pointers accessed so this
    // is safe without any fixture; verifies the guard clause directly.
    int64_t slice_nqs[] = {1};
    int64_t slice_topks[] = {10};
    CTraceContext trace{0, 0, 0};
    int64_t all_search_count = 0;
    auto status = PrepareSearchResultsForExport(trace,
                                                nullptr,
                                                nullptr,
                                                nullptr,
                                                /*num_segments=*/0,
                                                slice_nqs,
                                                /*num_slices=*/1,
                                                slice_topks,
                                                &all_search_count,
                                                nullptr);
    EXPECT_NE(status.error_code, 0);
    free(const_cast<char*>(status.error_msg));
}

TEST(SearchResultExport,
     PrepareSearchResultsForExport_CancellationReturnsFollyCancel) {
    int64_t slice_nqs[] = {1};
    int64_t slice_topks[] = {1};
    CTraceContext trace{0, 0, 0};
    int64_t all_search_count = 0;
    folly::CancellationSource cancellation_source;
    cancellation_source.requestCancellation();
    CSearchResult c_result = nullptr;
    auto status = PrepareSearchResultsForExport(trace,
                                                nullptr,
                                                nullptr,
                                                &c_result,
                                                /*num_segments=*/1,
                                                slice_nqs,
                                                /*num_slices=*/1,
                                                slice_topks,
                                                &all_search_count,
                                                &cancellation_source);
    EXPECT_EQ(status.error_code, milvus::FollyCancel);
    EXPECT_EQ(all_search_count, 0);
    ASSERT_NE(status.error_msg, nullptr);
    free(const_cast<char*>(status.error_msg));
}

// Helper: build a plan proto for a simple vector ANN search with no filter,
// no group_by, no global_refine. Returns the serialized plan bytes.
static std::string
BuildSimpleVectorSearchPlan(milvus::FieldId vec_fid, int topk) {
    namespace planpb = milvus::proto::plan;
    planpb::PlanNode plan_node;
    auto* vanns = plan_node.mutable_vector_anns();
    vanns->set_vector_type(planpb::VectorType::FloatVector);
    vanns->set_field_id(vec_fid.get());
    vanns->set_placeholder_tag("$0");
    auto* query_info = vanns->mutable_query_info();
    query_info->set_topk(topk);
    query_info->set_metric_type("L2");
    query_info->set_search_params("{\"ef\": 16}");
    query_info->set_round_decimal(-1);
    return plan_node.SerializeAsString();
}

static void
CheckPrepareFillsPrimaryKeys(bool split) {
    using namespace milvus;
    using namespace milvus::segcore;

    // 1. Schema: int64 PK + float vector.
    int dim = 16;
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);

    // 2. Build 2 sealed segments with raw data; HNSW not needed since we only
    //    exercise the reduce (post-search) path — we will craft SearchResults
    //    manually to avoid running segment search.
    size_t N = 20;
    auto raw_data_a = DataGen(schema, N, /*seed=*/1);
    auto raw_data_b = DataGen(schema, N, /*seed=*/2);
    auto seg_a = CreateSealedWithFieldDataLoaded(schema, raw_data_a);
    auto seg_b = CreateSealedWithFieldDataLoaded(schema, raw_data_b);

    // 3. Build a minimal plan (no filter, no global_refine).
    int topk = 3;
    auto plan_bytes = BuildSimpleVectorSearchPlan(vec_fid, topk);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    // 4. Build placeholder group (single query vector) — unused for this
    //    non-refine path but required by the CGO signature.
    auto ph_group_raw = CreatePlaceholderGroup(1, dim, 1024);
    auto ph_group = milvus::query::ParsePlaceholderGroup(
        plan.get(), ph_group_raw.SerializeAsString());

    // 5. Craft SearchResults manually. 3 valid offsets + 1 invalid = checks
    //    FilterInvalidSearchResult drops the INVALID_SEG_OFFSET.
    SearchResult sr_a;
    sr_a.total_nq_ = 1;
    sr_a.unity_topK_ = 3;
    sr_a.total_data_cnt_ = N;
    AttachSealedRequestLease(sr_a, seg_a.get());
    sr_a.seg_offsets_ = {0, INVALID_SEG_OFFSET, 5};
    sr_a.distances_ = {1.0f, 2.0f, 3.0f};

    SearchResult sr_b;
    sr_b.total_nq_ = 1;
    sr_b.unity_topK_ = 3;
    sr_b.total_data_cnt_ = N;
    AttachSealedRequestLease(sr_b, seg_b.get());
    sr_b.seg_offsets_ = {1, 7, 10};
    sr_b.distances_ = {1.5f, 2.5f, 3.5f};

    SearchResult sr_no_hit;
    sr_no_hit.total_nq_ = 1;
    sr_no_hit.unity_topK_ = 3;
    sr_no_hit.total_data_cnt_ = N;
    AttachSealedRequestLease(sr_no_hit, seg_b.get());
    sr_no_hit.seg_offsets_ = {
        INVALID_SEG_OFFSET, INVALID_SEG_OFFSET, INVALID_SEG_OFFSET};
    sr_no_hit.distances_ = {4.0f, 5.0f, 6.0f};

    std::vector<CSearchResult> c_results = {
        reinterpret_cast<CSearchResult>(&sr_a),
        reinterpret_cast<CSearchResult>(&sr_b),
        reinterpret_cast<CSearchResult>(&sr_no_hit)};
    int64_t slice_nqs[] = {1};
    int64_t slice_topks[] = {topk};
    CTraceContext trace{0, 0, 0};

    // 6. Run prep.
    int64_t all_search_count = 0;
    auto c_plan = reinterpret_cast<CSearchPlan>(plan.get());
    auto c_group = reinterpret_cast<CPlaceholderGroup>(ph_group.get());
    if (split) {
        auto status = PrepareSearchResultsPhase(trace,
                                                c_plan,
                                                c_group,
                                                c_results.data(),
                                                c_results.size(),
                                                slice_nqs,
                                                1,
                                                slice_topks,
                                                &all_search_count,
                                                nullptr,
                                                SearchSelectRefineCandidates);
        ASSERT_EQ(status.error_code, 0) << status.error_msg;
        EXPECT_TRUE(sr_a.primary_keys_.empty());
        for (auto& result : c_results) {
            status = PrepareSearchResultsPhase(trace,
                                               c_plan,
                                               c_group,
                                               &result,
                                               1,
                                               slice_nqs,
                                               1,
                                               slice_topks,
                                               nullptr,
                                               nullptr,
                                               SearchFinishRefineSegment);
            ASSERT_EQ(status.error_code, 0) << status.error_msg;
        }
    } else {
        auto status = PrepareSearchResultsForExport(trace,
                                                    c_plan,
                                                    c_group,
                                                    c_results.data(),
                                                    c_results.size(),
                                                    slice_nqs,
                                                    1,
                                                    slice_topks,
                                                    &all_search_count,
                                                    nullptr);
        ASSERT_EQ(status.error_code, 0) << status.error_msg;
    }
    EXPECT_EQ(all_search_count, sr_a.total_data_cnt_ + sr_b.total_data_cnt_);

    // 7. Assertions on the mutated SearchResults:
    //    - Invalid row dropped from sr_a (3 → 2 rows).
    EXPECT_EQ(sr_a.seg_offsets_.size(), 2u);
    EXPECT_EQ(sr_a.distances_.size(), 2u);
    EXPECT_EQ(sr_a.seg_offsets_[0], 0);
    EXPECT_EQ(sr_a.seg_offsets_[1], 5);

    //    - sr_b unchanged (3 → 3 rows).
    EXPECT_EQ(sr_b.seg_offsets_.size(), 3u);

    //    - Primary keys filled. The int64 PKs are data-generated per row;
    //      we just verify the vector is populated to the correct length.
    EXPECT_EQ(sr_a.primary_keys_.size(), 2u);
    EXPECT_EQ(sr_b.primary_keys_.size(), 3u);
    EXPECT_EQ(sr_a.pk_type_, DataType::INT64);
    EXPECT_EQ(sr_b.pk_type_, DataType::INT64);

    //    - topk_per_nq_prefix_sum_ rebuilt: sr_a has 2 rows in NQ 0,
    //      sr_b has 3 rows in NQ 0.
    ASSERT_EQ(sr_a.topk_per_nq_prefix_sum_.size(), 2u);
    EXPECT_EQ(sr_a.topk_per_nq_prefix_sum_[0], 0);
    EXPECT_EQ(sr_a.topk_per_nq_prefix_sum_[1], 2);
    ASSERT_EQ(sr_b.topk_per_nq_prefix_sum_.size(), 2u);
    EXPECT_EQ(sr_b.topk_per_nq_prefix_sum_[0], 0);
    EXPECT_EQ(sr_b.topk_per_nq_prefix_sum_[1], 3);
}

TEST(SearchResultExport, PrepareSearchResultsForExport_FillsPrimaryKeys) {
    CheckPrepareFillsPrimaryKeys(false);
}

TEST(SearchResultExport, SplitPrepare_FillsPrimaryKeysOnEachSegment) {
    CheckPrepareFillsPrimaryKeys(true);
}

// ---------------------------------------------------------------------------
// Global Refine — synthetic-data tests
//
// These tests drive ReduceHelper's refine-related private methods directly on
// hand-crafted SearchResult objects, so they exercise the merge/truncate
// logic without needing real sealed segments. The per-segment
// IsSearchResultRefineEnabled check is overridden via a test subclass so
// tests can force refine-capability on/off independently of the underlying
// knowhere index.
//
// Migrated from PR milvus-io/milvus#48895 (reduce_c_test.cpp, which was
// removed when the Go reduce pipeline replaced the C++ reduce-and-fill path in
// commit 52a5083ded).
// ---------------------------------------------------------------------------

namespace {

// Test subclass that exposes protected ReduceHelper methods and allows
// overriding IsSearchResultRefineEnabled per SearchResult or globally.
class TestReduceHelper : public ReduceHelper {
 public:
    using ReduceHelper::ApplyRefinedOrderForOneNQ;
    using ReduceHelper::CanUseGlobalRefine;
    using ReduceHelper::IsSearchResultRefineEnabled;
    using ReduceHelper::ReduceHelper;

    void
    TruncateForTest() {
        TruncateToRefineTopk();
    }

    bool
    CanUseGlobalRefineForTest() const {
        return CanUseGlobalRefine();
    }

    void
    RefineDistancesForTest() {
        RefineDistances();
    }

    void
    SetSearchResultRefineEnabledForTest(bool enabled) {
        search_result_refine_enabled_for_test_ = enabled;
    }

    void
    SetSearchResultRefineEnabledForTest(SearchResult* search_result,
                                        bool enabled) {
        search_result_refine_enabled_by_result_for_test_[search_result] =
            enabled;
    }

 protected:
    bool
    IsSearchResultRefineEnabled(SearchResult* search_result) const override {
        auto it = search_result_refine_enabled_by_result_for_test_.find(
            search_result);
        if (it != search_result_refine_enabled_by_result_for_test_.end()) {
            return it->second;
        }
        if (search_result_refine_enabled_for_test_.has_value()) {
            return search_result_refine_enabled_for_test_.value();
        }
        return ReduceHelper::IsSearchResultRefineEnabled(search_result);
    }

 private:
    std::optional<bool> search_result_refine_enabled_for_test_;
    std::unordered_map<SearchResult*, bool>
        search_result_refine_enabled_by_result_for_test_;
};

}  // namespace

// TruncateToRefineTopk: with refine_topk_ratio=0.5, topk=2, both segments
// lacking an explicit ef/search range → refine_topk =
// ceil(0.5 * max(slice_topk=2, search_range=0)) = 1. k-way merge across
// segments keeps only the single best (0.95 in seg0); seg1 loses all of its
// candidates.
TEST(SearchResultExport, GlobalRefineTruncate_MergesBeforeSegmentPruning) {
    auto schema = std::make_shared<Schema>();
    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();
    plan.plan_node_->search_info_.refine_topk_ratio_ = 0.5;

    SearchResult seg0;
    seg0.total_nq_ = 1;
    seg0.unity_topK_ = 2;
    seg0.distances_ = {0.95f, 0.94f};
    seg0.seg_offsets_ = {100, 101};
    seg0.topk_per_nq_prefix_sum_ = {0, 2};

    SearchResult seg1;
    seg1.total_nq_ = 1;
    seg1.unity_topK_ = 2;
    seg1.distances_ = {0.93f, 0.92f};
    seg1.seg_offsets_ = {200, 201};
    seg1.topk_per_nq_prefix_sum_ = {0, 2};

    std::vector<SearchResult*> search_results{&seg0, &seg1};
    int64_t slice_nqs[] = {1};
    int64_t slice_topks[] = {2};
    TestReduceHelper helper(
        search_results, &plan, nullptr, slice_nqs, slice_topks, 1, nullptr);

    helper.TruncateForTest();

    ASSERT_EQ(seg0.distances_.size(), 1u);
    ASSERT_EQ(seg0.seg_offsets_.size(), 1u);
    EXPECT_FLOAT_EQ(seg0.distances_[0], 0.95f);
    EXPECT_EQ(seg0.seg_offsets_[0], 100);
    EXPECT_EQ(seg0.topk_per_nq_prefix_sum_, std::vector<size_t>({0, 1}));

    ASSERT_TRUE(seg1.distances_.empty());
    ASSERT_TRUE(seg1.seg_offsets_.empty());
    EXPECT_EQ(seg1.topk_per_nq_prefix_sum_, std::vector<size_t>({0, 0}));
}

TEST(SearchResultExport, GlobalRefineTruncate_PrefersHigherCloseScore) {
    const float low = 0.042794593f;
    const float high =
        std::nextafter(low, std::numeric_limits<float>::infinity());
    for (bool reverse_inputs : {false, true}) {
        SCOPED_TRACE(reverse_inputs);
        auto schema = std::make_shared<Schema>();
        Plan plan(schema);
        plan.plan_node_ = std::make_unique<VectorPlanNode>();
        plan.plan_node_->search_info_.refine_topk_ratio_ = 1.0;

        SearchResult lower;
        lower.total_nq_ = 1;
        lower.unity_topK_ = 1;
        lower.distances_ = {low};
        lower.seg_offsets_ = {100};
        lower.topk_per_nq_prefix_sum_ = {0, 1};

        SearchResult higher;
        higher.total_nq_ = 1;
        higher.unity_topK_ = 1;
        higher.distances_ = {high};
        higher.seg_offsets_ = {200};
        higher.topk_per_nq_prefix_sum_ = {0, 1};

        std::vector<SearchResult*> search_results{&lower, &higher};
        if (reverse_inputs) {
            std::reverse(search_results.begin(), search_results.end());
        }
        int64_t slice_nqs[] = {1};
        int64_t slice_topks[] = {1};
        TestReduceHelper helper(
            search_results, &plan, nullptr, slice_nqs, slice_topks, 1, nullptr);

        helper.TruncateForTest();

        EXPECT_TRUE(lower.distances_.empty());
        EXPECT_TRUE(lower.seg_offsets_.empty());
        ASSERT_EQ(higher.distances_.size(), 1u);
        EXPECT_EQ(higher.distances_[0], high);
        EXPECT_EQ(higher.seg_offsets_, std::vector<int64_t>({200}));
    }
}

// TruncateToRefineTopk with mixed per-segment result sizes and ef=3:
// refine_topk = ceil(1.0 * max(slice_topk=2, ef=3)) = 3. Global
// top-3 by distance: 0.99 (seg0), 0.98 (seg1), 0.95 (seg0) — seg0 keeps 2,
// seg1 keeps 1.
TEST(SearchResultExport, GlobalRefineTruncate_HandlesMixedSegmentUnityTopk) {
    auto schema = std::make_shared<Schema>();
    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();
    plan.plan_node_->search_info_.refine_topk_ratio_ = 1.0;
    knowhere::Json search_params;
    search_params["ef"] = 3;
    plan.plan_node_->search_info_.search_params_ = search_params;

    SearchResult seg0;
    seg0.total_nq_ = 1;
    seg0.unity_topK_ = 3;
    seg0.distances_ = {0.99f, 0.95f, 0.90f};
    seg0.seg_offsets_ = {100, 101, 102};
    seg0.topk_per_nq_prefix_sum_ = {0, 3};

    SearchResult seg1;
    seg1.total_nq_ = 1;
    seg1.unity_topK_ = 1;
    seg1.distances_ = {0.98f};
    seg1.seg_offsets_ = {200};
    seg1.topk_per_nq_prefix_sum_ = {0, 1};

    std::vector<SearchResult*> search_results{&seg0, &seg1};
    int64_t slice_nqs[] = {1};
    int64_t slice_topks[] = {2};
    TestReduceHelper helper(
        search_results, &plan, nullptr, slice_nqs, slice_topks, 1, nullptr);

    helper.TruncateForTest();

    ASSERT_EQ(seg0.distances_.size(), 2u);
    ASSERT_EQ(seg0.seg_offsets_.size(), 2u);
    EXPECT_FLOAT_EQ(seg0.distances_[0], 0.99f);
    EXPECT_FLOAT_EQ(seg0.distances_[1], 0.95f);
    EXPECT_EQ(seg0.seg_offsets_[0], 100);
    EXPECT_EQ(seg0.seg_offsets_[1], 101);
    EXPECT_EQ(seg0.topk_per_nq_prefix_sum_, std::vector<size_t>({0, 2}));

    ASSERT_EQ(seg1.distances_.size(), 1u);
    ASSERT_EQ(seg1.seg_offsets_.size(), 1u);
    EXPECT_FLOAT_EQ(seg1.distances_[0], 0.98f);
    EXPECT_EQ(seg1.seg_offsets_[0], 200);
    EXPECT_EQ(seg1.topk_per_nq_prefix_sum_, std::vector<size_t>({0, 1}));
}

// CanUseGlobalRefine requires BOTH a non-empty placeholder group AND at
// least one segment reporting IsSearchResultRefineEnabled=true. Covers:
//   1. no placeholder → false even when segments are refine-capable
//   2. placeholder + all segments refine-capable → true
//   3. placeholder + all segments disabled → false
//   4. placeholder + mixed per-segment refine capability → true (any_of)
TEST(SearchResultExport, GlobalRefine_CanUseRequiresPlaceholderAndCapability) {
    auto schema = std::make_shared<Schema>();
    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();
    plan.plan_node_->search_info_.global_refine_enable_ = true;

    SearchResult seg0;
    seg0.total_nq_ = 1;
    seg0.unity_topK_ = 1;
    seg0.distances_ = {0.95f};
    seg0.seg_offsets_ = {100};
    seg0.topk_per_nq_prefix_sum_ = {0, 1};

    std::vector<SearchResult*> search_results{&seg0};
    int64_t slice_nqs[] = {1};
    int64_t slice_topks[] = {1};

    // Case 1: no placeholder — false even though we force refine-enabled.
    TestReduceHelper without_placeholder(
        search_results, &plan, nullptr, slice_nqs, slice_topks, 1, nullptr);
    without_placeholder.SetSearchResultRefineEnabledForTest(true);
    EXPECT_FALSE(without_placeholder.CanUseGlobalRefineForTest());

    // Build a minimal placeholder group.
    milvus::query::Placeholder placeholder;
    placeholder.num_of_queries_ = 1;
    placeholder.blob_.resize(sizeof(float), 0);
    milvus::query::PlaceholderGroup placeholder_group;
    placeholder_group.push_back(std::move(placeholder));

    // Case 2: placeholder present + refine-enabled → true.
    TestReduceHelper with_placeholder(search_results,
                                      &plan,
                                      &placeholder_group,
                                      slice_nqs,
                                      slice_topks,
                                      1,
                                      nullptr);
    with_placeholder.SetSearchResultRefineEnabledForTest(true);
    EXPECT_TRUE(with_placeholder.CanUseGlobalRefineForTest());

    // Case 3: placeholder present but all segments disabled → false.
    TestReduceHelper disabled_segment(search_results,
                                      &plan,
                                      &placeholder_group,
                                      slice_nqs,
                                      slice_topks,
                                      1,
                                      nullptr);
    disabled_segment.SetSearchResultRefineEnabledForTest(false);
    EXPECT_FALSE(disabled_segment.CanUseGlobalRefineForTest());

    // Case 4: placeholder present + mixed — seg0 disabled, seg1 enabled
    // should still return true (any_of semantics). SearchResult holds
    // unique_ptr members so we can't copy-construct; populate seg1 manually.
    SearchResult seg1;
    seg1.total_nq_ = seg0.total_nq_;
    seg1.unity_topK_ = seg0.unity_topK_;
    seg1.distances_ = seg0.distances_;
    seg1.seg_offsets_ = seg0.seg_offsets_;
    seg1.topk_per_nq_prefix_sum_ = seg0.topk_per_nq_prefix_sum_;
    std::vector<SearchResult*> mixed{&seg0, &seg1};
    int64_t mixed_nqs[] = {1};
    int64_t mixed_topks[] = {1};
    TestReduceHelper mixed_helper(
        mixed, &plan, &placeholder_group, mixed_nqs, mixed_topks, 1, nullptr);
    mixed_helper.SetSearchResultRefineEnabledForTest(&seg0, false);
    mixed_helper.SetSearchResultRefineEnabledForTest(&seg1, true);
    EXPECT_TRUE(mixed_helper.CanUseGlobalRefineForTest());
}

// RefineDistances iterates over segments; segments whose refine is disabled
// must be skipped without crashing, even when their SearchResult has rows
// (they retain coarse distances and are merged via the standard path).
TEST(SearchResultExport, GlobalRefine_SkipsDisabledSegmentsDuringRefine) {
    auto schema = std::make_shared<Schema>();
    auto field_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);

    Plan plan(schema);
    plan.plan_node_ = std::make_unique<VectorPlanNode>();
    plan.plan_node_->search_info_.field_id_ = field_id;
    plan.plan_node_->search_info_.metric_type_ = knowhere::metric::L2;
    plan.plan_node_->search_info_.global_refine_enable_ = true;

    milvus::query::Placeholder placeholder;
    placeholder.num_of_queries_ = 1;
    placeholder.blob_.resize(sizeof(float) * 4, 0);
    milvus::query::PlaceholderGroup placeholder_group;
    placeholder_group.push_back(std::move(placeholder));

    // Enabled segment has zero rows — nothing to refine, must not touch its
    // empty vectors. Disabled segment has one row that must be preserved as
    // coarse distance.
    SearchResult enabled_segment;
    enabled_segment.total_nq_ = 1;
    enabled_segment.unity_topK_ = 0;
    enabled_segment.topk_per_nq_prefix_sum_ = {0, 0};

    SearchResult disabled_segment;
    disabled_segment.total_nq_ = 1;
    disabled_segment.unity_topK_ = 1;
    disabled_segment.seg_offsets_ = {0};
    disabled_segment.distances_ = {0.5f};
    disabled_segment.topk_per_nq_prefix_sum_ = {0, 1};

    std::vector<SearchResult*> search_results{&enabled_segment,
                                              &disabled_segment};
    int64_t slice_nqs[] = {1};
    int64_t slice_topks[] = {1};

    TestReduceHelper helper(search_results,
                            &plan,
                            &placeholder_group,
                            slice_nqs,
                            slice_topks,
                            1,
                            nullptr);
    helper.SetSearchResultRefineEnabledForTest(&enabled_segment, true);
    helper.SetSearchResultRefineEnabledForTest(&disabled_segment, false);

    // Should not crash — disabled segment is skipped during refine.
    // enabled_segment has no rows so it is a no-op; disabled_segment is
    // skipped by the refine-capability check and its coarse distance is
    // left untouched.
    helper.RefineDistancesForTest();
    EXPECT_EQ(disabled_segment.distances_.size(), 1u);
    EXPECT_FLOAT_EQ(disabled_segment.distances_[0], 0.5f);
}

// End-to-end: build a real sealed segment with IVF_FLAT interim index,
// run segment->Search to get a real SearchResult, then drive
// ReduceHelper::PreReduce() with refine-enabled forced on. This exercises
// PreReduce → TruncateToRefineTopk → RefineDistances → CalcDistByIDs →
// ApplyRefinedOrderForOneNQ and verifies the prepared SearchResult shape.
static void
CheckForcedSealedRefine(bool split) {
    using milvus::segcore::DataGen;
    using milvus::segcore::ScopedSchemaHandle;
    using milvus::segcore::SegcoreConfig;

    // --- 1. Schema: int64 PK + 16-dim float vector (L2). ---
    const int dim = 16;
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto vec_fid = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);

    // --- 2. IVF_FLAT index meta + interim-index config. ---
    //
    // Interim index auto-builds when row_count >= nlist * 39. nlist=16 ⇒
    // threshold=624. We insert 1000 rows, safely above the threshold.
    std::map<std::string, std::string> index_params = {
        {"index_type", knowhere::IndexEnum::INDEX_FAISS_IVFFLAT},
        {"metric_type", std::string{knowhere::metric::L2}},
        {"nlist", "16"}};
    std::map<std::string, std::string> type_params = {
        {"dim", std::to_string(dim)}};
    milvus::FieldIndexMeta field_index_meta(
        vec_fid, std::move(index_params), std::move(type_params));
    std::map<FieldId, milvus::FieldIndexMeta> field_map;
    field_map.emplace(vec_fid, std::move(field_index_meta));
    auto collection_index_meta = std::make_shared<milvus::CollectionIndexMeta>(
        /*max_index_row_cnt=*/226985, std::move(field_map));

    auto& segcore_config = SegcoreConfig::default_config();
    segcore_config.set_enable_interim_segment_index(true);
    segcore_config.set_nlist(16);
    segcore_config.set_chunk_rows(1024);

    // --- 3. Create sealed segment, load 1000 rows → interim index builds. ---
    const int N = 1000;
    auto segment =
        milvus::segcore::CreateSealedSegment(schema, collection_index_meta);
    auto dataset = DataGen(schema, N, /*seed=*/1);
    LoadGeneratedDataIntoSegment(dataset, segment.get());
    ASSERT_TRUE(segment->HasIndex(vec_fid))
        << "interim index should be built after loading 1000 rows with "
           "nlist=16 (threshold=624)";

    // --- 4. Build search plan carrying global-refine ratios. ---
    const int topK = 5;
    const int num_queries = 2;
    ScopedSchemaHandle schema_handle(*schema);
    auto plan_bytes =
        schema_handle.ParseSearch(/*expr=*/"",
                                  /*vector_field_name=*/"fakevec",
                                  /*topk=*/topK,
                                  /*metric_type=*/"L2",
                                  /*search_params=*/R"({"nprobe": 10})",
                                  /*round_decimal=*/-1,
                                  /*hints=*/"",
                                  /*materialized_view_involved=*/false,
                                  /*search_topk_ratio=*/2.0f,
                                  /*refine_topk_ratio=*/1.5f);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    // --- 5. Build placeholder group with num_queries float vectors. ---
    auto ph_group_raw =
        milvus::segcore::CreatePlaceholderGroup(num_queries, dim, /*seed=*/999);
    auto ph_group = milvus::query::ParsePlaceholderGroup(
        plan.get(), ph_group_raw.SerializeAsString());

    // --- 6. Execute search on the sealed segment. ---
    auto sr =
        segment->Search(plan.get(), ph_group.get(), milvus::MAX_TIMESTAMP);
    ASSERT_NE(sr, nullptr);
    ASSERT_EQ(sr->total_nq_, num_queries);

    // --- 7. Run PreReduce with forced refine-enabled. ---
    //
    // IsSearchResultRefineEnabled on a plain IVF_FLAT interim index returns
    // false in knowhere (no IndexRefine wrapper), so we force it true via
    // TestReduceHelper to actually drive the refine branch. CalcDistByIDs
    // will be called on the real segment; it may succeed or fail depending
    // on the interim index's capabilities, but the pipeline must complete.
    std::vector<SearchResult*> search_results;
    search_results.push_back(sr.get());
    int64_t slice_nqs[] = {num_queries};
    int64_t slice_topks[] = {topK};
    TestReduceHelper helper(search_results,
                            plan.get(),
                            ph_group.get(),
                            slice_nqs,
                            slice_topks,
                            /*slice_num=*/1,
                            /*trace_ctx=*/nullptr);
    helper.SetSearchResultRefineEnabledForTest(true);
    EXPECT_TRUE(helper.CanUseGlobalRefineForTest());
    if (split) {
        ASSERT_TRUE(helper.SelectRefineCandidates());
        helper.FinishRefineSegment();
    } else {
        helper.PreReduce();
    }

    // --- 8. Sanity-check prepared SearchResult shape/finiteness. ---
    ASSERT_EQ(sr->topk_per_nq_prefix_sum_.size(),
              static_cast<size_t>(num_queries + 1));
    ASSERT_EQ(sr->distances_.size(), sr->seg_offsets_.size());
    ASSERT_EQ(sr->distances_.size(), sr->primary_keys_.size());
    for (int i = 0; i < num_queries; ++i) {
        auto real_topk =
            sr->topk_per_nq_prefix_sum_[i + 1] - sr->topk_per_nq_prefix_sum_[i];
        EXPECT_GT(real_topk, 0);
        EXPECT_LE(real_topk, static_cast<size_t>(std::ceil(1.5 * topK)));
    }
    for (auto score : sr->distances_) {
        EXPECT_FALSE(std::isnan(score));
        EXPECT_FALSE(std::isinf(score));
    }
}

TEST(SearchResultExport, GlobalRefine_EndToEnd_ForcedSealedRefine) {
    CheckForcedSealedRefine(false);
}

TEST(SearchResultExport, SplitPrepare_ForcedSealedRefine) {
    CheckForcedSealedRefine(true);
}

TEST(SearchResultExport, FastReduceRefillAndElementTies) {
    using namespace milvus;
    using namespace milvus::segcore;
    for (bool strings : {false, true}) {
        auto schema = std::make_shared<Schema>();
        auto pk = schema->AddDebugField(
            "pk", strings ? DataType::VARCHAR : DataType::INT64);
        schema->set_primary_field_id(pk);
        auto vec = schema->AddDebugField(
            "vector", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
        auto data = DataGen(schema, 8, 1);
        auto segment = CreateSealedWithFieldDataLoaded(schema, data);
        auto bytes = BuildSimpleVectorSearchPlan(vec, 3);
        auto plan = milvus::query::CreateSearchPlanByExpr(
            schema, bytes.data(), bytes.size());
        plan->target_entries_ = {pk};
        for (bool elements : {false, true}) {
            SearchResult empty, first, second;
            for (auto* sr : {&empty, &first, &second}) {
                sr->total_nq_ = 2;
                sr->element_level_ = elements;
                AttachSealedRequestLease(*sr, segment.get());
            }
            first.unity_topK_ = second.unity_topK_ = 3;
            first.total_data_cnt_ = second.total_data_cnt_ = 8;
            first.seg_offsets_ = {0, 1, 2, 3, 3, 3};
            first.distances_ = {1, .8, .6, 1, 1, 1};
            second.seg_offsets_ = {0, 2, 4, 3, 3, 4};
            second.distances_ = {.9, .7, .5, 1, 1, .5};
            if (elements) {
                first.element_indices_ = {0, 0, 0, 9, 3, 2};
                second.element_indices_ = {0, 0, 0, 2, 4, 0};
            }
            empty.search_storage_cost_.scanned_remote_bytes = 4;
            empty.search_storage_cost_.scanned_total_bytes = 12;
            first.search_storage_cost_.scanned_remote_bytes = 3;
            second.search_storage_cost_.scanned_total_bytes = 9;
            empty.scan_feature_bits_ = 1;
            first.scan_feature_bits_ = 6;
            second.scan_feature_bits_ = 12;
            CSearchResult input[] = {&empty, &first, &second};
            int64_t nqs[] = {1, 1}, ks[] = {3, 1};
            CFastReduceResult out{};
            auto cleanup =
                folly::makeGuard([&] { FreeFastReduceResult(&out); });
            auto status = ReduceSearchResultsFast(
                {}, plan.get(), nullptr, input, 3, nqs, 2, ks, &out, nullptr);
            ASSERT_EQ(status.error_code, 0) << status.error_msg;
            ASSERT_EQ(out.total_nq, 2);
            ASSERT_EQ(out.total_rows, 4);
            EXPECT_EQ(out.all_search_count, 16);
            EXPECT_EQ(out.scan_feature_bits, 15);
            EXPECT_EQ(out.scanned_remote_bytes,
                      4 + first.search_storage_cost_.scanned_remote_bytes +
                          second.search_storage_cost_.scanned_remote_bytes);
            EXPECT_EQ(out.scanned_total_bytes,
                      12 + first.search_storage_cost_.scanned_total_bytes +
                          second.search_storage_cost_.scanned_total_bytes);
            EXPECT_EQ(out.is_string_pk, strings);
            EXPECT_EQ(out.topks[0], 3);
            EXPECT_EQ(out.topks[1], 1);
            EXPECT_EQ(std::vector<float>(out.scores, out.scores + 4),
                      (std::vector<float>{1, .8f, .7f, 1}));
            EXPECT_EQ(
                std::vector<int32_t>(out.seg_indices, out.seg_indices + 4),
                (std::vector<int32_t>{1, 1, 2, 1}));
            EXPECT_EQ(
                std::vector<int64_t>(out.seg_offsets, out.seg_offsets + 4),
                (std::vector<int64_t>{0, 1, 2, 3}));
            if (strings) {
                auto pks = data.get_col<std::string>(pk);
                for (int i = 0; i < 4; ++i) {
                    EXPECT_EQ(
                        std::string(
                            out.str_id_data + out.str_id_offsets[i],
                            out.str_id_offsets[i + 1] - out.str_id_offsets[i]),
                        pks[i]);
                }
            } else {
                EXPECT_EQ(
                    std::vector<int64_t>(out.int64_ids, out.int64_ids + 4),
                    (std::vector<int64_t>{0, 1, 2, 3}));
            }
            if (elements) {
                EXPECT_EQ(out.element_indices[3], 2);
            } else {
                EXPECT_EQ(out.element_indices, nullptr);
            }
            CProto fields{};
            status = FillOutputFieldsOrdered(input,
                                             3,
                                             plan.get(),
                                             out.seg_indices,
                                             out.seg_offsets,
                                             4,
                                             &fields,
                                             nullptr);
            ASSERT_EQ(status.error_code, 0) << status.error_msg;
            auto release = folly::makeGuard(
                [&] { free(const_cast<void*>(fields.proto_blob)); });
            milvus::proto::schema::SearchResultData decoded;
            ASSERT_TRUE(
                decoded.ParseFromArray(fields.proto_blob, fields.proto_size));
            ASSERT_EQ(decoded.fields_data_size(), 1);
            if (strings) {
                EXPECT_EQ(
                    decoded.fields_data(0).scalars().string_data().data(3),
                    data.get_col<std::string>(pk)[3]);
            } else {
                EXPECT_EQ(decoded.fields_data(0).scalars().long_data().data(3),
                          3);
            }
        }
    }
}

TEST(SearchResultExport, FastReduceEmptyCancellationAndInvalidScores) {
    using namespace milvus;
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto vec = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto data = DataGen(schema, 4);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto bytes = BuildSimpleVectorSearchPlan(vec, 1);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, bytes.data(), bytes.size());
    SearchResult sr;
    AttachSealedRequestLease(sr, segment.get());
    sr.total_nq_ = 1;
    CSearchResult input[] = {&sr};
    int64_t one = 1;
    CFastReduceResult out{};
    auto run = [&](void* source) {
        return ReduceSearchResultsFast(
            {}, plan.get(), nullptr, input, 1, &one, 1, &one, &out, source);
    };
    auto status = run(nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    ASSERT_NE(out.topks, nullptr);
    EXPECT_EQ(out.topks[0], 0);
    EXPECT_EQ(out.total_rows, 0);
    EXPECT_EQ(out.has_target_entries, false);
    FreeFastReduceResult(&out);
    FreeFastReduceResult(&out);
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    status = run(&cancel);
    EXPECT_EQ(status.error_code, milvus::FollyCancel);
    free(const_cast<char*>(status.error_msg));
    for (float bad : {std::numeric_limits<float>::infinity(),
                      std::numeric_limits<float>::quiet_NaN()}) {
        sr.unity_topK_ = 1;
        sr.seg_offsets_ = {0};
        sr.distances_ = {bad};
        status = run(nullptr);
        ASSERT_NE(status.error_code, 0);
        EXPECT_STREQ(status.error_msg, MILVUS_FAST_REDUCE_NONFINITE);
        free(const_cast<char*>(status.error_msg));
        EXPECT_EQ(out.topks, nullptr);
    }
}

TEST(SearchResultExport, FastReduceSparseQueriesWithHugeTopK) {
    using namespace milvus;
    using namespace milvus::segcore;
    for (bool strings : {false, true}) {
        auto schema = std::make_shared<Schema>();
        auto pk = schema->AddDebugField(
            "pk", strings ? DataType::VARCHAR : DataType::INT64);
        schema->set_primary_field_id(pk);
        auto vec = schema->AddDebugField(
            "vector", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
        auto data = DataGen(schema, 4);
        auto segment = CreateSealedWithFieldDataLoaded(schema, data);
        auto bytes = BuildSimpleVectorSearchPlan(vec, 2);
        auto plan = milvus::query::CreateSearchPlanByExpr(
            schema, bytes.data(), bytes.size());
        plan->target_entries_ = {pk};
        for (bool sparse : {false, true}) {
            SearchResult sr;
            AttachSealedRequestLease(sr, segment.get());
            sr.total_nq_ = 2;
            sr.unity_topK_ = 2;
            sr.seg_offsets_.assign(4, INVALID_SEG_OFFSET);
            sr.distances_ = {4, 3, 2, 1};
            if (sparse) {
                sr.seg_offsets_[2] = 1;
                sr.seg_offsets_[3] = 0;
            }
            CSearchResult input[] = {&sr};
            // An unconditional reserve would exceed vector::max_size().
            int64_t nq = 2, topk = std::numeric_limits<int64_t>::max();
            CFastReduceResult out{};
            auto cleanup =
                folly::makeGuard([&] { FreeFastReduceResult(&out); });
            auto status = ReduceSearchResultsFast({},
                                                  plan.get(),
                                                  nullptr,
                                                  input,
                                                  1,
                                                  &nq,
                                                  1,
                                                  &topk,
                                                  &out,
                                                  nullptr);
            ASSERT_EQ(status.error_code, 0) << status.error_msg;
            ASSERT_EQ(out.total_nq, 2);
            EXPECT_EQ(out.topks[0], 0);
            EXPECT_EQ(out.topks[1], sparse ? 2 : 0);
            ASSERT_EQ(out.total_rows, sparse ? 2 : 0);
            if (sparse) {
                EXPECT_EQ(out.seg_offsets[0], 1);
                EXPECT_EQ(out.seg_offsets[1], 0);
            }
        }
    }
}

TEST(SearchResultExport, FastReduceLargeEqualScoreCutoff) {
    using namespace milvus;
    using namespace milvus::segcore;
    constexpr int rows = 256;
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto vec = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    int64_t nq = 1, topk = 4;
    auto bytes = BuildSimpleVectorSearchPlan(vec, topk);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, bytes.data(), bytes.size());
    plan->target_entries_ = {pk};
    for (int repeats : {1, 32, rows}) {
        auto data = DataGen(schema, rows, 42, 0, repeats);
        auto segment = CreateSealedWithFieldDataLoaded(schema, data);
        SearchResult sr;
        AttachSealedRequestLease(sr, segment.get());
        sr.total_nq_ = nq;
        sr.unity_topK_ = rows;
        sr.distances_.assign(rows, 1);
        for (int offset = rows - 1; offset >= 0; --offset) {
            sr.seg_offsets_.push_back(offset);
        }
        CSearchResult input[] = {&sr};
        CFastReduceResult out{};
        auto cleanup = folly::makeGuard([&] { FreeFastReduceResult(&out); });
        auto status = ReduceSearchResultsFast(
            {}, plan.get(), nullptr, input, 1, &nq, 1, &topk, &out, nullptr);
        ASSERT_EQ(status.error_code, 0) << status.error_msg;
        ASSERT_EQ(out.total_rows, std::min<int64_t>(topk, rows / repeats));
        for (int i = 0; i < out.total_rows; ++i) {
            EXPECT_EQ(out.int64_ids[i], i);
            EXPECT_EQ(out.seg_offsets[i], i * repeats);
            EXPECT_EQ(out.scores[i], 1);
        }
    }
}

TEST(SearchResultExport, FastReduceRefillBatchSizes) {
    using namespace milvus;
    using namespace milvus::segcore;
    class CountingSegment : public InstrumentedGrowingSearchSegment {
     public:
        using InstrumentedGrowingSearchSegment::
            InstrumentedGrowingSearchSegment;
        void
        FillPrimaryKeys(const query::Plan* plan,
                        SearchResult& result,
                        OpContext* ctx) const override {
            ASSERT_NE(ctx, nullptr);
            EXPECT_EQ(ctx->runtime_load_priority,
                      milvus::LoadSchedulingPriority::Urgent);
            batches.push_back(result.seg_offsets_.size());
            InstrumentedGrowingSearchSegment::FillPrimaryKeys(
                plan, result, ctx);
        }
        mutable std::vector<size_t> batches;
    };
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto vec = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto data = DataGen(schema, 40);
    CountingSegment first(schema), second(schema);
    CountingSegment* segments[] = {&first, &second};
    for (auto* segment : segments) {
        auto base = segment->PreInsert(40);
        segment->Insert(base,
                        40,
                        data.row_ids_.data(),
                        data.timestamps_.data(),
                        std::make_shared<InsertRecordProto>(*data.raw_));
    }
    int64_t nq = 1, topk = 4;
    auto bytes = BuildSimpleVectorSearchPlan(vec, topk);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, bytes.data(), bytes.size());
    for (bool duplicates : {false, true}) {
        SearchResult results[2];
        CSearchResult input[] = {&results[0], &results[1]};
        for (int i = 0; i < 2; ++i) {
            segments[i]->batches.clear();
            auto& sr = results[i];
            sr.segment_ = segments[i];
            sr.total_nq_ = nq;
            sr.unity_topK_ = 20;
            for (int rank = i; rank < 40; rank += 2) {
                // PK 3 appears at rank 35, in a tie spanning the last
                // refill boundary. The two segments interleave by score.
                int offset = duplicates ? (rank < 35 ? rank % 3 : 3) : rank;
                sr.seg_offsets_.push_back(offset);
                sr.distances_.push_back(rank >= 33 && rank <= 35 ? 7
                                                                 : 40 - rank);
            }
        }
        CFastReduceResult out{};
        auto cleanup = folly::makeGuard([&] { FreeFastReduceResult(&out); });
        auto status = ReduceSearchResultsFast(
            {}, plan.get(), nullptr, input, 2, &nq, 1, &topk, &out, nullptr);
        ASSERT_EQ(status.error_code, 0) << status.error_msg;
        ASSERT_EQ(out.total_rows, 4);
        for (int i = 0; i < 4; ++i) {
            EXPECT_EQ(out.int64_ids[i], i);
            EXPECT_EQ(out.scores[i], duplicates && i == 3 ? 7 : 40 - i);
        }
        const std::vector<size_t> expected =
            duplicates ? std::vector<size_t>{2, 1, 2, 4, 9}
                       : std::vector<size_t>{2};
        EXPECT_EQ(first.batches, expected);
        EXPECT_EQ(second.batches, expected);
    }

    first.batches.clear();
    SearchResult tail;
    tail.segment_ = &first;
    tail.total_nq_ = 1;
    tail.unity_topK_ = 8192;
    for (int i = 0; i < 8192; ++i) {
        tail.seg_offsets_.push_back(i == 8191 ? 3 : i % 3);
        tail.distances_.push_back(8192 - i);
    }
    CSearchResult input[] = {&tail};
    CFastReduceResult out{};
    auto cleanup = folly::makeGuard([&] { FreeFastReduceResult(&out); });
    auto status = ReduceSearchResultsFast(
        {}, plan.get(), nullptr, input, 1, &nq, 1, &topk, &out, nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    ASSERT_EQ(out.total_rows, 4);
    EXPECT_EQ(out.int64_ids[3], 3);
    EXPECT_LE(first.batches.size(), 14);
}

TEST(SearchResultExport, FastReducePrimaryKeyFanout) {
    using namespace milvus;
    using namespace milvus::segcore;
    int probes = 0;
    auto cold = [&] {
        ++probes;
        return false;
    };
    EXPECT_FALSE(ShouldFanoutFastPKs(1, kSearchFanoutMinRows, true, cold));
    EXPECT_FALSE(ShouldFanoutFastPKs(2, 2, false, cold));
    EXPECT_TRUE(ShouldFanoutFastPKs(2, kSearchFanoutMinRows, false, cold));
    EXPECT_EQ(probes, 0);
    EXPECT_TRUE(ShouldFanoutFastPKs(2, 2, true, cold));
    EXPECT_EQ(probes, 1);

    class ProbeSegment : public InstrumentedGrowingSearchSegment {
     public:
        using InstrumentedGrowingSearchSegment::
            InstrumentedGrowingSearchSegment;
        bool
        PrimaryKeyCellsLoaded(const query::Plan*,
                              const int64_t* offsets,
                              size_t size) const override {
            EXPECT_EQ(size, 1);
            checked = offsets;
            return loaded;
        }
        void
        FillPrimaryKeys(const query::Plan* plan,
                        SearchResult& batch,
                        OpContext* ctx) const override {
            EXPECT_EQ(checked, batch.seg_offsets_.data());
            worker = std::this_thread::get_id();
            InstrumentedGrowingSearchSegment::FillPrimaryKeys(plan, batch, ctx);
            if (cancel) {
                cancel->requestCancellation();
            }
        }
        mutable const int64_t* checked = nullptr;
        mutable std::thread::id worker;
        bool loaded = true;
        folly::CancellationSource* cancel = nullptr;
    };
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto vec = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto data = DataGen(schema, 2);
    ProbeSegment first(schema), second(schema);
    for (auto* seg : {&first, &second}) {
        auto base = seg->PreInsert(2);
        seg->Insert(base,
                    2,
                    data.row_ids_.data(),
                    data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*data.raw_));
    }
    int64_t nq = 1, topk = 2;
    auto bytes = BuildSimpleVectorSearchPlan(vec, topk);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, bytes.data(), bytes.size());
    ASSERT_TRUE(cachinglayer::Manager::GetInstance().isEvictionEnabled());
    for (int mode : {0, 1, 2}) {
        folly::CancellationSource source;
        second.loaded = mode != 1;
        second.cancel = mode == 2 ? &source : nullptr;
        SearchResult a, b;
        a.segment_ = &first;
        b.segment_ = &second;
        for (auto* sr : {&a, &b}) {
            sr->total_nq_ = sr->unity_topK_ = 1;
            sr->distances_ = {1};
            sr->seg_offsets_ = {sr == &a ? 0 : 1};
        }
        CSearchResult input[] = {&a, &b};
        CFastReduceResult out{};
        auto cleanup = folly::makeGuard([&] { FreeFastReduceResult(&out); });
        auto status = ReduceSearchResultsFast(
            {}, plan.get(), nullptr, input, 2, &nq, 1, &topk, &out, &source);
        if (mode == 2) {
            // The last reader cancels after the round's PKs are already filled.
            EXPECT_EQ(status.error_code, milvus::FollyCancel);
            EXPECT_EQ(out.topks, nullptr);
            free(const_cast<char*>(status.error_msg));
        } else {
            ASSERT_EQ(status.error_code, 0) << status.error_msg;
            ASSERT_EQ(out.total_rows, 2);
        }
        for (auto* seg : {&first, &second}) {
            EXPECT_EQ(seg->worker == std::this_thread::get_id(), second.loaded);
            seg->checked = nullptr;
        }
    }
}

TEST(SearchResultExport, FastReduceVarcharSlabsSurviveParallelRefills) {
    using namespace milvus;
    using namespace milvus::segcore;
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::VARCHAR);
    schema->set_primary_field_id(pk);
    auto vec = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto data = DataGen(schema, 3);
    const std::vector<std::string> keys{
        "", std::string(80, 'a'), std::string(99, 'b')};
    for (auto& field : *data.raw_->mutable_fields_data()) {
        if (field.field_id() == pk.get()) {
            for (int i = 0; i < 3; ++i) {
                field.mutable_scalars()->mutable_string_data()->set_data(
                    i, keys[i]);
            }
        }
    }
    int64_t nq = 1, topk = 3;
    auto bytes = BuildSimpleVectorSearchPlan(vec, topk);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, bytes.data(), bytes.size());
    auto unloaded = CreateSealedSegment(schema, milvus::empty_index_meta);
    int64_t offset = 1;
    EXPECT_TRUE(unloaded->PrimaryKeyCellsLoaded(plan.get(), nullptr, 0));
    EXPECT_FALSE(unloaded->PrimaryKeyCellsLoaded(plan.get(), &offset, 1));
    auto first = CreateSealedWithFieldDataLoaded(schema, data);
    auto second = CreateSealedWithFieldDataLoaded(schema, data);
    InstrumentedGrowingSearchSegment growing(schema);
    auto base = growing.PreInsert(3);
    growing.Insert(base,
                   3,
                   data.row_ids_.data(),
                   data.timestamps_.data(),
                   std::make_shared<InsertRecordProto>(*data.raw_));
    EXPECT_TRUE(growing.PrimaryKeyCellsLoaded(plan.get(), &offset, 1));
    for (bool use_growing : {false, true}) {
        SearchResult a, b;
        AttachSealedRequestLease(a, first.get());
        if (use_growing) {
            b.segment_ = &growing;
        } else {
            AttachSealedRequestLease(b, second.get());
        }
        for (auto* sr : {&a, &b}) {
            sr->total_nq_ = 1;
            // The first equal-score run forces fanout and leaves two missing
            // keys. Later rounds must still compare against the first slab.
            sr->seg_offsets_.assign(kSearchFanoutMinRows / 2, 1);
            sr->distances_.assign(kSearchFanoutMinRows / 2, 4);
            sr->seg_offsets_.insert(sr->seg_offsets_.end(), {1, 1, 0, 2});
            sr->distances_.insert(sr->distances_.end(), {3, 3, 2, 1});
            sr->unity_topK_ = sr->distances_.size();
        }
        CSearchResult input[] = {&a, &b};
        CFastReduceResult out{};
        auto cleanup = folly::makeGuard([&] { FreeFastReduceResult(&out); });
        auto status = ReduceSearchResultsFast(
            {}, plan.get(), nullptr, input, 2, &nq, 1, &topk, &out, nullptr);
        ASSERT_EQ(status.error_code, 0) << status.error_msg;
        ASSERT_EQ(out.total_rows, 3);
        EXPECT_TRUE(first->PrimaryKeyCellsLoaded(plan.get(), &offset, 1));
        for (int i = 0; i < 3; ++i) {
            auto start = out.str_id_offsets[i];
            EXPECT_EQ(std::string_view(out.str_id_data + start,
                                       out.str_id_offsets[i + 1] - start),
                      keys[i == 0   ? 1
                           : i == 1 ? 0
                                    : 2]);
        }
    }
}

TEST(SearchResultExport, FastReduceGlobalRefineAndStorageCost) {
    using namespace milvus;
    using namespace milvus::segcore;
    class RefiningSegment : public InstrumentedGrowingSearchSegment {
     public:
        using InstrumentedGrowingSearchSegment::
            InstrumentedGrowingSearchSegment;
        bool
        IsIndexRefineEnabled(OpContext*, FieldId) const override {
            return true;
        }
        bool
        CalcDistByIDs(OpContext*,
                      FieldId,
                      const knowhere::DataSetPtr&,
                      const int64_t* offsets,
                      size_t n,
                      bool,
                      float* distances) const override {
            for (size_t i = 0; i < n; ++i) {
                distances[i] = offsets[i];
            }
            return true;
        }
    };
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto vec = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    RefiningSegment segment(schema);
    auto data = DataGen(schema, 4);
    auto base = segment.PreInsert(4);
    segment.Insert(base,
                   4,
                   data.row_ids_.data(),
                   data.timestamps_.data(),
                   std::make_shared<InsertRecordProto>(*data.raw_));
    auto bytes = BuildSimpleVectorSearchPlan(vec, 2);
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, bytes.data(), bytes.size());
    auto& info = plan->plan_node_->search_info_;
    info.global_refine_enable_ = true;
    info.refine_topk_ratio_ = 2;
    info.metric_type_ = "L2";
    auto placeholder = CreatePlaceholderGroup(1, 16, 42);
    auto group = milvus::query::ParsePlaceholderGroup(
        plan.get(), placeholder.SerializeAsString());
    SearchResult fast, reference;
    for (auto* sr : {&fast, &reference}) {
        sr->segment_ = &segment;
        sr->total_nq_ = 1;
        sr->unity_topK_ = 3;
        sr->distances_ = {1, .75, .5};
        sr->seg_offsets_ = {2, 1, 0};
    }
    segment.before_read = [&](FieldId field, OpContext* ctx) {
        EXPECT_EQ(field, pk);
        ctx->storage_usage.scanned_cold_bytes += 5;
        ctx->storage_usage.scanned_total_bytes += 9;
    };
    CSearchResult input[] = {&fast}, baseline[] = {&reference};
    int64_t nq = 1, k = 2, count = 0;
    CFastReduceResult out{};
    auto cleanup = folly::makeGuard([&] { FreeFastReduceResult(&out); });
    auto status = ReduceSearchResultsFast(
        {}, plan.get(), group.get(), input, 1, &nq, 1, &k, &out, nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    ASSERT_EQ(out.total_rows, 2);
    EXPECT_EQ(out.int64_ids[0], 0);
    EXPECT_EQ(out.int64_ids[1], 1);
    EXPECT_GE(fast.search_storage_cost_.scanned_remote_bytes, 5);
    EXPECT_GE(fast.search_storage_cost_.scanned_total_bytes, 9);
    EXPECT_EQ(out.scanned_remote_bytes,
              fast.search_storage_cost_.scanned_remote_bytes);
    EXPECT_EQ(out.scanned_total_bytes,
              fast.search_storage_cost_.scanned_total_bytes);
    status = PrepareSearchResultsForExport(
        {}, plan.get(), group.get(), baseline, 1, &nq, 1, &k, &count, nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    ArrowSchema arrow_schema{};
    ArrowArray array{};
    int64_t* sizes = nullptr;
    int64_t num_chunks = 0;
    status = ExportSearchResultAsArrowRecordBatchWithInputPlan(&reference,
                                                               plan.get(),
                                                               nullptr,
                                                               0,
                                                               &arrow_schema,
                                                               &array,
                                                               &sizes,
                                                               &num_chunks,
                                                               nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto chunk_owner = AdoptChunkSizes(sizes);
    auto record = ImportExportedRecordBatch(&array, &arrow_schema);
    ASSERT_TRUE(record.ok()) << record.status().ToString();
    auto ids =
        std::static_pointer_cast<arrow::Int64Array>((*record)->column(0));
    auto scores =
        std::static_pointer_cast<arrow::FloatArray>((*record)->column(1));
    for (int64_t i = 0; i < out.total_rows; ++i) {
        EXPECT_EQ(out.int64_ids[i], ids->Value(i));
        EXPECT_EQ(out.scores[i], scores->Value(i));
    }
}
