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

#include <gtest/gtest.h>
#include <folly/ScopeGuard.h>

#include <initializer_list>
#include <algorithm>
#include <cctype>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/Schema.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/Vector.h"
#include "exec/Driver.h"
#include "exec/Task.h"
#include "exec/expression/OffsetPredicate.h"
#include "exec/operator/FilterBitsNode.h"
#include "knowhere/comp/index_param.h"
#include "monitor/Monitor.h"
#include "opentelemetry/sdk/trace/tracer_provider.h"
#include "opentelemetry/trace/provider.h"
#include "plan/PlanNode.h"
#include "query/PlanImpl.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentSealed.h"
#include "test_utils/DataGen.h"
#include "test_utils/storage_test_utils.h"

namespace milvus {
namespace exec {
namespace {

TargetBitmap
MakeBitmap(std::initializer_list<bool> bits) {
    TargetBitmap bitmap(bits.size(), false);
    size_t i = 0;
    for (const auto bit : bits) {
        bitmap.set(i++, bit);
    }
    return bitmap;
}

std::vector<bool>
ToVector(const TargetBitmap& bitmap) {
    std::vector<bool> bits;
    bits.reserve(bitmap.size());
    for (size_t i = 0; i < bitmap.size(); ++i) {
        bits.push_back(bitmap[i]);
    }
    return bits;
}

std::vector<bool>
ToVector(TargetBitmapView bitmap) {
    std::vector<bool> bits;
    bits.reserve(bitmap.size());
    for (size_t i = 0; i < bitmap.size(); ++i) {
        bits.push_back(bitmap[i]);
    }
    return bits;
}

TEST(FilterBitsNodeTest, WholeColumnExcludesUnknownWithoutChangingSharedMask) {
    for (size_t size : {0, 1, 63, 64, 65, 129}) {
        for (auto kind : {ValidityKind::AllValid,
                          ValidityKind::AllNull,
                          ValidityKind::Mixed}) {
            auto mask = std::make_shared<TargetBitmap>(size, false);
            TargetBitmap data(size);
            for (size_t i = 0; i < size; ++i) {
                data[i] = i % 2 == 0;
                (*mask)[i] = i % 3 != 0;
            }
            ColumnVector column(std::move(data),
                                BitmapValidity::Share(kind, mask));
            ConvertPredicateToFilteredBitset(column);
            EXPECT_EQ(column.GetValidityKind(), ValidityKind::AllValid);
            TargetBitmapView excluded(column.GetRawData(), size);
            for (size_t i = 0; i < size; ++i) {
                const bool valid = kind == ValidityKind::AllValid ||
                                   (kind == ValidityKind::Mixed && i % 3 != 0);
                EXPECT_EQ(bool(excluded[i]), !(i % 2 == 0 && valid));
                EXPECT_EQ(bool((*mask)[i]), i % 3 != 0);
            }
        }
    }
}

TEST(FilterBitsNodeTest, PredicateConversionUsesFastPathForAllValidResults) {
    auto data = MakeBitmap({true, false, true, false});
    TargetBitmap valid(data.size(), true);

    const bool used_all_valid_fast_path = ConvertPredicateToFilteredBitset(
        TargetBitmapView(data), TargetBitmapView(valid), data.size());

    EXPECT_TRUE(used_all_valid_fast_path);
    EXPECT_EQ(ToVector(data), (std::vector<bool>{false, true, false, true}));
    EXPECT_TRUE(valid.all());
}

TEST(FilterBitsNodeTest, PredicateConversionUsesLiveAllValidBitmap) {
    auto data = MakeBitmap({true, false, true, false});
    TargetBitmap valid(data.size(), true);
    auto col_vec =
        std::make_shared<ColumnVector>(std::move(data), std::move(valid));

    TargetBitmapView data_view(col_vec->GetRawData(), col_vec->size());
    TargetBitmapView valid_view(col_vec->GetValidRawData(), col_vec->size());
    const bool used_all_valid_fast_path = ConvertPredicateToFilteredBitset(
        data_view, valid_view, col_vec->size());

    EXPECT_TRUE(used_all_valid_fast_path);
    EXPECT_EQ(ToVector(data_view),
              (std::vector<bool>{false, true, false, true}));
    EXPECT_TRUE(valid_view.all());
}

TEST(FilterBitsNodeTest, PredicateConversionUsesLiveInvalidBitmap) {
    auto data = MakeBitmap({true, false, true, false});
    auto valid = MakeBitmap({true, true, false, false});
    auto col_vec =
        std::make_shared<ColumnVector>(std::move(data), std::move(valid));

    TargetBitmapView data_view(col_vec->GetRawData(), col_vec->size());
    TargetBitmapView valid_view(col_vec->GetValidRawData(), col_vec->size());
    const bool used_all_valid_fast_path = ConvertPredicateToFilteredBitset(
        data_view, valid_view, col_vec->size());

    EXPECT_FALSE(used_all_valid_fast_path);
    EXPECT_EQ(ToVector(data_view),
              (std::vector<bool>{false, true, true, true}));
    EXPECT_TRUE(valid_view.all());
}

TEST(FilterBitsNodeTest, PredicateConversionFiltersOutInvalidResults) {
    auto data = MakeBitmap({true, false, true, false});
    auto valid = MakeBitmap({true, true, false, false});

    const bool used_all_valid_fast_path = ConvertPredicateToFilteredBitset(
        TargetBitmapView(data), TargetBitmapView(valid), data.size());

    EXPECT_FALSE(used_all_valid_fast_path);
    EXPECT_EQ(ToVector(data), (std::vector<bool>{false, true, true, true}));
    EXPECT_TRUE(valid.all());
}

TEST(FilterBitsNodeTest, PredicateConversionPreservesUnalignedViewBoundaries) {
    for (const size_t size : {0, 1, 7, 8, 63, 64, 65, 127, 128, 129, 4097}) {
        for (const size_t offset : {0, 1, 7, 63}) {
            TargetBitmap data(size + offset + 70, true);
            TargetBitmap valid(size + offset + 70, false);
            TargetBitmapView data_view(data.data(), offset, size);
            TargetBitmapView valid_view(valid.data(), offset + 3, size);
            for (size_t i = 0; i < size; ++i) {
                data_view[i] = i % 2 == 0;
                valid_view[i] = i % 3 != 0;
            }
            EXPECT_EQ(
                ConvertPredicateToFilteredBitset(data_view, valid_view, size),
                size == 0);
            for (size_t i = 0; i < size; ++i) {
                EXPECT_EQ(data_view[i], !(i % 2 == 0 && i % 3 != 0));
                EXPECT_TRUE(valid_view[i]);
            }
            for (size_t i = 0; i < data.size(); ++i) {
                if (i < offset || i >= offset + size) {
                    EXPECT_TRUE(data[i]);
                }
                if (i < offset + 3 || i >= offset + 3 + size) {
                    EXPECT_FALSE(valid[i]);
                }
            }
        }
    }
}

void
PartialTracePredicate(const RowVector&, VectorPtr& result) {
    result = std::make_shared<ColumnVector>(
        MakeBitmap({true, false, true, true, false, true, false, true}),
        MakeBitmap({true, true, false, true, true, true, true, false}));
}

void
AllTracePredicate(const RowVector& args, VectorPtr& result) {
    const auto rows = args.childrens().empty() ? 8 : args.size();
    if (!args.childrens().empty()) {
        EXPECT_LE(rows, 3);
    }
    result = std::make_shared<ColumnVector>(TargetBitmap(rows, true),
                                            TargetBitmap(rows, true));
}

void
NoneTracePredicate(const RowVector&, VectorPtr& result) {
    result = std::make_shared<ColumnVector>(TargetBitmap(8, false),
                                            TargetBitmap(8, true));
}

class FilterBitsTraceTest : public testing::Test {
 protected:
    void
    SetUp() override {
        previous_provider_ =
            opentelemetry::trace::Provider::GetTracerProvider();
        previous_root_ = tracer::GetRootSpan();
        previous_enabled_ = tracer::IsTraceEnabled();
        previous_cache_enabled_ = ExprResCacheManager::IsEnabled();
        tracer::SetRootSpan(nullptr);
        tracer::TraceConfig config{};
        config.exporter = "stdout";
        config.sampleFraction = 1.0;
        tracer::initTelemetry(config);
        ExprResCacheManager::SetEnabled(false);
        ExprResCacheManager::Instance().Clear();

        auto schema = std::make_shared<Schema>();
        schema->set_primary_field_id(
            schema->AddDebugField("pk", DataType::INT64));
        const auto data = segcore::DataGen(schema, 8);
        segment_ = CreateSealedWithFieldDataLoaded(schema, data);
    }

    void
    TearDown() override {
        ExprResCacheManager::Instance().Clear();
        ExprResCacheManager::SetEnabled(previous_cache_enabled_);
        tracer::TraceConfig config{};
        config.exporter = previous_enabled_ ? "stdout" : "noop";
        tracer::initTelemetry(config);
        opentelemetry::trace::Provider::SetTracerProvider(previous_provider_);
        tracer::SetRootSpan(previous_root_);
    }

    std::string
    Run(expression::FilterFunctionPtr function,
        const std::vector<bool>& expected,
        bool batched = false,
        bool whole_cache = true,
        int64_t expected_materialization = -1) {
        std::vector<expr::TypedExprPtr> inputs;
        if (batched) {
            expr::ColumnInfo column(
                segment_->get_schema_snapshot()->get_primary_field_id().value(),
                DataType::INT64);
            inputs.push_back(std::make_shared<expr::ColumnExpr>(column));
        }
        auto predicate = std::make_shared<expr::CallExpr>(
            "filter_trace_test", inputs, function);
        auto logical = std::make_shared<plan::FilterBitsNode>(
            "filter", predicate, std::vector<plan::PlanNodePtr>{});
        auto config = std::make_shared<QueryConfig>(
            std::unordered_map<std::string, std::string>{
                {QueryConfig::kExprEvalBatchSize, "3"}});
        auto context = std::make_shared<QueryContext>("filter-trace",
                                                      segment_.get(),
                                                      8,
                                                      MAX_TIMESTAMP,
                                                      0,
                                                      0,
                                                      query::PlanOptions{},
                                                      config);
        context->set_read_snapshot(segment_->CaptureReadSnapshot());
        context->set_enable_expr_cache(whole_cache);
        auto task = Task::Create(
            "filter-trace", plan::PlanFragment(logical), 0, context);
        DriverContext driver(task, 0, 0, 0, 0);
        PhyFilterBitsNode node(0, &driver, logical);

        testing::internal::CaptureStdout();
        auto restore_stdout =
            folly::makeGuard([] { testing::internal::GetCapturedStdout(); });
        auto output = node.GetOutput();
        EXPECT_NE(output, nullptr);
        if (output != nullptr) {
            auto column =
                std::static_pointer_cast<ColumnVector>(output->child(0));
            EXPECT_EQ(ToVector(TargetBitmapView(column->GetRawData(),
                                                column->size())),
                      expected);
        }
        if (expected_materialization >= 0) {
            EXPECT_EQ(ExprResCacheManager::Instance().GetMaterializationBytes(),
                      expected_materialization);
            output.reset();
            EXPECT_EQ(ExprResCacheManager::Instance().GetMaterializationBytes(),
                      0);
        }
        EXPECT_EQ(node.GetOutput(), nullptr);
        auto provider = opentelemetry::trace::Provider::GetTracerProvider();
        if (auto* sdk =
                dynamic_cast<opentelemetry::sdk::trace::TracerProvider*>(
                    provider.get())) {
            EXPECT_TRUE(sdk->ForceFlush());
        }
        auto text = testing::internal::GetCapturedStdout();
        restore_stdout.dismiss();
        text.erase(
            std::remove_if(text.begin(),
                           text.end(),
                           [](unsigned char c) { return std::isspace(c); }),
            text.end());
        return text;
    }

    segcore::SegmentSealedUPtr segment_;
    opentelemetry::nostd::shared_ptr<opentelemetry::trace::TracerProvider>
        previous_provider_;
    std::shared_ptr<tracer::trace::Span> previous_root_;
    bool previous_enabled_;
    bool previous_cache_enabled_;
};

TEST_F(FilterBitsTraceTest, ReportsPredicateCountsIncludingNullExclusion) {
    const auto trace = Run(PartialTracePredicate,
                           {false, true, true, false, true, false, true, true});
    EXPECT_NE(trace.find("PhyFilterBitsNode::Execute"), std::string::npos);
    EXPECT_NE(
        trace.find("segment_id:" + std::to_string(segment_->get_segment_id())),
        std::string::npos);
    EXPECT_NE(trace.find("input_rows:8"), std::string::npos);
    EXPECT_EQ(trace.find("input_rows:"), trace.rfind("input_rows:"));
    EXPECT_NE(trace.find("passed_rows:3"), std::string::npos);
    EXPECT_TRUE(trace.find("cache_hit:false") != std::string::npos ||
                trace.find("cache_hit:0") != std::string::npos);
    EXPECT_NE(trace.find("prefetch_wait_us:"), std::string::npos);
    EXPECT_NE(trace.find("filter_scalar_work_us:"), std::string::npos);
}

TEST_F(FilterBitsTraceTest, ReportsAllAndNonePassing) {
    EXPECT_NE(Run(AllTracePredicate, std::vector<bool>(8, false))
                  .find("passed_rows:8"),
              std::string::npos);
    EXPECT_NE(Run(NoneTracePredicate, std::vector<bool>(8, true))
                  .find("passed_rows:0"),
              std::string::npos);
}

TEST_F(FilterBitsTraceTest, ReportsBatchedEvaluation) {
    EXPECT_NE(Run(AllTracePredicate, std::vector<bool>(8, false), true)
                  .find("passed_rows:8"),
              std::string::npos);
}

TEST_F(FilterBitsTraceTest, IncludesWholeFilterCacheHit) {
    CacheConfig config;
    config.mode = CacheMode::Memory;
    config.admission_threshold = 1;
    config.compression_enabled = false;
    ASSERT_TRUE(ExprResCacheManager::Instance().SetConfig(config));
    ExprResCacheManager::SetEnabled(true);
    const std::vector<bool> expected{
        false, true, true, false, true, false, true, true};
    Run(PartialTracePredicate, expected);
    const auto trace = Run(PartialTracePredicate, expected, false, true, 16);
    EXPECT_TRUE(trace.find("cache_hit:true") != std::string::npos ||
                trace.find("cache_hit:1") != std::string::npos);
    EXPECT_NE(trace.find("passed_rows:3"), std::string::npos);
    EXPECT_NE(trace.find("prefetch_wait_us:0"), std::string::npos);
    EXPECT_NE(trace.find("filter_scalar_work_us:0"), std::string::npos);
}

TEST_F(FilterBitsTraceTest, WholeFilterRequiresBothSwitches) {
    auto& cache = ExprResCacheManager::Instance();
    CacheConfig config;
    config.mode = CacheMode::Memory;
    config.admission_threshold = 1;
    ASSERT_TRUE(cache.SetConfig(config));
    const std::vector<bool> expected{
        false, true, true, false, true, false, true, true};
    // Global off still executes the predicate even when the request opts in.
    Run(PartialTracePredicate, expected);
    EXPECT_EQ(cache.GetEntryCount(), 0);
    ExprResCacheManager::SetEnabled(true);
    Run(PartialTracePredicate, expected, false, false);
    EXPECT_EQ(cache.GetEntryCount(), 0);
    Run(PartialTracePredicate, expected);
    EXPECT_EQ(cache.GetEntryCount(), 1);
    const auto bypass = Run(PartialTracePredicate, expected, false, false);
    EXPECT_TRUE(bypass.find("cache_hit:false") != std::string::npos ||
                bypass.find("cache_hit:0") != std::string::npos);
}

TEST_F(FilterBitsTraceTest, WholeFilterBudgetFailureReevaluatesPredicate) {
    auto& cache = ExprResCacheManager::Instance();
    CacheConfig config;
    config.mode = CacheMode::Memory;
    config.admission_threshold = 1;
    auto restore_budget = folly::makeGuard([&] {
        config.materialization_max_bytes =
            CacheConfig{}.materialization_max_bytes;
        EXPECT_TRUE(cache.SetConfig(config));
    });
    config.materialization_max_bytes = 1;
    ASSERT_TRUE(cache.SetConfig(config));
    ExprResCacheManager::SetEnabled(true);
    const std::vector<bool> expected{
        false, true, true, false, true, false, true, true};
    Run(PartialTracePredicate, expected);
    EXPECT_EQ(cache.GetEntryCount(), 1);
    const auto trace = Run(PartialTracePredicate, expected, false, true, 0);
    EXPECT_TRUE(trace.find("cache_hit:false") != std::string::npos ||
                trace.find("cache_hit:0") != std::string::npos);
}

TEST_F(FilterBitsTraceTest, DisabledTracingPreservesResultsWithoutSpans) {
    tracer::initTelemetry(tracer::TraceConfig{});
    EXPECT_FALSE(tracer::IsTraceEnabled());
    const auto trace = Run(PartialTracePredicate,
                           {false, true, true, false, true, false, true, true});
    EXPECT_EQ(trace.find("PhyFilterBitsNode::Execute"), std::string::npos);
}

class InFilterTraceTestSegment : public segcore::ChunkedSegmentSealedImpl {
 public:
    InFilterTraceTestSegment(SchemaPtr schema, int64_t segment_id)
        : ChunkedSegmentSealedImpl(schema,
                                   empty_index_meta,
                                   segcore::SegcoreConfig::default_config(),
                                   segment_id) {
    }

    void
    vector_search(SearchInfo& search_info,
                  const void* /* query_data */,
                  const size_t* /* query_offsets */,
                  int64_t query_count,
                  Timestamp /* timestamp */,
                  const BitsetView& bitset,
                  milvus::OpContext* /* op_context */,
                  SearchResult& output) const override {
        if (!bitset.is_bitmap()) {
            saw_in_filter_bitset_ = true;
        }
        output.total_nq_ = query_count;
        output.unity_topK_ = search_info.topk_;
        output.seg_offsets_.assign(query_count * search_info.topk_, 0);
        output.distances_.assign(query_count * search_info.topk_, 0.0f);
    }

    void
    prefetch_vector(milvus::OpContext* /* op_ctx */,
                    FieldId /* field_id */) const override {
        if (fail_prefetch_) {
            throw std::runtime_error("simulated vector prefetch failure");
        }
    }

    mutable bool saw_in_filter_bitset_{false};
    mutable bool fail_prefetch_{false};
};

class VectorSearchTraceTest : public testing::Test {
 protected:
    static constexpr int kDim = 16;
    static constexpr int64_t kRows = 8;
    static constexpr int64_t kTopK = 4;
    static constexpr int64_t kSegmentId = 424242;

    void
    SetUp() override {
        previous_provider_ =
            opentelemetry::trace::Provider::GetTracerProvider();
        previous_root_ = tracer::GetRootSpan();
        previous_enabled_ = tracer::IsTraceEnabled();
        previous_cache_enabled_ = ExprResCacheManager::IsEnabled();
        tracer::SetRootSpan(nullptr);
        tracer::TraceConfig config{};
        config.exporter = "stdout";
        config.sampleFraction = 1.0;
        tracer::initTelemetry(config);
        ExprResCacheManager::SetEnabled(false);
        ExprResCacheManager::Instance().Clear();

        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
        vec_fid_ = schema->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, kDim, knowhere::metric::L2);
        schema->set_primary_field_id(pk_fid);
        const auto data = segcore::DataGen(schema, kRows);
        segment_ =
            std::make_unique<InFilterTraceTestSegment>(schema, kSegmentId);
        LoadGeneratedDataIntoSegment(data, segment_.get());
    }

    void
    TearDown() override {
        ExprResCacheManager::Instance().Clear();
        ExprResCacheManager::SetEnabled(previous_cache_enabled_);
        tracer::TraceConfig config{};
        config.exporter = previous_enabled_ ? "stdout" : "noop";
        tracer::initTelemetry(config);
        opentelemetry::trace::Provider::SetTracerProvider(previous_provider_);
        tracer::SetRootSpan(previous_root_);
    }

    std::string
    RunSearchPipeline(expression::FilterFunctionPtr function,
                      bool simulate_in_filter_admitted,
                      bool request_in_filter = false,
                      bool fail_vector_prefetch = false) {
        expr::TypedExprPtr predicate = nullptr;
        std::vector<plan::PlanNodePtr> mvcc_sources;
        if (function != nullptr) {
            predicate = std::make_shared<expr::CallExpr>(
                "vector_search_trace_filter",
                std::vector<expr::TypedExprPtr>{},
                function);
            mvcc_sources.push_back(std::make_shared<plan::FilterBitsNode>(
                "filter", predicate, std::vector<plan::PlanNodePtr>{}));
        }
        auto mvcc =
            std::make_shared<plan::MvccNode>("mvcc", std::move(mvcc_sources));
        auto search_node = std::make_shared<plan::VectorSearchNode>(
            "vector_search", std::vector<plan::PlanNodePtr>{mvcc});

        query::PlaceholderGroup ph_group;
        query::Placeholder ph;
        ph.tag_ = "$0";
        ph.num_of_queries_ = 1;
        ph.blob_.resize(kDim * sizeof(float), 0);
        ph_group.emplace_back(std::move(ph));

        SearchInfo search_info;
        search_info.field_id_ = vec_fid_;
        search_info.metric_type_ = knowhere::metric::L2;
        search_info.topk_ = kTopK;
        search_info.round_decimal_ = -1;
        search_info.in_filter_execution =
            (function != nullptr) &&
            (simulate_in_filter_admitted || request_in_filter);

        auto context = std::make_shared<QueryContext>(
            "vector-search-trace", segment_.get(), kRows, MAX_TIMESTAMP);
        context->set_read_snapshot(segment_->CaptureReadSnapshot());
        context->set_search_info(search_info);
        context->set_placeholder_group(&ph_group);
        if (simulate_in_filter_admitted && predicate != nullptr) {
            context->has_scalar_filter = true;
            context->offset_predicate =
                std::make_shared<OffsetPredicate>(predicate, context.get());
        }

        const bool prev_prefetch = ENABLE_DRIVER_PREFETCH.load();
        auto restore_prefetch = folly::makeGuard([&]() {
            ENABLE_DRIVER_PREFETCH.store(prev_prefetch);
            segment_->fail_prefetch_ = false;
        });
        if (fail_vector_prefetch) {
            ENABLE_DRIVER_PREFETCH.store(true);
            segment_->fail_prefetch_ = true;
        }

        auto task = Task::Create(
            "vector-search-trace", plan::PlanFragment(search_node), 0, context);

        testing::internal::CaptureStdout();
        auto restore_stdout =
            folly::makeGuard([] { testing::internal::GetCapturedStdout(); });
        if (fail_vector_prefetch) {
            EXPECT_THROW(
                {
                    while (task->Next() != nullptr) {
                    }
                },
                std::runtime_error);
        } else {
            while (task->Next() != nullptr) {
            }
        }
        if (simulate_in_filter_admitted && predicate != nullptr) {
            EXPECT_FALSE(context->in_filter_fallback);
        }
        auto provider = opentelemetry::trace::Provider::GetTracerProvider();
        if (auto* sdk =
                dynamic_cast<opentelemetry::sdk::trace::TracerProvider*>(
                    provider.get())) {
            EXPECT_TRUE(sdk->ForceFlush());
        }
        auto text = testing::internal::GetCapturedStdout();
        restore_stdout.dismiss();
        text.erase(
            std::remove_if(text.begin(),
                           text.end(),
                           [](unsigned char c) { return std::isspace(c); }),
            text.end());
        return text;
    }

    FieldId vec_fid_;
    std::unique_ptr<InFilterTraceTestSegment> segment_;
    opentelemetry::nostd::shared_ptr<opentelemetry::trace::TracerProvider>
        previous_provider_;
    std::shared_ptr<tracer::trace::Span> previous_root_;
    bool previous_enabled_;
    bool previous_cache_enabled_;
};

TEST_F(VectorSearchTraceTest,
       InFilterSkipsFilterSpanAndEmitsSegmentIdOnVectorSearch) {
    const auto trace = RunSearchPipeline(PartialTracePredicate,
                                         /*simulate_in_filter_admitted=*/true);
    const auto seg_tag = "segment_id:" + std::to_string(kSegmentId);

    EXPECT_TRUE(segment_->saw_in_filter_bitset_);
    EXPECT_EQ(trace.find("PhyFilterBitsNode::Execute"), std::string::npos);
    EXPECT_NE(trace.find("PhyVectorSearchNode::Execute"), std::string::npos);
    EXPECT_NE(trace.find(seg_tag), std::string::npos);
    EXPECT_NE(trace.find("filter_strategy:in_filter"), std::string::npos);
    EXPECT_NE(trace.find("topk:4"), std::string::npos);
    EXPECT_NE(trace.find("result_count:4"), std::string::npos);
}

TEST_F(VectorSearchTraceTest,
       PreFilterFallbackAndUnfilteredEmitSegmentIdAndStrategy) {
    const auto seg_tag = "segment_id:" + std::to_string(kSegmentId);

    const auto pre_trace = RunSearchPipeline(
        PartialTracePredicate, /*simulate_in_filter_admitted=*/false);
    EXPECT_NE(pre_trace.find("PhyFilterBitsNode::Execute"), std::string::npos);
    EXPECT_NE(pre_trace.find("PhyVectorSearchNode::Execute"),
              std::string::npos);
    const auto first_seg = pre_trace.find(seg_tag);
    ASSERT_NE(first_seg, std::string::npos);
    EXPECT_NE(pre_trace.find(seg_tag, first_seg + seg_tag.size()),
              std::string::npos);
    EXPECT_NE(pre_trace.find("filter_strategy:pre_filter"), std::string::npos);
    EXPECT_NE(pre_trace.find("topk:4"), std::string::npos);
    EXPECT_NE(pre_trace.find("result_count:4"), std::string::npos);

    const auto fallback_trace =
        RunSearchPipeline(PartialTracePredicate,
                          /*simulate_in_filter_admitted=*/false,
                          /*request_in_filter=*/true);
    EXPECT_NE(fallback_trace.find("PhyFilterBitsNode::Execute"),
              std::string::npos);
    EXPECT_NE(fallback_trace.find("PhyVectorSearchNode::Execute"),
              std::string::npos);
    EXPECT_NE(fallback_trace.find("filter_strategy:pre_fallback"),
              std::string::npos);

    const auto empty_pre_trace = RunSearchPipeline(
        NoneTracePredicate, /*simulate_in_filter_admitted=*/false);
    EXPECT_NE(empty_pre_trace.find("PhyVectorSearchNode::Execute"),
              std::string::npos);
    EXPECT_NE(empty_pre_trace.find(seg_tag), std::string::npos);
    EXPECT_NE(empty_pre_trace.find("filter_strategy:pre_filter"),
              std::string::npos);
    EXPECT_NE(empty_pre_trace.find("result_count:0"), std::string::npos);

    const auto unfiltered_trace =
        RunSearchPipeline(nullptr, /*simulate_in_filter_admitted=*/false);
    EXPECT_EQ(unfiltered_trace.find("PhyFilterBitsNode::Execute"),
              std::string::npos);
    EXPECT_NE(unfiltered_trace.find("PhyVectorSearchNode::Execute"),
              std::string::npos);
    EXPECT_NE(unfiltered_trace.find(seg_tag), std::string::npos);
    EXPECT_NE(unfiltered_trace.find("filter_strategy:none"), std::string::npos);
    EXPECT_NE(unfiltered_trace.find("topk:4"), std::string::npos);
    EXPECT_NE(unfiltered_trace.find("result_count:4"), std::string::npos);
}

TEST_F(VectorSearchTraceTest,
       FailedVectorPrefetchPreservesSegmentAndStrategySpanWithoutCounting) {
    const double in_before =
        milvus::monitor::internal_core_search_filter_strategy_in_filter_total
            .Value();
    const auto trace = RunSearchPipeline(PartialTracePredicate,
                                         /*simulate_in_filter_admitted=*/true,
                                         /*request_in_filter=*/false,
                                         /*fail_vector_prefetch=*/true);
    const auto seg_tag = "segment_id:" + std::to_string(kSegmentId);
    EXPECT_NE(trace.find("PhyVectorSearchNode::Execute"), std::string::npos);
    EXPECT_NE(trace.find(seg_tag), std::string::npos);
    EXPECT_NE(trace.find("filter_strategy:in_filter"), std::string::npos);
    EXPECT_NE(trace.find("topk:4"), std::string::npos);
    EXPECT_DOUBLE_EQ(
        milvus::monitor::internal_core_search_filter_strategy_in_filter_total
                .Value() -
            in_before,
        0.0);
}

}  // namespace
}  // namespace exec
}  // namespace milvus
