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

#include "FilterBitsNode.h"

#include <algorithm>
#include <chrono>
#include <ratio>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "exec/QueryContext.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/OffsetPredicate.h"
#include "exec/expression/ExprCache.h"
#include "expr/ITypeExpr.h"
#include "fmt/core.h"
#include "monitor/Monitor.h"
#include "plan/PlanNode.h"
#include "prometheus/histogram.h"
#include "segcore/segcore_init_c.h"

namespace milvus {
namespace exec {

namespace {

std::string
BuildExprCacheKey(const plan::FilterBitsNode& filter,
                  QueryContext* query_context) {
    auto key = filter.ToString();
    if (query_context != nullptr) {
        auto schema = query_context->get_read_schema();
        if (schema->get_ttl_field_id().has_value()) {
            key += fmt::format(
                "|entity_ttl_field:{}|entity_ttl_physical_time_us:{}",
                schema->get_ttl_field_id()->get(),
                query_context->get_entity_ttl_physical_time_us());
        }
    }
    return key;
}

}  // namespace

bool
ConvertPredicateToFilteredBitset(TargetBitmapView data,
                                 TargetBitmapView valid,
                                 const size_t size) {
    // FilterBitsNode outputs a filtered-row bitset: 1 means excluded. A SQL-style
    // predicate passes only when it is definitely TRUE, so UNKNOWN/NULL must be
    // excluded together with FALSE.
    if (valid.all()) {
        data.flip();
        return true;
    }

    data.inplace_and(valid, size);
    data.flip();
    valid.set();
    return false;
}

PhyFilterBitsNode::PhyFilterBitsNode(
    int32_t operator_id,
    DriverContext* driverctx,
    const std::shared_ptr<const plan::FilterBitsNode>& filter)
    : Operator(driverctx,
               filter->output_type(),
               operator_id,
               filter->id(),
               "PhyFilterBitsNode"),
      filter_node_(filter),
      filter_expr_(filter->filter()) {
    ExecContext* exec_context = operator_context_->get_exec_context();
    query_context_ = exec_context->get_query_context();
    need_process_rows_ = query_context_->get_active_count();
    num_processed_rows_ = 0;

    if (!query_context_->get_search_info().inner_iterative_filter) {
        EnsureSequentialExprSetInitialized();
    }
}

void
PhyFilterBitsNode::EnsureSequentialExprSetInitialized() {
    if (exprs_ != nullptr || filter_expr_ == nullptr) {
        return;
    }
    ExecContext* exec_context = operator_context_->get_exec_context();
    std::vector<expr::TypedExprPtr> filters;
    filters.emplace_back(filter_expr_);
    // This operator folds UNKNOWN predicate rows into the excluded set
    // (ConvertPredicateToFilteredBitset), i.e. it is a null-rejecting
    // consumer: let conjunctions in the predicate tree drop UNKNOWN rows
    // from their active sets early.
    exprs_ = std::make_unique<ExprSet>(
        filters, exec_context, /*null_rejecting=*/true);

    enable_expr_cache_ = query_context_->get_enable_expr_cache();
    if (enable_expr_cache_ && filter_node_ != nullptr) {
        const bool cache_setup_completed = RunExprCacheBestEffort([&]() {
            // Only cache the predicate result when EVERY expression in it is
            // cacheable. A bloom_match subtree is non-cacheable (its slim
            // ToString cache key cannot distinguish distinct filter blobs),
            // and that propagates up, so a predicate containing bloom_match is
            // never cached and can never reuse another query's bitmap.
            for (const auto& e : exprs_->exprs()) {
                if (e && !e->IsCacheable()) {
                    enable_expr_cache_ = false;
                    break;
                }
            }
            if (enable_expr_cache_) {
                expr_cache_key_ =
                    BuildExprCacheKey(*filter_node_, query_context_);
            }
        });
        if (!cache_setup_completed) {
            enable_expr_cache_ = false;
            expr_cache_key_.clear();
        }
    }
}

void
PhyFilterBitsNode::EnsureDeferredFilterAdmitted() {
    if (deferred_admission_checked_) {
        return;
    }
    deferred_admission_checked_ = true;
    milvus::exec::checkCancellation(query_context_);

    const auto* placeholders = query_context_->get_placeholder_group();
    const auto& info = query_context_->get_search_info();
    if (placeholders == nullptr || !info.inner_iterative_filter) {
        EnsureSequentialExprSetInitialized();
        return;
    }

    const bool is_explicit_hint = (info.auto_iterative_sample_rows <= 0);
    const auto schema = query_context_->get_read_schema();
    const auto vec_type = (*schema)[info.field_id_].get_data_type();
    const bool supported_vec_type = vec_type == DataType::VECTOR_FLOAT ||
                                    vec_type == DataType::VECTOR_FLOAT16 ||
                                    vec_type == DataType::VECTOR_BFLOAT16 ||
                                    vec_type == DataType::VECTOR_INT8;
    const bool preconditions_ok =
        query_context_->offset_predicate == nullptr && need_process_rows_ > 0 &&
        query_context_->get_segment()->type() == SegmentType::Sealed &&
        placeholders->size() == 1 && !placeholders->front().element_level_ &&
        !schema->get_ttl_field_id().has_value() && supported_vec_type &&
        !info.iterative_filter_execution &&
        !info.iterator_v2_info_.has_value() &&
        info.group_by_field_ids_.empty() && !info.materialized_view_involved &&
        filter_expr_ != nullptr;

    auto commit_deferred = [&](std::shared_ptr<OffsetPredicate> pred,
                               double multiplier,
                               std::string vec_index_type,
                               bool vec_refine_enabled) {
        if (multiplier > 0.0) {
            query_context_->deferred_search_multiplier = multiplier;
        }
        query_context_->deferred_vector_index_type = std::move(vec_index_type);
        query_context_->deferred_vector_refine_enabled = vec_refine_enabled;
        query_context_->offset_predicate = std::move(pred);
        enable_expr_cache_ = false;
        expr_cache_key_.clear();
        if (exprs_ != nullptr) {
            exprs_->Clear();
        }
    };

    if (preconditions_ok) {
        auto pred =
            std::make_shared<OffsetPredicate>(filter_expr_, query_context_);
        std::string vec_index_type;
        bool vec_refine_enabled = false;
        if (is_explicit_hint) {
            if (pred->IsAdmissibleForExplicitIterative() &&
                query_context_->get_segment()->SupportsFilterStrategy(
                    query_context_->get_op_context(),
                    info.field_id_,
                    knowhere::FilterStrategy::Iterative,
                    &vec_index_type,
                    &vec_refine_enabled)) {
                commit_deferred(std::move(pred),
                                0.0,
                                std::move(vec_index_type),
                                vec_refine_enabled);
                return;
            }
        } else {
            const auto sampled_ratio =
                pred->SampleFilterRatio(info.auto_iterative_sample_rows);
            if (sampled_ratio.has_value()) {
                const double multiplier =
                    SegcoreEvaluateIterativeMultiplier(*sampled_ratio);
                if (multiplier > 0.0 &&
                    query_context_->get_segment()->SupportsFilterStrategy(
                        query_context_->get_op_context(),
                        info.field_id_,
                        knowhere::FilterStrategy::Iterative,
                        &vec_index_type,
                        &vec_refine_enabled)) {
                    commit_deferred(std::move(pred),
                                    multiplier,
                                    std::move(vec_index_type),
                                    vec_refine_enabled);
                    return;
                }
            }
        }
    }

    // Smoothly fall back to normal pre-filtering on segments whose physical
    // form does not support deferred row-level evaluation (e.g. Growing
    // segments, unindexed small Sealed segments, pure INVERTED without raw
    // column chunks, or high sampled filter ratio).
    EnsureSequentialExprSetInitialized();
}

void
PhyFilterBitsNode::PrefetchAsync(
    const std::shared_ptr<folly::CPUThreadPoolExecutor> prefetch_pool) {
    if (query_context_->get_search_info().inner_iterative_filter) {
        try {
            EnsureDeferredFilterAdmitted();
        } catch (...) {
            deferred_admission_checked_ = false;
            return;
        }
    }
    if (query_context_->offset_predicate == nullptr && exprs_ != nullptr) {
        exprs_->PrefetchAsync(prefetch_pool);
    }
}

void
PhyFilterBitsNode::AddInput(RowVectorPtr& input) {
    input_ = std::move(input);
}

bool
PhyFilterBitsNode::AllInputProcessed() {
    if (num_processed_rows_ == need_process_rows_) {
        input_ = nullptr;
        return true;
    }
    return false;
}

bool
PhyFilterBitsNode::IsFinished() {
    return AllInputProcessed();
}

RowVectorPtr
PhyFilterBitsNode::GetOutput() {
    milvus::exec::checkCancellation(query_context_);

    if (AllInputProcessed()) {
        return nullptr;
    }

    EnsureDeferredFilterAdmitted();

    if (query_context_->offset_predicate != nullptr) {
        // Leave the visibility mask to the normal MVCC operator.
        num_processed_rows_ = need_process_rows_;
        return std::make_shared<RowVector>(
            std::vector<VectorPtr>{std::make_shared<ColumnVector>(
                TargetBitmap(need_process_rows_),
                TargetBitmap(need_process_rows_, true))});
    }
    tracer::AutoSpan span(
        "PhyFilterBitsNode::Execute", tracer::GetRootSpan(), true);
    const bool recording =
        tracer::IsTraceEnabled() && span.GetSpan()->IsRecording();
    if (recording) {
        span.SetAttribute("input_rows", need_process_rows_);
        span.SetAttribute("cache_hit", false);
        if (const auto* segment = query_context_->get_segment()) {
            span.SetAttribute("segment_id", segment->get_segment_id());
        }
    }
    const auto record_result = [&](TargetBitmapView filtered,
                                   double scalar_work_us) {
        if (recording) {
            // The bitmap marks excluded rows, including UNKNOWN predicate
            // results. Injected TTL predicates are included; downstream
            // MVCC/delete visibility has not been applied yet.
            span.SetAttribute(
                "passed_rows",
                static_cast<int64_t>(filtered.size() - filtered.count()));
            span.SetAttribute("filter_scalar_work_us", scalar_work_us);
        }
    };

    // Cache read: Stage 2 of two-stage search reuses the bitset cached by Stage 1.
    // Cache lives in the process-level ExprResCacheManager keyed by
    // (segment_id, FilterBitsNode signature + dynamic filter context), so
    // cross-query reuse is automatic only when the effective predicate matches.
    auto* cache_segment = query_context_->get_segment();
    const bool can_use_cache =
        enable_expr_cache_ && !expr_cache_key_.empty() &&
        ExprCacheHelper::HasCacheIdentity(
            cache_segment, query_context_->get_read_snapshot().get()) &&
        cache_segment->type() == SegmentType::Sealed &&
        ExprResCacheManager::IsEnabled();
    if (can_use_cache) {
        RowVectorPtr cached_output;
        RunExprCacheBestEffort([&]() {
            auto key = ExprCacheHelper::MakeKey(
                cache_segment,
                query_context_->get_read_snapshot().get(),
                expr_cache_key_);
            ExprResCacheManager::Value cached;
            cached.active_count = need_process_rows_;
            if (!ExprResCacheManager::Instance().Get(key, cached) ||
                cached.result == nullptr ||
                cached.result->size() != need_process_rows_) {
                return;
            }

            std::vector<VectorPtr> col_res;
            col_res.push_back(std::make_shared<ColumnVector>(
                cached.result->clone(),
                cached.valid_result ? cached.valid_result->clone()
                                    : TargetBitmap(need_process_rows_, true)));
            cached_output = std::make_shared<RowVector>(std::move(col_res));
            num_processed_rows_ = need_process_rows_;
        });
        if (cached_output != nullptr) {
            MarkFeature(
                query_context_->get_plan_options().feature_recorder.get(),
                FeatureBit::ExprCacheHit);
            if (recording) {
                span.SetAttribute("cache_hit", true);
                span.SetAttribute("prefetch_wait_us", 0.0);
                const auto cached = std::static_pointer_cast<ColumnVector>(
                    cached_output->child(0));
                record_result(
                    TargetBitmapView(cached->GetRawData(), cached->size()),
                    0.0);
            }
            return cached_output;
        }
    }

    const auto prefetch_start = recording
                                    ? std::chrono::steady_clock::now()
                                    : std::chrono::steady_clock::time_point{};
    exprs_->WaitPrefetch();
    if (recording) {
        span.SetAttribute("prefetch_wait_us",
                          std::chrono::duration<double, std::micro>(
                              std::chrono::steady_clock::now() - prefetch_start)
                              .count());
    }

    std::chrono::high_resolution_clock::time_point scalar_start =
        std::chrono::high_resolution_clock::now();

    EvalCtx eval_ctx(operator_context_->get_exec_context());

    TargetBitmap bitset;
    TargetBitmap valid_bitset;

    // optimization: if all expressions can be executed at once,
    // execute in a single pass and flip in-place to avoid bitmap copies.
    if (exprs_->CanExecuteAllAtOnce()) {
        tracer::AddEvent("expr_execute_all_at_once");
        exprs_->SetExecuteAllAtOnce();

        exprs_->Eval(0, 1, true, eval_ctx, results_);
        AssertInfo(results_.size() == 1 && results_[0] != nullptr,
                   "PhyFilterBitsNode result size should be size one and not "
                   "be nullptr");
        auto col_vec = std::dynamic_pointer_cast<ColumnVector>(results_[0]);
        AssertInfo(col_vec && col_vec->IsBitmap(),
                   "PhyFilterBitsNode result should be bitmap ColumnVector");

        auto col_vec_size = col_vec->size();
        TargetBitmapView view(col_vec->GetRawData(), col_vec_size);
        TargetBitmapView valid_view(col_vec->GetValidRawData(), col_vec_size);
        ConvertPredicateToFilteredBitset(view, valid_view, col_vec_size);
        num_processed_rows_ = col_vec_size;

        AssertInfo(col_vec_size == need_process_rows_,
                   "bitset size: {}, need_process_rows_: {}",
                   col_vec_size,
                   need_process_rows_);

        if (can_use_cache) {
            RunExprCacheBestEffort([&]() {
                auto key = ExprCacheHelper::MakeKey(
                    cache_segment,
                    query_context_->get_read_snapshot().get(),
                    expr_cache_key_);
                ExprResCacheManager::Value v;
                v.result = std::make_shared<TargetBitmap>(view);
                v.valid_result = std::make_shared<TargetBitmap>(valid_view);
                v.active_count = need_process_rows_;
                ExprResCacheManager::Instance().Put(key, v);
            });
        }

        std::vector<VectorPtr> col_res;
        col_res.push_back(std::move(results_[0]));

        std::chrono::high_resolution_clock::time_point scalar_end =
            std::chrono::high_resolution_clock::now();
        double scalar_cost =
            std::chrono::duration<double, std::micro>(scalar_end - scalar_start)
                .count();
        milvus::monitor::internal_core_search_latency_scalar.Observe(
            scalar_cost / 1000);
        record_result(view, scalar_cost);

        return std::make_shared<RowVector>(std::move(col_res));
    }

    while (num_processed_rows_ < need_process_rows_) {
        exprs_->Eval(0, 1, true, eval_ctx, results_);

        AssertInfo(results_.size() == 1 && results_[0] != nullptr,
                   "PhyFilterBitsNode result size should be size one and not "
                   "be nullptr");

        if (auto col_vec =
                std::dynamic_pointer_cast<ColumnVector>(results_[0])) {
            if (col_vec->IsBitmap()) {
                auto col_vec_size = col_vec->size();
                TargetBitmapView view(col_vec->GetRawData(), col_vec_size);
                bitset.append(view);
                TargetBitmapView valid_view(col_vec->GetValidRawData(),
                                            col_vec_size);
                valid_bitset.append(valid_view);
                num_processed_rows_ += col_vec_size;
            } else {
                ThrowInfo(UnexpectedError,
                          "PhyFilterBitsNode result should be bitmap");
            }
        } else {
            ThrowInfo(UnexpectedError,
                      "PhyFilterBitsNode result should be ColumnVector");
        }
    }
    TargetBitmapView bitset_view(bitset);
    TargetBitmapView valid_bitset_view(valid_bitset);
    ConvertPredicateToFilteredBitset(
        bitset_view, valid_bitset_view, bitset.size());

    AssertInfo(bitset.size() == need_process_rows_,
               "bitset size: {}, need_process_rows_: {}",
               bitset.size(),
               need_process_rows_);
    Assert(valid_bitset.size() == need_process_rows_);

    // Cache write: clone bitset into ExprResCacheManager — Stage 1 of two-stage
    // search. Must clone before move since Stage 1 still owns the bitset for
    // the ColumnVector return value below.
    if (can_use_cache) {
        RunExprCacheBestEffort([&]() {
            auto key = ExprCacheHelper::MakeKey(
                cache_segment,
                query_context_->get_read_snapshot().get(),
                expr_cache_key_);
            ExprResCacheManager::Value v;
            v.result = std::make_shared<TargetBitmap>(bitset.clone());
            v.valid_result =
                std::make_shared<TargetBitmap>(valid_bitset.clone());
            v.active_count = need_process_rows_;
            ExprResCacheManager::Instance().Put(key, v);
        });
    }

    // num_processed_rows_ = need_process_rows_;
    std::vector<VectorPtr> col_res;
    col_res.push_back(std::make_shared<ColumnVector>(std::move(bitset),
                                                     std::move(valid_bitset)));
    std::chrono::high_resolution_clock::time_point scalar_end =
        std::chrono::high_resolution_clock::now();
    double scalar_cost =
        std::chrono::duration<double, std::micro>(scalar_end - scalar_start)
            .count();
    milvus::monitor::internal_core_search_latency_scalar.Observe(scalar_cost /
                                                                 1000);
    record_result(bitset_view, scalar_cost);

    return std::make_shared<RowVector>(std::move(col_res));
}

}  // namespace exec
}  // namespace milvus
