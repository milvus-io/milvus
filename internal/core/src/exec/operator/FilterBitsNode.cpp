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
#include "exec/operator/FilterBitsExecution.h"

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
#include "exec/expression/ExprCache.h"
#include "expr/ITypeExpr.h"
#include "fmt/core.h"
#include "monitor/Monitor.h"
#include "plan/PlanNode.h"
#include "prometheus/histogram.h"

namespace milvus {
namespace exec {

namespace {

ExprCacheSignature
BuildExprCacheKey(const ::milvus::plan::FilterBitsNode& filter,
                  QueryContext* query_context) {
    // Keep the excluded-row whole-filter bitmap distinct from predicate
    // bitmaps in the indexed (base) and raw (domains 1/2) leaf caches.
    auto key = filter.filter()->CacheSignature().Derive(3);
    if (query_context != nullptr) {
        auto schema = query_context->get_read_schema();
        if (schema->get_ttl_field_id().has_value()) {
            key = key.Derive(schema->get_ttl_field_id()->get())
                      .Derive(query_context->get_entity_ttl_physical_time_us());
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
    const std::shared_ptr<const ::milvus::plan::FilterBitsNode>& filter)
    : Operator(driverctx,
               filter->output_type(),
               operator_id,
               filter->id(),
               "PhyFilterBitsNode") {
    ExecContext* exec_context = operator_context_->get_exec_context();
    query_context_ = exec_context->get_query_context();
    need_process_rows_ = query_context_->get_active_count();
    num_processed_rows_ = 0;
    auto config = query_context_->query_config();
    auto* segment = query_context_->get_segment();
    if (config->enable_expr_execution_v2() && segment &&
        query_context_->get_struct_name().empty() &&
        !query_context_->bitset_is_element_level()) {
        auto context = std::make_shared<segcore::reader::ReadContext>();
        // Same request-scoped borrow as the legacy expressions: ExecuteTask
        // runs synchronously inside the caller's OpContext lifetime. Keep its
        // storage counters, trace context and cancellation token, not a copy.
        if (auto* op = query_context_->get_op_context())
            context->op_context =
                std::shared_ptr<OpContext>(op, [](OpContext*) {});
        context->checkpoint = [query = query_context_] {
            checkCancellation(query);
        };
        exec::plan::PhysicalPrepareOptions physical;
        physical.reorder = OPTIMIZE_EXPR_ENABLED.load();
        auto namespace_field =
            segment->get_schema_snapshot()->get_namespace_field_id();
        if (namespace_field)
            physical.namespace_field = namespace_field->get();
        physical.bind_index = access::MakeSegmentIndexBinding(
            *segment,
            query_context_->get_read_snapshot(),
            need_process_rows_,
            context,
            query_context_->get_plan_options().expr_use_json_stats);
        auto bind = access::MakeSegmentReaderBinding(
            *segment,
            query_context_->get_read_snapshot(),
            need_process_rows_,
            context->op_context.get());
        scalar_filter_ = FilterBitsExecution::TryCreateWithBinding(
            filter->filter(),
            CreateTTLFieldFilterExpression(query_context_),
            std::move(bind),
            need_process_rows_,
            config->get_expr_batch_size(),
            std::move(context),
            physical,
            segment->get_schema_snapshot());
        // No global cache on the experimental path. In particular, membership
        // summaries must never become cache keys. No legacy ExprSet is built.
        if (scalar_filter_)
            return;
    }
    std::vector<expr::TypedExprPtr> filters;
    filters.emplace_back(filter->filter());
    // This operator folds UNKNOWN predicate rows into the excluded set
    // (ConvertPredicateToFilteredBitset), i.e. it is a null-rejecting
    // consumer: let conjunctions in the predicate tree drop UNKNOWN rows
    // from their active sets early.
    exprs_ = std::make_unique<ExprSet>(
        filters, exec_context, /*null_rejecting=*/true);

    enable_expr_cache_ = query_context_->get_enable_expr_cache();
    if (enable_expr_cache_) {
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
                expr_cache_key_ = BuildExprCacheKey(*filter, query_context_);
            }
        });
        if (!cache_setup_completed) {
            enable_expr_cache_ = false;
            expr_cache_key_.reset();
        }
    }
}

PhyFilterBitsNode::~PhyFilterBitsNode() = default;

void
PhyFilterBitsNode::Close() {
    Operator::Close();
    if (exprs_)
        exprs_->Clear();
    if (scalar_filter_) {
        scalar_filter_.reset();
        num_processed_rows_ = need_process_rows_;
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
                                   double scalar_work_us,
                                   double prefetch_wait_us) {
        if (recording) {
            // The bitmap marks excluded rows, including UNKNOWN predicate
            // results. Injected TTL predicates are included; downstream
            // MVCC/delete visibility has not been applied yet.
            span.SetAttribute(
                "passed_rows",
                static_cast<int64_t>(filtered.size() - filtered.count()));
            span.SetAttribute("filter_scalar_work_us", scalar_work_us);
            span.SetAttribute("prefetch_wait_us", prefetch_wait_us);
        }
    };

    // Cache read: Stage 2 of two-stage search reuses the bitset cached by Stage 1.
    // Cache lives in the process-level ExprResCacheManager keyed by
    // (segment_id, snapshot generation, signature + dynamic filter context), so
    // cross-query reuse is automatic only when the effective predicate matches.
    auto* cache_segment = query_context_->get_segment();
    const bool can_use_cache =
        enable_expr_cache_ && expr_cache_key_.has_value() &&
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
                *expr_cache_key_);
            ExprResCacheManager::Value cached;
            cached.active_count = need_process_rows_;
            if (!ExprResCacheManager::Instance().Get(key, cached) ||
                cached.result == nullptr || cached.valid_result == nullptr ||
                cached.result->size() != need_process_rows_) {
                return;
            }

            std::vector<VectorPtr> col_res;
            // Get returns a private pair. Keep its lease with the returned
            // column while moving the bitmaps instead of cloning them again.
            col_res.push_back(ExprCacheHelper::MoveToColumn(
                cached.result, cached.valid_result));
            cached_output = std::make_shared<RowVector>(std::move(col_res));
            num_processed_rows_ = need_process_rows_;
        });
        if (cached_output != nullptr) {
            MarkFeature(
                query_context_->get_plan_options().feature_recorder.get(),
                FeatureBit::ExprCacheHit);
            if (recording) {
                span.SetAttribute("cache_hit", true);
                const auto cached = std::static_pointer_cast<ColumnVector>(
                    cached_output->child(0));
                record_result(
                    TargetBitmapView(cached->GetRawData(), cached->size()),
                    0.0,
                    0.0);
            }
            return cached_output;
        }
    }

    if (scalar_filter_) {
        const auto start = std::chrono::high_resolution_clock::now();
        auto output = scalar_filter_->GetOutput();
        const auto elapsed =
            std::chrono::duration<double, std::micro>(
                std::chrono::high_resolution_clock::now() - start)
                .count();
        milvus::monitor::internal_core_search_latency_scalar.Observe(elapsed /
                                                                     1000);
        // Only publish operator progress after the complete bitmap succeeds.
        num_processed_rows_ = need_process_rows_;
        return output;
    }

    const auto scalar_start = std::chrono::steady_clock::now();
    const auto record_evaluation = [&](TargetBitmapView filtered) {
        const auto elapsed_us =
            std::chrono::duration<double, std::micro>(
                std::chrono::steady_clock::now() - scalar_start)
                .count();
        const double wait_us = exprs_->expr(0)->PrefetchWaitMicros();
        const double scalar_us = std::max(0.0, elapsed_us - wait_us);
        milvus::monitor::internal_core_search_latency_scalar.Observe(scalar_us /
                                                                     1000);
        record_result(filtered, scalar_us, wait_us);
    };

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
                    *expr_cache_key_);
                ExprResCacheManager::Value v;
                v.result = std::make_shared<TargetBitmap>(view);
                v.valid_result = std::make_shared<TargetBitmap>(valid_view);
                v.active_count = need_process_rows_;
                ExprResCacheManager::Instance().Put(key, v);
            });
        }

        std::vector<VectorPtr> col_res;
        col_res.push_back(std::move(results_[0]));

        record_evaluation(view);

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
                *expr_cache_key_);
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
    record_evaluation(bitset_view);

    return std::make_shared<RowVector>(std::move(col_res));
}

}  // namespace exec
}  // namespace milvus
