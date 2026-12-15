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
#include <optional>
#include <ratio>
#include <utility>
#include <vector>

#include "bitset/sparse_policy.h"
#include "common/EasyAssert.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "exec/QueryContext.h"
#include "exec/expression/AlwaysTrueExpr.h"
#include "exec/expression/CompareExpr.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/RawExprCacheAdapter.h"
#include "expr/ITypeExpr.h"
#include "fmt/core.h"
#include "log/Log.h"
#include "monitor/Monitor.h"
#include "plan/PlanNode.h"
#include "prometheus/histogram.h"

namespace milvus {
namespace exec {

namespace {

ExprCacheSignature
BuildExprCacheKey(const plan::FilterBitsNode& filter,
                  QueryContext* query_context) {
    auto key = filter.filter()->CacheSignature().Derive(3);
    auto* segment =
        query_context != nullptr ? query_context->get_segment() : nullptr;
    if (segment != nullptr &&
        segment->get_schema_snapshot()->get_ttl_field_id().has_value()) {
        key = key.Derive(
                     segment->get_schema_snapshot()->get_ttl_field_id()->get())
                  .Derive(query_context->get_entity_ttl_physical_time_us());
    }
    return key;
}

bool
IsSinglePredicateRoot(const ExprPtr& expr) {
    if (expr == nullptr) {
        return false;
    }
    const Expr* current = expr.get();
    if (const auto* adapter =
            dynamic_cast<const RawExprCacheAdapter*>(current)) {
        current = adapter->wrapped_expr().get();
        if (current == nullptr) {
            return false;
        }
    }
    if (dynamic_cast<const PhyAlwaysTrueExpr*>(current) != nullptr) {
        return false;
    }
    return dynamic_cast<const SegmentExpr*>(current) != nullptr ||
           dynamic_cast<const PhyCompareFilterExpr*>(current) != nullptr;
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
               "PhyFilterBitsNode") {
    ExecContext* exec_context = operator_context_->get_exec_context();
    query_context_ = exec_context->get_query_context();
    std::vector<expr::TypedExprPtr> filters;
    filters.emplace_back(filter->filter());
    // This operator folds UNKNOWN predicate rows into the excluded set
    // (ConvertPredicateToFilteredBitset), i.e. it is a null-rejecting
    // consumer: let conjunctions in the predicate tree drop UNKNOWN rows
    // from their active sets early.
    exprs_ = std::make_unique<ExprSet>(
        filters, exec_context, /*null_rejecting=*/true);
    need_process_rows_ = query_context_->get_active_count();
    num_processed_rows_ = 0;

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
            return cached_output;
        }
    }

    tracer::AutoSpan span(
        "PhyFilterBitsNode::Execute", tracer::GetRootSpan(), true);
    tracer::AddEvent(fmt::format("input_rows: {}", need_process_rows_));

    exprs_->WaitPrefetch();

    std::chrono::high_resolution_clock::time_point scalar_start =
        std::chrono::high_resolution_clock::now();

    EvalCtx eval_ctx(operator_context_->get_exec_context());

    const int64_t segment_id =
        cache_segment != nullptr ? cache_segment->get_segment_id() : -1;
    const bool single_predicate = exprs_->exprs().size() == 1 &&
                                  IsSinglePredicateRoot(exprs_->exprs()[0]);
    std::optional<size_t> sparse_cap;
    if (single_predicate &&
        bitset::CanUseSparseBitsetUniverse(need_process_rows_, 0)) {
        sparse_cap =
            query_context_->query_config()->filter_map_config().ExceptionCap(
                need_process_rows_);
    }
    if (sparse_cap.has_value()) {
        LOG_DEBUG(
            "[SparseFilter] FilterBitsNode admit sparse policy: segment_id={} "
            "rows={} cap={} all_at_once={}",
            segment_id,
            need_process_rows_,
            *sparse_cap,
            exprs_->CanExecuteAllAtOnce());
    } else if (query_context_->query_config()->filter_map_config().enabled) {
        LOG_DEBUG(
            "[SparseFilter] FilterBitsNode skip sparse policy: segment_id={} "
            "rows={} single_predicate={}",
            segment_id,
            need_process_rows_,
            single_predicate);
    }

    TargetBitmap bitset;
    TargetBitmap valid_bitset;

    // optimization: if all expressions can be executed at once,
    // execute in a single pass and flip in-place to avoid bitmap copies.
    if (exprs_->CanExecuteAllAtOnce()) {
        tracer::AddEvent("expr_execute_all_at_once");
        exprs_->SetExecuteAllAtOnce();

        {
            std::optional<bitset::ScopedSparseBitsetPolicy> sparse_scope;
            if (sparse_cap.has_value()) {
                sparse_scope.emplace(
                    need_process_rows_, *sparse_cap, segment_id);
            }
            exprs_->Eval(0, 1, true, eval_ctx, results_);
        }
        AssertInfo(results_.size() == 1 && results_[0] != nullptr,
                   "PhyFilterBitsNode result size should be size one and not "
                   "be nullptr");
        auto col_vec = std::dynamic_pointer_cast<ColumnVector>(results_[0]);
        AssertInfo(col_vec && col_vec->IsBitmap(),
                   "PhyFilterBitsNode result should be bitmap ColumnVector");

        auto col_vec_size = col_vec->size();
        col_vec->ConvertToFilteredBitset();
        num_processed_rows_ = col_vec_size;

        AssertInfo(col_vec_size == need_process_rows_,
                   "bitset size: {}, need_process_rows_: {}",
                   col_vec_size,
                   need_process_rows_);

        if (sparse_cap.has_value()) {
            const auto& out_bm = col_vec->GetBitmap();
            LOG_DEBUG(
                "[SparseFilter] FilterBitsNode all-at-once finished: "
                "segment_id={} rows={} is_enumerable={} candidates={} cap={}",
                segment_id,
                col_vec_size,
                out_bm.is_enumerable_filtered(),
                col_vec_size - out_bm.count(),
                *sparse_cap);
        }

        if (can_use_cache) {
            RunExprCacheBestEffort([&]() {
                auto key = ExprCacheHelper::MakeKey(
                    cache_segment,
                    query_context_->get_read_snapshot().get(),
                    *expr_cache_key_);
                ExprResCacheManager::Value v;
                const auto& out_bm = col_vec->GetBitmap();
                v.result = std::make_shared<TargetBitmap>(
                    out_bm.is_sparse() ? out_bm.clone_dense() : out_bm.clone());
                v.valid_result =
                    std::make_shared<TargetBitmap>(col_vec_size, true);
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

        return std::make_shared<RowVector>(std::move(col_res));
    }

    if (sparse_cap.has_value()) {
        auto adaptive_filtered = TargetBitmap::Adaptive(
            need_process_rows_, /*default_bit=*/true, *sparse_cap, segment_id);
        while (num_processed_rows_ < need_process_rows_) {
            exprs_->Eval(0, 1, true, eval_ctx, results_);

            AssertInfo(
                results_.size() == 1 && results_[0] != nullptr,
                "PhyFilterBitsNode result size should be size one and not "
                "be nullptr");
            auto col_vec = std::dynamic_pointer_cast<ColumnVector>(results_[0]);
            if (!col_vec || !col_vec->IsBitmap()) {
                ThrowInfo(UnexpectedError,
                          "PhyFilterBitsNode result should be bitmap "
                          "ColumnVector");
            }
            auto col_vec_size = col_vec->size();
            TargetBitmapView view(col_vec->GetRawData(), col_vec_size);
            TargetBitmapView valid_view(col_vec->GetValidRawData(),
                                        col_vec_size);
            adaptive_filtered.AssignFilteredBatch(
                view, &valid_view, num_processed_rows_);
            num_processed_rows_ += col_vec_size;
        }

        AssertInfo(adaptive_filtered.size() == need_process_rows_,
                   "bitset size: {}, need_process_rows_: {}",
                   adaptive_filtered.size(),
                   need_process_rows_);

        LOG_DEBUG(
            "[SparseFilter] FilterBitsNode batched finished: segment_id={} "
            "rows={} is_enumerable={} candidates={} cap={}",
            segment_id,
            need_process_rows_,
            adaptive_filtered.is_enumerable_filtered(),
            need_process_rows_ - adaptive_filtered.count(),
            *sparse_cap);

        if (can_use_cache) {
            RunExprCacheBestEffort([&]() {
                auto key = ExprCacheHelper::MakeKey(
                    cache_segment,
                    query_context_->get_read_snapshot().get(),
                    *expr_cache_key_);
                ExprResCacheManager::Value v;
                v.result = std::make_shared<TargetBitmap>(
                    adaptive_filtered.is_sparse()
                        ? adaptive_filtered.clone_dense()
                        : adaptive_filtered.clone());
                v.valid_result =
                    std::make_shared<TargetBitmap>(need_process_rows_, true);
                v.active_count = need_process_rows_;
                ExprResCacheManager::Instance().Put(key, v);
            });
        }

        std::vector<VectorPtr> col_res;
        col_res.push_back(std::make_shared<ColumnVector>(
            std::move(adaptive_filtered), ColumnVector::AllValidTag{}));
        std::chrono::high_resolution_clock::time_point scalar_end =
            std::chrono::high_resolution_clock::now();
        double scalar_cost =
            std::chrono::duration<double, std::micro>(scalar_end - scalar_start)
                .count();
        milvus::monitor::internal_core_search_latency_scalar.Observe(
            scalar_cost / 1000);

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
    std::chrono::high_resolution_clock::time_point scalar_end =
        std::chrono::high_resolution_clock::now();
    double scalar_cost =
        std::chrono::duration<double, std::micro>(scalar_end - scalar_start)
            .count();
    milvus::monitor::internal_core_search_latency_scalar.Observe(scalar_cost /
                                                                 1000);

    return std::make_shared<RowVector>(std::move(col_res));
}

}  // namespace exec
}  // namespace milvus
