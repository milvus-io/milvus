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

ExprCacheSignature
BuildExprCacheKey(const plan::FilterBitsNode& filter,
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

// A complete column starts on a word boundary. Fold UNKNOWN into the
// exclusion mask without scanning for all-valid or materializing validity.
void
ConvertPredicateToFilteredBitset(ColumnVector& column) {
    TargetBitmapView data(column.MutableRawData(), column.size());
    if (column.GetValidityKind() == ValidityKind::AllValid) {
        data.flip();
        return;
    }
    for (size_t i = 0; i < data.size_in_elements(); ++i) {
        data.data()[i] = ~(data.data()[i] & column.ValidityWord(i));
    }
    column.SetValidity({ValidityKind::AllValid});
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

    if (!query_context_->get_search_info().in_filter_execution) {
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

    // Keep the disabled path ahead of all snapshot, tree and key work.
    const bool two_stage = query_context_->get_enable_expr_cache();
    const auto epoch = two_stage ? 0 : ExprResCacheManager::WholeFilterEpoch();
    if ((!two_stage && epoch == 0) || !ExprResCacheManager::IsEnabled() ||
        need_process_rows_ == 0 || filter_node_ == nullptr) {
        return;
    }
    RunExprCacheBestEffort([&]() {
        auto* segment = query_context_->get_segment();
        const auto* snapshot = query_context_->get_read_snapshot().get();
        if (!ExprCacheHelper::HasCacheIdentity(segment, snapshot)) {
            return;
        }
        // A non-cacheable child (e.g. bloom_match) vetoes the entire tree.
        for (const auto& e : exprs_->exprs()) {
            if (e && !e->IsCacheable()) {
                return;
            }
        }
        cache_.emplace(
            FilterCache{ExprCacheHelper::MakeKey(
                            segment,
                            snapshot,
                            BuildExprCacheKey(*filter_node_, query_context_)),
                        epoch});
    });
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
    if (placeholders == nullptr || !info.in_filter_execution) {
        EnsureSequentialExprSetInitialized();
        return;
    }

    constexpr int32_t kDefaultExplicitSampleRows = 24;
    const bool is_explicit_hint = (info.auto_in_filter_sample_rows <= 0);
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
                               std::optional<double> sampled_ratio) {
        if (sampled_ratio.has_value()) {
            pred->SetEstimatedFilterRatio(
                static_cast<float>(std::clamp(*sampled_ratio, 0.0, 1.0)));
        }
        query_context_->offset_predicate = std::move(pred);
        cache_.reset();
        if (exprs_ != nullptr) {
            exprs_->Clear();
        }
    };

    if (preconditions_ok) {
        auto pred =
            std::make_shared<OffsetPredicate>(filter_expr_, query_context_);
        bool is_disk_index = false;
        if (is_explicit_hint) {
            if (pred->IsAdmissibleForExplicitInFilter() &&
                query_context_->get_segment()->SupportsFilterStrategy(
                    query_context_->get_op_context(),
                    info.field_id_,
                    FilterStrategy::In)) {
                const auto sampled_ratio =
                    pred->SampleFilterRatio(kDefaultExplicitSampleRows);
                commit_deferred(std::move(pred), sampled_ratio);
                return;
            }
        } else if (pred->PrepareForAutoSampling() &&
                   query_context_->get_segment()->SupportsFilterStrategy(
                       query_context_->get_op_context(),
                       info.field_id_,
                       FilterStrategy::In,
                       &is_disk_index)) {
            const auto sampled_ratio =
                pred->SampleFilterRatio(info.auto_in_filter_sample_rows);
            if (sampled_ratio.has_value() &&
                SegcoreEvaluateInFilterDecision(*sampled_ratio,
                                                need_process_rows_,
                                                info.topk_,
                                                is_disk_index)) {
                commit_deferred(std::move(pred), sampled_ratio);
                return;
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
    if (query_context_->get_search_info().in_filter_execution) {
        try {
            EnsureDeferredFilterAdmitted();
        } catch (...) {
            deferred_admission_checked_ = false;
            return;
        }
    }
    if (query_context_->offset_predicate == nullptr && exprs_ != nullptr) {
        if (cache_ && cache_->policy_epoch != 0) {
            checkCancellation(query_context_);
            LookupFilter();
            if (cache_ && cache_->output) {
                return;
            }
        }
        exprs_->PrefetchAsync(prefetch_pool);
    }
}

void
PhyFilterBitsNode::LookupFilter() {
    const bool ordinary = cache_->policy_epoch != 0;
    if (!ExprResCacheManager::IsEnabled() ||
        (ordinary &&
         cache_->policy_epoch != ExprResCacheManager::WholeFilterEpoch())) {
        cache_.reset();
        return;
    }
    if (!RunExprCacheBestEffort([&] {
            cache_->looked_up = true;
            ExprResCacheManager::Value cached;
            cached.active_count = need_process_rows_;
            const auto status = ExprResCacheManager::Instance().GetWithStatus(
                cache_->key, cached);
            if (status == ExprResCacheManager::LookupResult::Miss) {
                if (ordinary) {
                    milvus::monitor::internal_expr_cache_whole_filter_miss_total
                        .Increment();
                }
                return;
            }
            if (status != ExprResCacheManager::LookupResult::Hit) {
                // A materialization limit is not a new admission observation.
                cache_.reset();
                return;
            }
            std::vector<VectorPtr> columns;
            columns.push_back(ExprCacheHelper::MoveToColumn(
                cached.result, cached.valid_result));
            cache_->output = std::make_shared<RowVector>(std::move(columns));
            if (ordinary) {
                cache_->skip_prefetch = true;
                milvus::monitor::internal_expr_cache_whole_filter_hit_total
                    .Increment();
            }
        })) {
        cache_.reset();
    }
}

void
PhyFilterBitsNode::StoreFilter(TargetBitmapView data) {
    RunExprCacheBestEffort([&] {
        auto& manager = ExprResCacheManager::Instance();
        const auto epoch = cache_->policy_epoch;
        ExprResCacheManager::AdmissionTicket ticket;
        std::optional<ExprResCacheManager::MaterializationLease> lease;
        if (epoch != 0) {
            if (epoch != ExprResCacheManager::WholeFilterEpoch()) {
                return;
            }
            // Observe once per complete filter, before copying either bitmap.
            ticket = manager.ObserveMiss(cache_->key,
                                         need_process_rows_,
                                         SegmentType::Sealed,
                                         std::nullopt,
                                         epoch);
            if (!ticket.admitted) {
                return;
            }
            milvus::monitor::internal_expr_cache_whole_filter_admitted_total
                .Increment();
            lease = manager.TryAcquireMaterialization(need_process_rows_);
            if (!lease) {
                return;
            }
        }
        // Whole filters use frequency only, even when warm leaves make
        // evaluation cheaper than the leaf latency threshold.
        ExprResCacheManager::Value value;
        value.active_count = need_process_rows_;
        value.result = std::make_shared<TargetBitmap>(data);
        // The exclusion mask has already folded UNKNOWN into excluded rows.
        value.valid_result =
            std::make_shared<TargetBitmap>(need_process_rows_, true);
        if (epoch != 0) {
            manager.PutAdmitted(cache_->key, value, ticket);
        } else {
            manager.Put(cache_->key, value);
        }
    });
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

    if (cache_ && !cache_->looked_up) {
        LookupFilter();
    }
    if (cache_ && cache_->output) {
        num_processed_rows_ = need_process_rows_;
        auto cached_output = std::move(cache_->output);
        MarkFeature(query_context_->get_plan_options().feature_recorder.get(),
                    FeatureBit::ExprCacheHit);
        if (recording) {
            span.SetAttribute("cache_hit", true);
            const auto cached =
                std::static_pointer_cast<ColumnVector>(cached_output->child(0));
            record_result(
                TargetBitmapView(cached->GetRawData(), cached->size()),
                0.0,
                0.0);
        }
        return cached_output;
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
        ConvertPredicateToFilteredBitset(*col_vec);
        num_processed_rows_ = col_vec_size;

        AssertInfo(col_vec_size == need_process_rows_,
                   "bitset size: {}, need_process_rows_: {}",
                   col_vec_size,
                   need_process_rows_);

        if (cache_) {
            StoreFilter(view);
        }

        std::vector<VectorPtr> col_res;
        col_res.push_back(std::move(results_[0]));

        record_evaluation(view);

        return std::make_shared<RowVector>(std::move(col_res));
    }

    // The loop appends one batch at a time until the bitmaps cover the
    // remaining rows. Appending past capacity reallocates to the exact new
    // size and copies the whole prefix, so reserve the final size once.
    const auto rows_to_process = static_cast<size_t>(
        std::max<int64_t>(need_process_rows_ - num_processed_rows_, 0));
    bitset.reserve(rows_to_process);
    valid_bitset.reserve(rows_to_process);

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

    if (cache_) {
        StoreFilter(bitset_view);
    }

    std::vector<VectorPtr> col_res;
    col_res.push_back(std::make_shared<ColumnVector>(std::move(bitset),
                                                     std::move(valid_bitset)));
    record_evaluation(bitset_view);

    return std::make_shared<RowVector>(std::move(col_res));
}

}  // namespace exec
}  // namespace milvus
