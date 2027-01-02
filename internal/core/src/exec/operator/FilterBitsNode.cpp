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
#include "log/Log.h"
#include "monitor/Monitor.h"
#include "plan/PlanNode.h"
#include "prometheus/histogram.h"
#include "segcore/segcore_init_c.h"

namespace milvus {
namespace exec {

namespace {

ExprCacheSignature
DeriveIndexHintsForCacheKey(ExprCacheSignature key,
                            const query::PlanOptions& opts) {
    if (opts.index_hints.empty()) {
        return key;
    }
    std::vector<IndexHintOption> sorted = opts.index_hints;
    // Sort across distinct fields while keeping intra-field hint priority order.
    std::stable_sort(sorted.begin(),
                     sorted.end(),
                     [](const IndexHintOption& a, const IndexHintOption& b) {
                         return a.field_id < b.field_id;
                     });
    // Dedicated domain separator + strict flag so strict hits only reuse
    // entries that passed strict validation on this immutable generation.
    constexpr uint64_t kIndexHintsCacheDomain = 0x49445848494E5453ULL;
    key = key.Derive(kIndexHintsCacheDomain)
              .Derive(opts.index_hint_strict ? uint64_t{1} : uint64_t{0});
    for (const auto& hint : sorted) {
        key = key.Derive(static_cast<uint64_t>(hint.field_id))
                  .Derive(static_cast<uint64_t>(hint.index_id));
    }
    return key;
}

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
        key = DeriveIndexHintsForCacheKey(std::move(key),
                                          query_context->get_plan_options());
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

    if (!query_context_->get_search_info().in_filter_execution ||
        !query_context_->get_plan_options().index_hints.empty()) {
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
            expr_cache_key_.reset();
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
    if (placeholders == nullptr) {
        EnsureSequentialExprSetInitialized();
        return;
    }
    query_context_->has_scalar_filter = true;
    if (query_context_->offset_predicate != nullptr) {
        return;
    }
    const auto* segment = query_context_->get_segment();
    const int64_t seg_id = segment != nullptr ? segment->get_segment_id() : -1;
    const auto& info = query_context_->get_search_info();
    if (!info.in_filter_execution) {
        LOG_DEBUG(
            "[in_filter] segment={} mode=none decision=pre_filter "
            "reason=not_requested rows={} topk={}",
            seg_id,
            need_process_rows_,
            info.topk_);
        EnsureSequentialExprSetInitialized();
        return;
    }

    constexpr int32_t kDefaultExplicitSampleRows = 24;
    const bool is_explicit_hint = (info.auto_in_filter_sample_rows <= 0);
    const bool has_index_hints =
        !query_context_->get_plan_options().index_hints.empty();
    const auto schema = query_context_->get_read_schema();
    const auto vec_type = (*schema)[info.field_id_].get_data_type();
    const bool supported_vec_type = vec_type == DataType::VECTOR_FLOAT ||
                                    vec_type == DataType::VECTOR_FLOAT16 ||
                                    vec_type == DataType::VECTOR_BFLOAT16 ||
                                    vec_type == DataType::VECTOR_INT8;
    const bool preconditions_ok =
        !has_index_hints && need_process_rows_ > 0 && segment != nullptr &&
        segment->type() == SegmentType::Sealed && placeholders->size() == 1 &&
        !placeholders->front().element_level_ &&
        !schema->get_ttl_field_id().has_value() && supported_vec_type &&
        !info.iterator_v2_info_.has_value() &&
        info.group_by_field_ids_.empty() && !info.materialized_view_involved &&
        filter_expr_ != nullptr;

    std::optional<bool> is_disk_index;
    std::optional<double> logged_ratio;
    const char* reject_reason =
        has_index_hints ? "index_hints_present" : "precondition_blocked";
    const auto format_is_disk = [&]() -> const char* {
        if (!is_disk_index.has_value()) {
            return "unknown";
        }
        return *is_disk_index ? "true" : "false";
    };

    auto commit_deferred = [&](std::shared_ptr<OffsetPredicate> pred,
                               std::optional<double> sampled_ratio) {
        if (sampled_ratio.has_value()) {
            pred->SetEstimatedFilterRatio(
                static_cast<float>(std::clamp(*sampled_ratio, 0.0, 1.0)));
        }
        query_context_->offset_predicate = std::move(pred);
        enable_expr_cache_ = false;
        expr_cache_key_.reset();
        if (exprs_ != nullptr) {
            exprs_->Clear();
        }
        LOG_DEBUG(
            "[in_filter] segment={} mode={} decision=in_filter "
            "reason=admitted sampled_filter_ratio={:.4f} rows={} topk={} "
            "is_disk={}",
            seg_id,
            is_explicit_hint ? "explicit" : "auto",
            sampled_ratio.value_or(-1.0),
            need_process_rows_,
            info.topk_,
            format_is_disk());
    };

    if (preconditions_ok) {
        auto pred =
            std::make_shared<OffsetPredicate>(filter_expr_, query_context_);
        bool disk = false;
        if (is_explicit_hint) {
            if (!pred->IsAdmissibleForExplicitInFilter()) {
                reject_reason = "expr_or_column_ineligible";
            } else if (!segment->SupportsFilterStrategy(
                           query_context_->get_op_context(),
                           info.field_id_,
                           FilterStrategy::In,
                           &disk)) {
                reject_reason = "index_unsupported";
            } else {
                is_disk_index = disk;
                const auto sampled_ratio =
                    pred->SampleFilterRatio(kDefaultExplicitSampleRows);
                commit_deferred(std::move(pred), sampled_ratio);
                return;
            }
        } else {
            if (!pred->PrepareForAutoSampling()) {
                reject_reason = "expr_or_column_ineligible";
            } else if (!segment->SupportsFilterStrategy(
                           query_context_->get_op_context(),
                           info.field_id_,
                           FilterStrategy::In,
                           &disk)) {
                reject_reason = "index_unsupported";
            } else {
                is_disk_index = disk;
                logged_ratio =
                    pred->SampleFilterRatio(info.auto_in_filter_sample_rows);
                if (!logged_ratio.has_value()) {
                    reject_reason = "sample_unavailable";
                } else if (!SegcoreEvaluateInFilterDecision(*logged_ratio,
                                                            need_process_rows_,
                                                            info.topk_,
                                                            disk)) {
                    reject_reason = "policy_rejected";
                } else {
                    commit_deferred(std::move(pred), logged_ratio);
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
    query_context_->in_filter_fallback = true;
    LOG_DEBUG(
        "[in_filter] segment={} mode={} decision=pre_fallback reason={} "
        "sampled_filter_ratio={:.4f} rows={} topk={} is_disk={}",
        seg_id,
        is_explicit_hint ? "explicit" : "auto",
        reject_reason,
        logged_ratio.value_or(-1.0),
        need_process_rows_,
        info.topk_,
        format_is_disk());
}

void
PhyFilterBitsNode::PrefetchAsync(
    const std::shared_ptr<folly::CPUThreadPoolExecutor> prefetch_pool) {
    if (query_context_->get_search_info().in_filter_execution &&
        query_context_->get_plan_options().index_hints.empty()) {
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

        if (can_use_cache) {
            RunExprCacheBestEffort([&]() {
                auto key = ExprCacheHelper::MakeKey(
                    cache_segment,
                    query_context_->get_read_snapshot().get(),
                    *expr_cache_key_);
                ExprResCacheManager::Value v;
                v.result = std::make_shared<TargetBitmap>(view);
                v.valid_result =
                    std::make_shared<TargetBitmap>(col_vec_size, true);
                v.active_count = need_process_rows_;
                ExprResCacheManager::Instance().Put(key, v);
            });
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
