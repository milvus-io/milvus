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

#include "exec/expression/RawExprCacheAdapter.h"

#include <algorithm>
#include <chrono>
#include <memory>
#include <utility>

#include "common/EasyAssert.h"

namespace milvus {
namespace exec {

namespace {

ExprPtr
DecorateOne(const ExprPtr& expr,
            milvus::OpContext* op_ctx,
            bool enable_cache_write) {
    if (expr == nullptr) {
        return expr;
    }

    // Decoration happens after the normal optimizer, so replacing children no
    // longer interferes with its concrete-expression dynamic casts.
    for (auto& input : expr->GetInputsRef()) {
        input = DecorateOne(input, op_ctx, enable_cache_write);
    }

    auto segment_expr = std::dynamic_pointer_cast<SegmentExpr>(expr);
    if (segment_expr == nullptr || !segment_expr->IsResultCacheAllowed() ||
        !segment_expr->SupportsRawExprCache() || !segment_expr->IsCacheable()) {
        return expr;
    }
    const auto* segment = segment_expr->GetSegment();
    if (segment == nullptr ||
        !ExprResCacheManager::Instance().CanCacheSegment(segment->type())) {
        return expr;
    }
    auto adapter = std::make_shared<RawExprCacheAdapter>(
        std::move(segment_expr), op_ctx, enable_cache_write);
    // The adapter is the node execution explain sees when it counts the rows a
    // leaf was handed and matched; it must carry the plan node's identity, which
    // was assigned to the wrapped expression at compile time.
    adapter->SetExprId(adapter->wrapped_expr()->expr_id());
    if (auto* rec = adapter->wrapped_expr()->explain_recorder();
        rec != nullptr) {
        adapter->SetExplainRecorder(rec);
    }
    return adapter;
}

}  // namespace

RawExprCacheAdapter::RawExprCacheAdapter(std::shared_ptr<SegmentExpr> input,
                                         milvus::OpContext* op_ctx,
                                         bool enable_cache_write)
    : Expr(DataType::BOOL, {}, "RawExprCacheAdapter", op_ctx),
      input_(std::move(input)),
      enable_cache_write_(enable_cache_write) {
    AssertInfo(input_ != nullptr,
               "RawExprCacheAdapter requires a SegmentExpr input");
    explain_ = input_->explain_recorder();
    explain_slot_ = input_->explain_slot();
}

void
RawExprCacheAdapter::EnsureLookup(bool on_prefetch_thread) {
    std::call_once(lookup_once_, [this, on_prefetch_thread]() {
        state_.lookup_state = LookupState::Ineligible;
        try {
            if (!ExprResCacheManager::IsEnabled() || !input_->IsCacheable() ||
                !input_->HasExprCacheIdentity() ||
                input_->GetActiveCount() <= 0) {
                return;
            }

            const auto* segment = input_->GetSegment();
            auto& manager = ExprResCacheManager::Instance();
            // Path selection publishes the reader inspected by SupportsRawExprCache().
            if (segment == nullptr ||
                !manager.CanCacheSegment(segment->type()) ||
                input_->GetExecPath(on_prefetch_thread) !=
                    ExprExecPath::RawData ||
                !input_->SupportsRawExprCache()) {
                return;
            }

            const bool track_lookup = on_prefetch_thread &&
                                      explain_ != nullptr &&
                                      explain_slot_ != nullptr;
            const auto lookup_start =
                track_lookup ? std::chrono::steady_clock::now()
                             : std::chrono::steady_clock::time_point{};
            state_.key.emplace(input_->MakeExprCacheKey(
                input_->GetSignatureForRawExprCache()));
            ExprResCacheManager::Value cached;
            cached.active_count = input_->GetActiveCount();
            const auto lookup = manager.GetWithStatus(*state_.key, cached);
            if (track_lookup) {
                const auto lookup_ns =
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - lookup_start)
                        .count();
                if (lookup_ns > 0) {
                    ExplainRecorder::AddSlotPrefetchNs(explain_slot_,
                                                       lookup_ns);
                }
            }
            if (lookup == ExprResCacheManager::LookupResult::Hit &&
                cached.result != nullptr && cached.valid_result != nullptr &&
                cached.result->size() ==
                    static_cast<size_t>(cached.active_count) &&
                cached.valid_result->size() ==
                    static_cast<size_t>(cached.active_count)) {
                state_.result = std::move(cached.result);
                state_.valid_result = std::move(cached.valid_result);
                state_.lookup_state = LookupState::Hit;
                return;
            }
            if (lookup == ExprResCacheManager::LookupResult::ResourceLimit) {
                // Cache materialization is optional. Run the wrapped evaluator
                // batch by batch without turning pressure into a cache miss and
                // allocating another full-segment capture pair.
                state_.lookup_state = LookupState::Ineligible;
                return;
            }
            state_.lookup_state = LookupState::Miss;
        } catch (...) {
            // Expression caching is best-effort. The wrapped evaluator remains
            // the source of truth and will surface any real evaluation error.
            state_.key.reset();
            state_.result.reset();
            state_.valid_result.reset();
            state_.lookup_state = LookupState::Ineligible;
        }
    });
}

bool
RawExprCacheAdapter::TryServeCacheHit(EvalCtx& context, VectorPtr& result) {
    if (state_.lookup_state != LookupState::Hit) {
        return false;
    }
    const auto abandon_hit = [this]() {
        state_.result.reset();
        state_.valid_result.reset();
        state_.lookup_state = LookupState::Ineligible;
    };

    auto* offsets = context.get_offset_input();
    if (offsets != nullptr) {
        if (offsets->empty()) {
            result = nullptr;
            return true;
        }
        if (!state_.result || !state_.valid_result) {
            // A preceding whole-segment output may have taken the pair.
            abandon_hit();
            return false;
        }
        try {
            result = input_->GatherCachedResultByOffsets(
                *state_.result, *state_.valid_result, *offsets);
            MarkFeature(input_->feature_recorder(), FeatureBit::ExprCacheHit);
            return true;
        } catch (...) {
            abandon_hit();
            return false;
        }
    }

    const auto active_count = input_->GetActiveCount();
    const auto actual_rows =
        std::min(input_->GetNextBatchSize(),
                 std::max<int64_t>(active_count - state_.sequential_pos, 0));
    if (actual_rows == 0) {
        result = nullptr;
        return true;
    }

    ColumnVectorPtr sliced_result;
    try {
        if (state_.sequential_pos == 0 && actual_rows == active_count) {
            sliced_result = ExprCacheHelper::MoveToColumn(
                std::move(state_.result), std::move(state_.valid_result));
        } else {
            TargetBitmap sliced;
            TargetBitmap sliced_valid;
            sliced.append(*state_.result, state_.sequential_pos, actual_rows);
            sliced_valid.append(
                *state_.valid_result, state_.sequential_pos, actual_rows);
            sliced_result = std::make_shared<ColumnVector>(
                std::move(sliced), std::move(sliced_valid));
        }
    } catch (...) {
        abandon_hit();
        return false;
    }

    MarkFeature(input_->feature_recorder(), FeatureBit::ExprCacheHit);
    state_.sequential_pos += actual_rows;
    input_->MoveCursor();
    result = std::move(sliced_result);
    return true;
}

void
RawExprCacheAdapter::EnsureAdmission(EvalCtx& context) {
    if (state_.admission_checked || state_.lookup_state != LookupState::Miss ||
        !state_.key.has_value()) {
        return;
    }

    state_.admission_checked = true;
    if (!enable_cache_write_) {
        return;
    }
    try {
        const auto* segment = input_->GetSegment();
        auto& manager = ExprResCacheManager::Instance();
        if (segment == nullptr) {
            AbortCapture();
            return;
        }

        const auto active_count = input_->GetActiveCount();
        state_.admission_ticket =
            manager.ObserveMiss(*state_.key, active_count, segment->type());
        if (!state_.admission_ticket->admitted) {
            return;
        }

        const auto& bitmap_input = context.get_bitmap_input();
        const bool unmasked = bitmap_input.empty() || bitmap_input.all();
        if (!state_.full_coverage_possible || state_.sequential_pos != 0 ||
            context.get_offset_input() != nullptr || !unmasked) {
            AbortCapture();
            return;
        }

        auto capture_lease = manager.TryAcquireMaterialization(active_count);
        if (!capture_lease.has_value()) {
            AbortCapture();
            return;
        }
        state_.capture_lease.emplace(std::move(*capture_lease));
        state_.captured_result.reserve(active_count);
        state_.captured_valid_result.reserve(active_count);
        state_.capturing = true;
    } catch (...) {
        AbortCapture();
    }
}

void
RawExprCacheAdapter::AbortCapture() {
    state_.capturing = false;
    state_.full_coverage_possible = false;
    state_.captured_result = TargetBitmap{};
    state_.captured_valid_result = TargetBitmap{};
    state_.capture_lease.reset();
}

void
RawExprCacheAdapter::CaptureResult(EvalCtx& context,
                                   int64_t start_pos,
                                   bool input_was_unmasked,
                                   size_t bitmap_input_size,
                                   int64_t elapsed_us,
                                   const VectorPtr& result) {
    const bool has_offset_input = context.get_offset_input() != nullptr;
    if (result == nullptr) {
        if (!has_offset_input &&
            state_.sequential_pos < input_->GetActiveCount()) {
            AbortCapture();
        }
        return;
    }

    auto column = std::dynamic_pointer_cast<ColumnVector>(result);
    if (column == nullptr || !column->IsBitmap()) {
        AbortCapture();
        return;
    }

    const auto result_size = column->size();
    if (!has_offset_input) {
        state_.sequential_pos += result_size;
    }

    if (!state_.capturing) {
        return;
    }

    const auto active_count = input_->GetActiveCount();
    if (has_offset_input || !input_was_unmasked ||
        (bitmap_input_size != 0 &&
         bitmap_input_size != static_cast<size_t>(result_size)) ||
        start_pos != static_cast<int64_t>(state_.captured_result.size()) ||
        start_pos + result_size > active_count) {
        AbortCapture();
        return;
    }

    try {
        TargetBitmapView result_view(column->GetRawData(), result_size);
        TargetBitmapView valid_view(column->GetValidRawData(), result_size);
        state_.captured_result.append(result_view);
        state_.captured_valid_result.append(valid_view);
        state_.eval_duration_us += std::max<int64_t>(elapsed_us, 1);
        TryPutCapturedResult();
    } catch (...) {
        // Capturing is an optional side effect. Allocation or bitmap-copy
        // failures must not replace the result already produced by input_.
        AbortCapture();
    }
}

void
RawExprCacheAdapter::TryPutCapturedResult() {
    if (!enable_cache_write_ || !state_.capturing || state_.put_attempted ||
        !state_.admission_ticket.has_value() || !state_.key.has_value()) {
        return;
    }

    const auto active_count = input_->GetActiveCount();
    if (state_.captured_result.size() != static_cast<size_t>(active_count) ||
        state_.captured_valid_result.size() !=
            static_cast<size_t>(active_count)) {
        return;
    }

    state_.put_attempted = true;
    state_.capturing = false;
    state_.full_coverage_possible = false;

    try {
        ExprResCacheManager::Value value;
        value.result =
            std::make_shared<TargetBitmap>(std::move(state_.captured_result));
        value.valid_result = std::make_shared<TargetBitmap>(
            std::move(state_.captured_valid_result));
        value.active_count = active_count;
        value.eval_duration_us =
            state_.prefetch_duration_us + state_.eval_duration_us;
        ExprResCacheManager::Instance().PutAdmitted(
            *state_.key, value, *state_.admission_ticket);
    } catch (...) {
        // Cache writes must not affect the query result already produced by the
        // wrapped expression.
    }
    // Release any buffers that were not moved because allocation or cache
    // insertion threw before returning the materialization reservation.
    state_.captured_result = TargetBitmap{};
    state_.captured_valid_result = TargetBitmap{};
    state_.capture_lease.reset();
}

void
RawExprCacheAdapter::Eval(EvalCtx& context, VectorPtr& result) {
    const auto* offsets = context.get_offset_input();
    const bool has_offset_input = offsets != nullptr;
    SetHasOffsetInput(has_offset_input);
    if (has_offset_input && !prefetch_future_) {
        input_->SetHasOffsetInput(true);
    }
    WaitPrefetch();
    // A cache hit bypasses input_->Eval(), so mirror the offset mode that the
    // wrapped evaluator would otherwise record for its MoveCursor() guard.
    input_->SetHasOffsetInput(has_offset_input);
    if (has_offset_input && offsets->empty()) {
        result = nullptr;
        return;
    }

    EnsureLookup();
    const bool had_hit = state_.lookup_state == LookupState::Hit;
    if (TryServeCacheHit(context, result)) {
        if (explain_ != nullptr && result != nullptr) {
            input_->FlushSyncPrepareNs();
            input_->RecordCachedExplainDecision();
        }
        return;
    }
    if (had_hit) {
        // Serving the private cached pair failed. Prefetch was skipped for
        // the hit, so prepare the real evaluator before falling back.
        input_->PrefetchOnCurrentThread();
    }

    if (state_.lookup_state != LookupState::Miss) {
        input_->Eval(context, result);
        return;
    }

    EnsureAdmission(context);
    const auto start_pos = state_.sequential_pos;
    bool input_was_unmasked = true;
    size_t bitmap_input_size = 0;
    if (state_.capturing) {
        const auto& bitmap_input = context.get_bitmap_input();
        input_was_unmasked = bitmap_input.empty() || bitmap_input.all();
        bitmap_input_size = bitmap_input.size();
        if (context.get_offset_input() != nullptr || !input_was_unmasked ||
            start_pos != static_cast<int64_t>(state_.captured_result.size())) {
            AbortCapture();
        }
    }

    const bool measure = state_.capturing;
    std::chrono::steady_clock::time_point eval_start;
    if (measure) {
        eval_start = std::chrono::steady_clock::now();
    }
    try {
        input_->Eval(context, result);
    } catch (...) {
        AbortCapture();
        throw;
    }
    const auto elapsed_us =
        measure ? std::chrono::duration_cast<std::chrono::microseconds>(
                      std::chrono::steady_clock::now() - eval_start)
                      .count()
                : 0;
    if (measure) {
        CaptureResult(context,
                      start_pos,
                      input_was_unmasked,
                      bitmap_input_size,
                      elapsed_us,
                      result);
    }
}

void
RawExprCacheAdapter::MoveCursor() {
    if (!has_offset_input_) {
        const auto rows = input_->GetNextBatchSize();
        if (rows > 0) {
            const auto active_count = input_->GetActiveCount();
            state_.sequential_pos =
                std::min(active_count, state_.sequential_pos + rows);
            AbortCapture();
        }
    }
    input_->MoveCursor();
}

bool
RawExprCacheAdapter::SupportOffsetInput() {
    return input_->SupportOffsetInput();
}

std::string
RawExprCacheAdapter::ToString() const {
    return input_->ToString();
}

bool
RawExprCacheAdapter::CanExecuteAllAtOnce() const {
    return input_->CanExecuteAllAtOnce();
}

void
RawExprCacheAdapter::SetExecuteAllAtOnce() {
    input_->SetExecuteAllAtOnce();
}

bool
RawExprCacheAdapter::ConsumesBitmapInput() const {
    return input_->ConsumesBitmapInput();
}

bool
RawExprCacheAdapter::IsSource() const {
    return input_->IsSource();
}

void
RawExprCacheAdapter::MarkNullRejecting() {
    input_->MarkNullRejecting();
}

bool
RawExprCacheAdapter::IsCacheable() const {
    return input_->IsCacheable();
}

int64_t
RawExprCacheAdapter::GrowingTextCoveredRowEnd() const {
    return input_->GrowingTextCoveredRowEnd();
}

bool
RawExprCacheAdapter::CanUseNestedIndex() const {
    return input_->CanUseNestedIndex();
}

std::optional<milvus::expr::ColumnInfo>
RawExprCacheAdapter::GetColumnInfo() const {
    return input_->GetColumnInfo();
}

bool
RawExprCacheAdapter::UsesHintedIndex() const {
    return input_ != nullptr && input_->UsesHintedIndex();
}

void
RawExprCacheAdapter::CollectIndexAccesses(std::vector<IndexAccess>& out) const {
    if (input_ != nullptr) {
        input_->CollectIndexAccesses(out);
    }
}

void
RawExprCacheAdapter::PrefetchAsync(
    const std::shared_ptr<folly::CPUThreadPoolExecutor> prefetch_pool) {
    auto self =
        std::static_pointer_cast<RawExprCacheAdapter>(shared_from_this());
    prefetch_future_.emplace(folly::via(prefetch_pool.get(), [self]() {
        if (self->op_ctx_ != nullptr &&
            self->op_ctx_->cancellation_token.isCancellationRequested()) {
            return;
        }
        self->EnsureLookup(/*on_prefetch_thread=*/true);
        if (self->state_.lookup_state != LookupState::Hit) {
            const bool measure_prefetch =
                self->state_.lookup_state == LookupState::Miss;
            // Measure where the work executes: WaitPrefetch() observes only
            // whatever wait remains when the Driver eventually joins it.
            const auto prefetch_start =
                measure_prefetch ? std::chrono::steady_clock::now()
                                 : std::chrono::steady_clock::time_point{};
            self->input_->PrefetchOnCurrentThread(/*on_prefetch_thread=*/true);
            if (measure_prefetch) {
                self->state_.prefetch_duration_us = std::max<int64_t>(
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now() - prefetch_start)
                        .count(),
                    1);
            }
        }
    }));
}

void
RawExprCacheAdapter::WaitPrefetch() {
    if (prefetch_future_.has_value()) {
        JoinPrefetch(prefetch_future_);
    }
    input_->WaitPrefetch();
}

int64_t
RawExprCacheAdapter::PrefetchWaitNs() const {
    return Expr::PrefetchWaitNs() + input_->PrefetchWaitNs();
}

void
DecorateRawExprCache(std::vector<ExprPtr>& exprs,
                     milvus::OpContext* op_ctx,
                     bool enable_cache_write) {
    for (auto& expr : exprs) {
        ExprPtr decorated = expr;
        RunExprCacheBestEffort([&]() {
            decorated = DecorateOne(expr, op_ctx, enable_cache_write);
        });
        expr = std::move(decorated);
    }
}

}  // namespace exec
}  // namespace milvus
