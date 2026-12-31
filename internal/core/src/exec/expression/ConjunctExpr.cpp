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

#include "ConjunctExpr.h"

#include <folly/ScopeGuard.h>
#include <algorithm>
#include <cassert>
#include <optional>

#include "LikeConjunctExpr.h"
#include "RawExprCacheAdapter.h"
#include "UnaryExpr.h"
#include "common/EasyAssert.h"
#include "common/Tracer.h"
#include "common/ValueOp.h"
#include "exec/QueryContext.h"
#include "exec/expression/Utils.h"
#include "fmt/core.h"
#include "opentelemetry/trace/span.h"

namespace milvus {
namespace exec {

DataType
PhyConjunctFilterExpr::ResolveType(const std::vector<DataType>& inputs) {
    AssertInfo(
        inputs.size() > 0,
        fmt::format(
            "Conjunct expressions expect at least one argument, received: {}",
            inputs.size()));

    for (const auto& type : inputs) {
        AssertInfo(
            type == DataType::BOOL,
            fmt::format("Conjunct expressions expect BOOLEAN, received: {}",
                        type));
    }
    return DataType::BOOL;
}

TargetBitmap
PhyConjunctFilterExpr::BuildActiveBitmap(const ColumnVectorPtr& vec) {
    // Rows that still need the following expressions.
    //
    // For AND: TRUE or NULL rows still need evaluation; only definite FALSE
    //   can stop (NULL AND FALSE = FALSE, so a NULL row can still change).
    //   With a null-rejecting consumer, NULL is already equivalent to FALSE
    //   downstream, so NULL rows are dropped too and only TRUE rows stay
    //   active — restoring the pre-3VL early exit for UNKNOWN-heavy batches.
    // For OR: FALSE or NULL rows still need evaluation; only definite TRUE
    //   can stop. A NULL row can still become TRUE (NULL OR TRUE = TRUE),
    //   so null-rejection does not shrink the active set for OR.
    const size_t size = vec->size();
    const auto* data = vec->BitmapWords();
    TargetBitmap active(size);
    for (size_t i = 0; i < active.size_in_elements(); ++i) {
        const auto valid = vec->ValidityWord(i);
        active.data()[i] =
            is_and_ ? (null_rejecting_ ? data[i] & valid : data[i] | ~valid)
                    : ~(data[i] & valid);
    }
    return active;
}

void
PhyConjunctFilterExpr::SkipFollowingExprs(int start) {
    for (int i = start; i < input_order_.size(); ++i) {
        inputs_[input_order_[i]]->MoveCursor();
    }
}

void
PhyConjunctFilterExpr::Eval(EvalCtx& context, VectorPtr& result) {
    tracer::AutoSpan span(
        "PhyConjunctFilterExpr::Eval", tracer::GetRootSpan(), true);
    span.SetAttribute("is_and", is_and_);

    auto* explain = context.get_exec_context() == nullptr
                        ? nullptr
                        : context.get_exec_context()->get_explain().get();
    EvalCtx::BitmapInput inherited_bitmap;
#ifndef NDEBUG
    std::optional<TargetBitmap> borrowed_snapshot;
#endif
    bool has_result = false;
    auto restore_bitmap =
        folly::makeGuard([&context, &inherited_bitmap, &has_result] {
            if (has_result) {
                context.set_bitmap_input(std::move(inherited_bitmap));
            }
        });

    if (input_order_.empty()) {
        input_order_.resize(inputs_.size());
        for (size_t i = 0; i < inputs_.size(); i++) {
            input_order_[i] = i;
        }
    }

    auto has_input_offset = context.get_offset_input() != nullptr;
    if (!like_batch_initialized_ && is_and_ && like_indices_.size() > 1) {
        like_batch_initialized_ = true;
        // Collect LIKE expressions that can use ngram index at runtime.
        // The batch-ngram path evaluates whole batches, so it cannot be
        // used with an offset input; ngram_exprs then stays empty and the
        // else branch below erases the input_order_ slot reserved at
        // compile time. Deciding here — once, in every mode — keeps the
        // invariant that each input_order_ entry has a backing expression
        // in inputs_ before anything indexes inputs_ with it. (An
        // instance's offset mode is fixed for its lifetime, so no later
        // call could have used the batch path anyway.)
        std::vector<std::shared_ptr<PhyUnaryRangeFilterExpr>> ngram_exprs;
        std::vector<ExprPtr> ngram_sources;
        // The fused batch path evaluates eligible LIKE leaves through a shared
        // Phase 1 candidate bitmap and refines survivors sequentially in
        // Phase 2 per batch, attributing funnel row counts without disabling
        // fusion when explain is active.
        if (!has_input_offset) {
            for (size_t idx : like_indices_) {
                auto source = inputs_[idx];
                auto input = source;
                if (auto cached =
                        std::dynamic_pointer_cast<RawExprCacheAdapter>(input);
                    cached) {
                    input = cached->wrapped_expr();
                }
                auto unary_expr =
                    std::dynamic_pointer_cast<PhyUnaryRangeFilterExpr>(input);
                if (unary_expr) {
                    unary_expr->EnsureExecPathDetermined();
                }
                if (unary_expr && unary_expr->CanUseNgramIndex()) {
                    ngram_exprs.push_back(unary_expr);
                    ngram_sources.push_back(std::move(source));
                    batch_ngram_indices_.insert(idx);
                }
            }
        }

        // Create PhyLikeConjunctExpr and add to inputs_ if we have >= 2 eligible
        if (ngram_exprs.size() >= 2) {
            auto active_count = ngram_exprs[0]->GetActiveCount();
            // The driver may have selected all-at-once execution before this
            // runtime node exists. Inherit its inputs' effective batch size.
            auto batch_size = ngram_exprs[0]->GetNextBatchSize();
            // A parent may have skipped earlier batches, which only moved the
            // inputs' cursors.
            auto start_pos = ngram_exprs[0]->GetCurrentPosition();
            auto like_conjunct =
                std::make_shared<PhyLikeConjunctExpr>(std::move(ngram_exprs),
                                                      op_ctx_,
                                                      active_count,
                                                      batch_size,
                                                      start_pos,
                                                      std::move(ngram_sources));
            inputs_.push_back(like_conjunct);
        } else {
            batch_ngram_indices_.clear();
            // Remove the like_conjunct index from input_order_ since we're not
            // creating the batch expression. The index was reserved at compile
            // time but the PhyLikeConjunctExpr is not being created at runtime.
            auto original_size = inputs_.size();
            input_order_.erase(std::remove_if(input_order_.begin(),
                                              input_order_.end(),
                                              [original_size](size_t idx) {
                                                  return idx >= original_size;
                                              }),
                               input_order_.end());
        }
    }

    // Position of the last entry that will actually be evaluated: trailing
    // batch-ngram entries are skipped in the loop and must not force a
    // useless active-bitmap build after the real last input.
    size_t last_eval_pos = input_order_.size();
    for (size_t i = input_order_.size(); i-- > 0;) {
        if (batch_ngram_indices_.count(input_order_[i]) == 0) {
            last_eval_pos = i;
            break;
        }
    }

    for (size_t i = 0; i < input_order_.size(); ++i) {
        size_t idx = input_order_[i];

        // Skip expressions already executed via batch ngram
        if (batch_ngram_indices_.count(idx)) {
            continue;
        }

        VectorPtr input_result;
        EvalChildWithExplain(inputs_[idx], context, input_result, explain);
#ifndef NDEBUG
        if (borrowed_snapshot) {
            auto parent = GetColumnVector(result);
            TargetBitmapView current(parent->GetRawData(), parent->size());
            assert(*borrowed_snapshot == current &&
                   "child modified the borrowed AND mask");
            borrowed_snapshot.reset();
        }
#endif

        ColumnVectorPtr all_flat_result;
        if (!has_result) {
            // The first input needs the parent's mask in context. Take it only
            // after that input succeeds, then restore its storage on every exit.
            inherited_bitmap = context.take_bitmap_input();
            has_result = true;
            result = input_result;
            all_flat_result = GetColumnVector(result);
        } else {
            auto input_flat_result = GetColumnVector(input_result);
            all_flat_result = GetColumnVector(result);
            if (is_and_) {
                common::ThreeValuedLogicOp::And(
                    all_flat_result, input_flat_result, null_rejecting_);
            } else {
                common::ThreeValuedLogicOp::Or(
                    all_flat_result, input_flat_result, null_rejecting_);
            }
        }

        // The last evaluated expression needs neither a skip decision nor a
        // bitmap input for a successor.
        if (i == last_eval_pos) {
            break;
        }

        // Build the active-row bitmap once per input: it decides the
        // batch-level early exit, and the same bitmap becomes the row-level
        // input of the next expression.
        const auto inherited_view = inherited_bitmap.view();
        // Without an inherited mask an all-valid AND accumulator is
        // already the active set. It outlives the next child's read-only Eval.
        const bool borrow =
            is_and_ && inherited_view.empty() &&
            all_flat_result->GetValidityKind() == ValidityKind::AllValid;
        auto active_rows =
            borrow
                ? EvalCtx::BitmapInput(TargetBitmapView(
                      all_flat_result->GetRawData(), all_flat_result->size()))
                : EvalCtx::BitmapInput(BuildActiveBitmap(all_flat_result));
        auto active_view = active_rows.view();
        // Never reactivate rows outside the parent's candidates.
        if (!inherited_view.empty()) {
            active_view.inplace_and(inherited_view, active_view.size());
        }
        if (active_view.none()) {
            if (!has_input_offset) {
                SkipFollowingExprs(i + 1);
            }
            return;
        }
#ifndef NDEBUG
        if (borrow) {
            borrowed_snapshot.emplace(active_view);
        }
#endif
        context.set_bitmap_input(std::move(active_rows));
    }
}

}  //namespace exec
}  // namespace milvus
