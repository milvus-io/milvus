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

#include "ElementFilterBitsNode.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <functional>
#include <ratio>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "bitset/bitset.h"
#include "bitset/detail/element_vectorized.h"
#include "common/StructElementOffsets.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/Schema.h"
#include "common/Tracer.h"
#include "common/Utils.h"
#include "exec/QueryContext.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Utils.h"
#include "expr/ITypeExpr.h"
#include "fmt/core.h"
#include "folly/FBVector.h"
#include "monitor/Monitor.h"
#include "plan/PlanNode.h"
#include "prometheus/histogram.h"
#include "segcore/SegmentInterface.h"

namespace milvus {
namespace exec {

const double DOC_HIT_RATIO_THRESHOLD_HIGH = 0.01;
const double DOC_HIT_RATIO_THRESHOLD_LOW = 0.002;

PhyElementFilterBitsNode::PhyElementFilterBitsNode(
    int32_t operator_id,
    DriverContext* driverctx,
    const std::shared_ptr<const plan::ElementFilterBitsNode>&
        element_filter_bits_node)
    : Operator(driverctx,
               element_filter_bits_node->output_type(),
               operator_id,
               element_filter_bits_node->id(),
               "PhyElementFilterBitsNode"),
      struct_name_(element_filter_bits_node->struct_name()) {
    ExecContext* exec_context = operator_context_->get_exec_context();
    query_context_ = exec_context->get_query_context();
    // Expressions retain their batch size at compilation. Keep the same row
    // window even if the global default changes before execution.
    batch_size_ = query_context_->query_config()->get_expr_batch_size();

    // Build expression set from element-level expression
    std::vector<expr::TypedExprPtr> exprs;
    exprs.emplace_back(element_filter_bits_node->element_filter());
    element_exprs_ = std::make_unique<ExprSet>(
        exprs, exec_context, true, ExprScope::Element);
}

void
PhyElementFilterBitsNode::AddInput(RowVectorPtr& input) {
    input_ = std::move(input);
}

RowVectorPtr
PhyElementFilterBitsNode::GetOutput() {
    if (is_finished_) {
        return nullptr;
    }
    if (input_ == nullptr) {
        // An empty upstream can finish without producing a bitmap. Let the
        // driver terminate instead of polling this operator indefinitely.
        is_finished_ = no_more_input_;
        return nullptr;
    }

    DeferLambda([&]() { is_finished_ = true; });

    tracer::AutoSpan span(
        "PhyElementFilterBitsNode::GetOutput", tracer::GetRootSpan(), true);

    std::chrono::high_resolution_clock::time_point start_time =
        std::chrono::high_resolution_clock::now();

    // Step 1: Get struct element offsets
    auto schema = query_context_->get_schema_snapshot();
    auto& field_meta = schema->GetFirstArrayFieldInStruct(struct_name_);
    auto field_id = field_meta.get_id();
    auto struct_element_offsets =
        query_context_->get_struct_element_offsets(field_id);
    if (struct_element_offsets == nullptr) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "IStructElementOffsets not found for field {}",
                  field_id.get());
    }
    query_context_->set_struct_element_offsets(struct_element_offsets);
    auto [first_elem, _] = struct_element_offsets->ElementIDRangeOfRow(
        query_context_->get_active_count());
    query_context_->set_active_element_count(first_elem);

    if (element_exprs_ != nullptr &&
        element_exprs_->NeedsStrictIndexHintValidation()) {
        element_exprs_->ValidateStrictIndexHints();
    }

    if (first_elem == 0) {
        if (const auto& explain = query_context_->get_explain();
            explain != nullptr) {
            explain->SetOpRows(get_operator_id(), 0, 0);
        }
        // No active row has struct elements. Keep the output as a doc-level
        // all-filtered bitmap so downstream operators can still consume a
        // non-empty filter and convert it if they need element-level input.
        TargetBitmap bitset(query_context_->get_active_count(), true);
        TargetBitmap valid_bitset(query_context_->get_active_count(), true);
        std::vector<VectorPtr> col_res;
        col_res.push_back(std::make_shared<ColumnVector>(
            std::move(bitset), std::move(valid_bitset)));
        return std::make_shared<RowVector>(std::move(col_res));
    }

    // Step 2: Prepare doc bitset
    auto col_input = GetColumnVector(input_);
    TargetBitmapView doc_bitset(col_input->GetRawData(), col_input->size());
    TargetBitmapView doc_bitset_valid(col_input->GetValidRawData(),
                                      col_input->size());
    doc_bitset.flip();

    // Step 3: Evaluate element expression
    // Use offset mode or full mode based on selectivity
    auto [expr_result, valid_expr_result] = EvaluateElementExpression(
        doc_bitset, doc_bitset_valid, struct_element_offsets.get());

    // Step 4: Set query context
    query_context_->set_struct_name(struct_name_);
    // Mark that bitset has been converted to element-level
    query_context_->set_bitset_is_element_level(true);

    std::chrono::high_resolution_clock::time_point end_time =
        std::chrono::high_resolution_clock::now();
    double total_cost =
        std::chrono::duration<double, std::micro>(end_time - start_time)
            .count();
    milvus::monitor::internal_core_search_latency_scalar.Observe(total_cost /
                                                                 1000);

    auto filtered_count = expr_result.count();
    tracer::AddEvent(fmt::format(
        "struct_name: {}, total_elements: {}, output_rows: {}, "
        "filtered: {}, cost_us: {}",
        struct_name_,
        struct_element_offsets->GetTotalElementCount(),
        struct_element_offsets->GetTotalElementCount() - filtered_count,
        filtered_count,
        total_cost));

    std::vector<VectorPtr> col_res;
    col_res.push_back(std::make_shared<ColumnVector>(
        std::move(expr_result), std::move(valid_expr_result)));
    return std::make_shared<RowVector>(std::move(col_res));
}

std::pair<TargetBitmap, TargetBitmap>
PhyElementFilterBitsNode::EvaluateElementExpression(
    const TargetBitmapView& doc_bitset,
    const TargetBitmapView& doc_bitset_valid,
    const IStructElementOffsets* struct_element_offsets) {
    tracer::AutoSpan span("PhyElementFilterBitsNode::EvaluateElementExpression",
                          tracer::GetRootSpan(),
                          true);
    int64_t total_elements = query_context_->get_active_element_count();

    auto count = doc_bitset.count();
    // No doc passed the upstream predicate on this segment: skip prefetch and
    // Eval (expressions return nullptr on empty input) and mark all elements as
    // filtered out.
    if (count == 0) {
        if (const auto& explain = query_context_->get_explain();
            explain != nullptr) {
            explain->SetOpRows(get_operator_id(), 0, 0);
            if (total_elements > 0 && element_exprs_ != nullptr) {
                MarkExplainEvalEntered(element_exprs_->exprs(), explain.get());
            }
        }
        TargetBitmap bitset(total_elements, true);
        TargetBitmap valid_bitset(total_elements, true);
        return std::make_pair(std::move(bitset), std::move(valid_bitset));
    }

    auto doc_hit_ratio = count * 1.0 / doc_bitset.size();

    // If hit_ratio is less than DOC_HIT_RATIO_THRESHOLD_LOW, we always use offset mode
    // If hit_ratio is between [DOC_HIT_RATIO_THRESHOLD_LOW, DOC_HIT_RATIO_THRESHOLD_HIGH], we check if all expressions can use nested index
    // Otherwise, we use full mode
    bool offset_mode;
    if (doc_hit_ratio < DOC_HIT_RATIO_THRESHOLD_LOW) {
        offset_mode = true;
    } else if (doc_hit_ratio < DOC_HIT_RATIO_THRESHOLD_HIGH) {
        offset_mode = !std::all_of(
            element_exprs_->exprs().begin(),
            element_exprs_->exprs().end(),
            [](const auto& expr) { return expr->CanUseNestedIndex(); });
    } else {
        offset_mode = false;
    }

    if (offset_mode) {
        element_exprs_->WaitPrefetch();
        offset_mode = std::all_of(element_exprs_->exprs().begin(),
                                  element_exprs_->exprs().end(),
                                  [](const auto& expr) {
                                      return expr->SupportOffsetInput() &&
                                             !expr->UsesHintedIndex();
                                  });
    }

    if (offset_mode) {
        // Offset mode: convert doc_bitset to element offsets and evaluate only on those
        // Offset mode processes all offsets in one pass
        FixedVector<int32_t> element_offsets =
            struct_element_offsets->RowBitsetToElementOffsets(doc_bitset, 0);

        tracer::AddEvent(fmt::format("offset_mode, input_elements: {}",
                                     element_offsets.size()));

        // No doc passed the upstream predicate on this segment: skip Eval
        // (expressions return nullptr on empty input) and mark all elements
        // as filtered out.
        if (element_offsets.empty()) {
            if (const auto& explain = query_context_->get_explain();
                explain != nullptr) {
                explain->SetOpRows(get_operator_id(), 0, 0);
                if (total_elements > 0 && element_exprs_ != nullptr) {
                    MarkExplainEvalEntered(element_exprs_->exprs(),
                                           explain.get());
                }
            }
            TargetBitmap bitset(total_elements, true);
            TargetBitmap valid_bitset(total_elements, true);
            return std::make_pair(std::move(bitset), std::move(valid_bitset));
        }

        EvalCtx eval_ctx(operator_context_->get_exec_context(),
                         &element_offsets);

        std::vector<VectorPtr> results;
        element_exprs_->Eval(0, 1, true, eval_ctx, results);

        AssertInfo(results.size() == 1 && results[0] != nullptr,
                   "ElementFilterBitsNode: expression evaluation should return "
                   "exactly one result");

        auto col_vec = std::dynamic_pointer_cast<ColumnVector>(results[0]);
        if (!col_vec) {
            ThrowInfo(UnexpectedError,
                      "ElementFilterBitsNode result should be ColumnVector");
        }
        if (!col_vec->IsBitmap()) {
            ThrowInfo(UnexpectedError,
                      "ElementFilterBitsNode result should be bitmap");
        }

        auto col_vec_size = col_vec->size();
        TargetBitmapView bitsetview(col_vec->GetRawData(), col_vec_size);
        TargetBitmapView validview(col_vec->GetValidRawData(), col_vec_size);

        AssertInfo(col_vec_size == element_offsets.size(),
                   "ElementFilterBitsNode result size mismatch: {} vs {}",
                   col_vec_size,
                   element_offsets.size());

        // Scatter results to full bitset
        TargetBitmap bitset(total_elements, false);
        TargetBitmap valid_bitset(total_elements, true);
        for (size_t i = 0; i < element_offsets.size(); ++i) {
            if (bitsetview[i] && validview[i]) {
                bitset[element_offsets[i]] = true;
            }
        }

        bitset.flip();
        if (const auto& explain = query_context_->get_explain();
            explain != nullptr) {
            explain->SetOpRows(
                get_operator_id(),
                static_cast<int64_t>(element_offsets.size()),
                total_elements - static_cast<int64_t>(bitset.count()));
        }

        tracer::AddEvent(
            fmt::format("evaluated_elements: {}, total_elements: {}",
                        element_offsets.size(),
                        total_elements));

        return std::make_pair(std::move(bitset), std::move(valid_bitset));
    } else {
        // Keep sequential/index execution, but expose parent candidates in
        // the flattened element coordinates of each expression batch.
        tracer::AddEvent(
            fmt::format("full_mode, total_elements: {}", total_elements));

        EvalCtx eval_ctx(operator_context_->get_exec_context());

        // The input is an already-normalized row selection, not a predicate
        // result. In particular, MVCC source nodes leave validity unused.
        const bool all_parents = count == doc_bitset.size();
        TargetBitmap elem_bitset;
        if (!all_parents) {
            elem_bitset =
                struct_element_offsets->RowBitsetToElementBitset(doc_bitset, 0);
            if (elem_bitset.none()) {
                if (const auto& explain = query_context_->get_explain();
                    explain != nullptr) {
                    explain->SetOpRows(get_operator_id(), 0, 0);
                    if (total_elements > 0 && element_exprs_ != nullptr) {
                        MarkExplainEvalEntered(element_exprs_->exprs(),
                                               explain.get());
                    }
                }
                TargetBitmap bitset(total_elements, true);
                TargetBitmap valid_bitset(total_elements, true);
                return std::make_pair(std::move(bitset),
                                      std::move(valid_bitset));
            }
        }

        TargetBitmap eval_bitset;
        // Appending past capacity reallocates to the exact new size and
        // copies the whole prefix; the loop ends at total_elements bits.
        eval_bitset.reserve(
            static_cast<size_t>(std::max<int64_t>(total_elements, 0)));
        int64_t num_processed_elements = 0;
        int64_t num_processed_rows = 0;
        std::vector<VectorPtr> results;

        while (num_processed_elements < total_elements) {
            const auto next_row = std::min(num_processed_rows + batch_size_,
                                           query_context_->get_active_count());
            const auto element_end =
                struct_element_offsets->ElementIDRangeOfRow(next_row).first;
            const auto batch_elements = element_end - num_processed_elements;
            eval_ctx.set_input_batch_size(batch_elements);
            eval_ctx.clear_bitmap_input();
            if (!all_parents) {
                const auto candidates =
                    elem_bitset.view(num_processed_elements, batch_elements);
                if (!candidates.all()) {
                    eval_ctx.set_bitmap_input(candidates);
                }
            }
            element_exprs_->Eval(0, 1, true, eval_ctx, results);

            AssertInfo(results.size() == 1 && results[0] != nullptr,
                       "ElementFilterBitsNode: expression evaluation "
                       "should return "
                       "exactly one result");

            auto col_vec = std::dynamic_pointer_cast<ColumnVector>(results[0]);
            if (!col_vec) {
                ThrowInfo(
                    UnexpectedError,
                    "ElementFilterBitsNode result should be ColumnVector");
            }
            if (!col_vec->IsBitmap()) {
                ThrowInfo(UnexpectedError,
                          "ElementFilterBitsNode result should be bitmap");
            }

            auto col_vec_size = col_vec->size();
            AssertInfo(
                col_vec_size == batch_elements,
                "Element filter batch returned {} positions, expected {}",
                col_vec_size,
                batch_elements);
            TargetBitmapView view(col_vec->GetRawData(), col_vec_size);
            eval_bitset.append(view);
            TargetBitmapView valid_view(col_vec->GetValidRawData(),
                                        col_vec_size);
            auto hits = eval_bitset.view(num_processed_elements, col_vec_size);
            hits.inplace_and(valid_view, col_vec_size);
            num_processed_elements += col_vec_size;
            num_processed_rows = next_row;
        }

        AssertInfo(eval_bitset.size() == total_elements,
                   "ElementFilterBitsNode result size mismatch: {} vs {}",
                   eval_bitset.size(),
                   total_elements);

        // AND expression result with element bitset from doc filter
        // eval_bitset: true means element matches expression
        // elem_bitset: true means element's doc passed predicate filter
        if (!all_parents) {
            eval_bitset &= elem_bitset;
        }

        eval_bitset.flip();
        if (const auto& explain = query_context_->get_explain();
            explain != nullptr) {
            const int64_t input_elements =
                all_parents ? total_elements
                            : static_cast<int64_t>(elem_bitset.count());
            explain->SetOpRows(
                get_operator_id(),
                input_elements,
                total_elements - static_cast<int64_t>(eval_bitset.count()));
        }

        tracer::AddEvent(
            fmt::format("evaluated_elements: {}, total_elements: {}",
                        total_elements,
                        total_elements));

        // Only definite TRUE elements are selected. UNKNOWN is filtered out
        // regardless of its data bit, so output validity is all true.
        TargetBitmap valid_bitset(total_elements, true);
        return std::make_pair(std::move(eval_bitset), std::move(valid_bitset));
    }
}

}  // namespace exec
}  // namespace milvus
