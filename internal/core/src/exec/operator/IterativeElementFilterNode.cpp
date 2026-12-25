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

#include "IterativeElementFilterNode.h"
#include "exec/operator/Utils.h"

#include <algorithm>
#include <chrono>
#include <functional>
#include <optional>
#include <ratio>
#include <type_traits>
#include <utility>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "common/EasyAssert.h"
#include "common/ElementFilterIterator.h"
#include "common/FieldMeta.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/Tracer.h"
#include "common/Utils.h"
#include "exec/QueryContext.h"
#include "expr/ITypeExpr.h"
#include "fmt/core.h"
#include "plan/PlanNode.h"
#include "segcore/SegmentInterface.h"

namespace milvus {
namespace exec {

PhyIterativeElementFilterNode::PhyIterativeElementFilterNode(
    int32_t operator_id,
    DriverContext* driverctx,
    const std::shared_ptr<const plan::IterativeElementFilterNode>&
        element_filter_node)
    : Operator(driverctx,
               element_filter_node->output_type(),
               operator_id,
               element_filter_node->id(),
               "PhyIterativeElementFilterNode"),
      struct_name_(element_filter_node->struct_name()),
      has_doc_predicate_(element_filter_node->has_doc_predicate()) {
    ExecContext* exec_context = operator_context_->get_exec_context();
    query_context_ = exec_context->get_query_context();
    std::vector<expr::TypedExprPtr> exprs;
    exprs.emplace_back(element_filter_node->element_filter());
    element_exprs_ = std::make_unique<ExprSet>(
        exprs, exec_context, true, ExprScope::Element);
}

void
PhyIterativeElementFilterNode::AddInput(RowVectorPtr& input) {
    input_ = std::move(input);
}

RowVectorPtr
PhyIterativeElementFilterNode::GetOutput() {
    if (is_finished_ || !no_more_input_) {
        return nullptr;
    }

    tracer::AutoSpan span("PhyIterativeElementFilterNode::GetOutput",
                          tracer::GetRootSpan(),
                          true);

    DeferLambda([&]() { is_finished_ = true; });

    if (input_ == nullptr) {
        return nullptr;
    }

    std::chrono::high_resolution_clock::time_point start_time =
        std::chrono::high_resolution_clock::now();

    // Step 1: Get search result with iterators
    milvus::SearchResult search_result = query_context_->get_search_result();

    if (!search_result.element_level_) {
        ThrowInfo(UnexpectedError,
                  "PhyIterativeElementFilterNode expects element-level search "
                  "result");
    }

    if (!search_result.vector_iterators_.has_value()) {
        ThrowInfo(UnexpectedError,
                  "PhyIterativeElementFilterNode expects vector_iterators in "
                  "search result");
    }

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

    // Step 2: Wrap each iterator with ElementFilterIterator
    auto& base_iterators = search_result.vector_iterators_.value();
    std::vector<std::shared_ptr<VectorIterator>> wrapped_iterators;
    wrapped_iterators.reserve(base_iterators.size());

    ExecContext* exec_context = operator_context_->get_exec_context();
    auto explain = exec_context->get_explain();
    if (explain != nullptr && element_exprs_ != nullptr &&
        struct_element_offsets
                ->ElementIDRangeOfRow(query_context_->get_active_count())
                .first > 0) {
        MarkExplainEvalEntered(element_exprs_->exprs(), explain.get());
    }
    const int32_t downstream_step = (has_doc_predicate_ && explain != nullptr)
                                        ? explain->NextOpStep(get_operator_id())
                                        : -1;

    for (auto& base_iter : base_iterators) {
        // Wrap each iterator with ElementFilterIterator
        std::shared_ptr<VectorIterator> wrapped_iter =
            std::make_shared<ElementFilterIterator>(
                base_iter, exec_context, element_exprs_.get());
        if (explain != nullptr) {
            wrapped_iter = std::make_shared<CountingVectorIterator>(
                std::move(wrapped_iter),
                explain,
                get_operator_id(),
                downstream_step,
                IterTimingMode::kHasNext);
        }

        wrapped_iterators.push_back(std::move(wrapped_iter));
    }

    // Step 3: Update search result with wrapped iterators
    search_result.vector_iterators_ = std::move(wrapped_iterators);
    size_t num_iterators = search_result.vector_iterators_.has_value()
                               ? search_result.vector_iterators_->size()
                               : 0;

    // Step 4: If no doc-level predicate, collect results directly
    // (otherwise, downstream IterativeFilterNode will do this)
    if (!has_doc_predicate_) {
        CollectResults(search_result, struct_element_offsets.get());
    }

    query_context_->set_search_result(std::move(search_result));

    // Step 5: Record metrics
    std::chrono::high_resolution_clock::time_point end_time =
        std::chrono::high_resolution_clock::now();
    double cost =
        std::chrono::duration<double, std::micro>(end_time - start_time)
            .count();

    tracer::AddEvent(fmt::format(
        "PhyIterativeElementFilterNode: wrapped {} iterators, struct_name: "
        "{}, has_doc_predicate: {}, cost_us: {}",
        num_iterators,
        struct_name_,
        has_doc_predicate_,
        cost));

    // Pass through input to downstream
    return input_;
}

void
PhyIterativeElementFilterNode::CollectResults(
    SearchResult& search_result,
    const IStructElementOffsets* struct_element_offsets) {
    // When there's no doc-level predicate, we need to consume the iterators
    // and collect the top-K results ourselves.
    //
    // Note: knowhere iterator doesn't guarantee strictly ordered output,
    // so we must use binary insertion to maintain sorted order.

    auto& iterators = search_result.vector_iterators_.value();
    int64_t nq = search_result.total_nq_;
    int64_t topk = search_result.unity_topK_;

    knowhere::MetricType metric_type = query_context_->get_metric_type();
    bool large_is_better = PositivelyRelated(metric_type);

    // Initialize result arrays
    search_result.seg_offsets_.resize(nq * topk, INVALID_SEG_OFFSET);
    search_result.distances_.resize(nq * topk, 0.0f);
    search_result.element_indices_.resize(nq * topk, -1);

    // Resolve element_id -> (doc_id, elem_idx) once per run of ids that
    // land in the same row: iterator output is distance-ordered, but ids
    // from one row still arrive in clusters. Cache the last resolved
    // row's element range [first, last) and answer in-range ids without
    // the virtual binary-search lookup; any other id falls back to the
    // per-element lookup, so correctness never depends on the output
    // order. A resolved row's range is immutable, so the cache stays
    // valid across iterators.
    int32_t cached_doc_id = 0;
    int32_t cached_first_elem = 0;
    int32_t cached_last_elem = 0;  // empty range: first lookup always misses

    for (int64_t q = 0; q < nq; ++q) {
        auto& iterator = iterators[q];
        int64_t count = 0;
        int64_t base_idx = q * topk;

        while (iterator->HasNext() && count < topk) {
            auto result = iterator->Next();
            if (!result.has_value()) {
                break;
            }

            auto [element_id, distance] = result.value();
            int32_t doc_id;
            int32_t elem_idx;
            if (element_id >= cached_first_elem &&
                element_id < cached_last_elem) {
                doc_id = cached_doc_id;
                elem_idx = static_cast<int32_t>(element_id) - cached_first_elem;
            } else {
                const auto row =
                    struct_element_offsets->ElementIDToRowInfo(element_id);
                doc_id = row.row_id;
                elem_idx = row.element_index;
                cached_doc_id = row.row_id;
                cached_first_elem = row.row_element_start;
                cached_last_elem = row.row_element_end;
            }

            // Find insert position using binary search
            size_t pos =
                large_is_better
                    ? find_binsert_position<true>(search_result.distances_,
                                                  base_idx,
                                                  base_idx + count,
                                                  distance)
                    : find_binsert_position<false>(search_result.distances_,
                                                   base_idx,
                                                   base_idx + count,
                                                   distance);

            // Shift elements to make room for insertion
            if (count > 0 && pos < base_idx + count) {
                std::memmove(&search_result.distances_[pos + 1],
                             &search_result.distances_[pos],
                             (base_idx + count - pos) * sizeof(float));
                std::memmove(&search_result.seg_offsets_[pos + 1],
                             &search_result.seg_offsets_[pos],
                             (base_idx + count - pos) * sizeof(int64_t));
                std::memmove(&search_result.element_indices_[pos + 1],
                             &search_result.element_indices_[pos],
                             (base_idx + count - pos) * sizeof(int32_t));
            }

            // Insert the new result
            search_result.seg_offsets_[pos] = doc_id;
            search_result.element_indices_[pos] = elem_idx;
            search_result.distances_[pos] = distance;
            ++count;
        }
    }

    // Clear iterators to indicate results have been collected
    search_result.vector_iterators_.reset();

    tracer::AddEvent(fmt::format(
        "PhyIterativeElementFilterNode::CollectResults: nq={}, topk={}",
        nq,
        topk));
}

}  // namespace exec
}  // namespace milvus
