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

#include "VectorSearchNode.h"
#ifdef MILVUS_RR_TEST_CHECKPOINTS
#include "RRComputeCheckpoint.h"
#endif
#include "exec/expression/OffsetPredicate.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <functional>
#include <ratio>
#include <utility>
#include <vector>

#include "bitset/bitset.h"
#include "common/StructElementOffsets.h"
#include "common/BitsetView.h"
#include "common/EasyAssert.h"
#include "common/QueryResult.h"
#include "common/Tracer.h"
#include "common/Utils.h"
#include "exec/QueryContext.h"
#include "exec/expression/Utils.h"
#include "exec/operator/Utils.h"
#include "index/contracts/query/IVectorReader.h"
#include "monitor/Monitor.h"
#include "query/Utils.h"
#include "opentelemetry/trace/span.h"
#include "plan/PlanNode.h"
#include "prometheus/histogram.h"
#include "query/PlanImpl.h"
#include "segcore/SegmentInterface.h"
#include "segcore/Utils.h"

namespace milvus {
namespace exec {

static milvus::SearchResult
empty_search_result(int64_t num_queries, bool element_level = false) {
    milvus::SearchResult final_result;
    final_result.total_nq_ = num_queries;
    final_result.unity_topK_ = 0;  // no result
    final_result.total_data_cnt_ = 0;
    final_result.element_level_ = element_level;
    return final_result;
}

PhyVectorSearchNode::PhyVectorSearchNode(
    int32_t operator_id,
    DriverContext* driverctx,
    const std::shared_ptr<const plan::VectorSearchNode>& search_node)
    : Operator(driverctx,
               search_node->output_type(),
               operator_id,
               search_node->id(),
               "PhyVectorSearchNode") {
    ExecContext* exec_context = operator_context_->get_exec_context();
    query_context_ = exec_context->get_query_context();
    segment_ = query_context_->get_segment();
    query_timestamp_ = query_context_->get_query_timestamp();
    active_count_ = query_context_->get_active_count();
    placeholder_group_ = query_context_->get_placeholder_group();
    search_info_ = query_context_->get_search_info();
    // Freeze the growing segment's visible-row bound at plan time and carry it
    // into the search kernels. They must not re-read it from the segment: a
    // concurrent insert can publish rows between this point and the kernel's
    // read, and those rows are neither acknowledged nor visible to this query.
    // Sealed indexes are immutable and keep their empty-bitset fast path.
    if (segment_->type() == SegmentType::Growing) {
        search_info_.active_count_ = active_count_;
    }
}

void
PhyVectorSearchNode::AddInput(RowVectorPtr& input) {
    input_ = std::move(input);
}

RowVectorPtr
PhyVectorSearchNode::GetOutput() {
    milvus::exec::checkCancellation(query_context_);

    if (is_finished_ || !no_more_input_) {
        return nullptr;
    }

    tracer::AutoSpan span(
        "PhyVectorSearchNode::Execute", tracer::GetRootSpan(), true);

    DeferLambda([&]() { is_finished_ = true; });
    if (input_ == nullptr) {
        return nullptr;
    }

    WaitPrefetch();
    span.SetAttribute("search_type", search_info_.metric_type_);
    span.SetAttribute("topk", search_info_.topk_);

    std::chrono::high_resolution_clock::time_point vector_start =
        std::chrono::high_resolution_clock::now();

    auto& ph = placeholder_group_->at(0);
    auto src_data = ph.get_blob();
    auto src_offsets = ph.get_offsets();
    auto num_queries = ph.num_of_queries_;
    std::shared_ptr<const IStructElementOffsets> struct_element_offsets =
        nullptr;
    if (ph.element_level_) {
        struct_element_offsets =
            query_context_->get_struct_element_offsets(search_info_.field_id_);
        AssertInfo(struct_element_offsets != nullptr,
                   "Struct element offsets not available");
        query_context_->set_struct_element_offsets(struct_element_offsets);
        search_info_.struct_element_offsets_ = struct_element_offsets;
    }

    // Prepare BitsetView for search.
    // Fast path: all_rows_visible + non-element-level → empty BitsetView
    //            (IDSelectorAll in Knowhere, skips per-vector bit test).
    // Normal path: build BitsetView from the bitmap produced upstream.
    milvus::BitsetView search_view;
    int64_t data_cnt = active_count_;

    if (!ph.element_level_ && query_context_->bitset_is_element_level()) {
        ThrowInfo(ExprInvalid,
                  "element-level filter bitset cannot be used for row-level "
                  "vector search; use MATCH_ANY/MATCH_* for row-level struct "
                  "array filtering");
    }

    if (query_context_->get_all_rows_visible() && !ph.element_level_) {
        // search_view stays default-constructed (empty)
    } else {
        // There are two types of execution: pre-filter and iterative filter
        // For **pre-filter**: FilterBitsNode -> MvccNode -> ElementFilterBitsNode -> VectorSearchNode -> ...
        // For **iterative filter**: MvccNode -> VectorSearchNode -> IterativeElementFilterNode -> IterativeFilterNode -> ...
        //
        // When element_level_ is true, we need to transform doc-level bitset
        // to element-level bitset.  In pre-filter path, ElementFilterBitsNode
        // already does this.  We only need to do it here for the iterative
        // path or when ElementFilterBitsNode is not present.
        if (ph.element_level_ && !query_context_->bitset_is_element_level()) {
            auto col_input = GetColumnVector(input_);
            TargetBitmapView view(col_input->GetRawData(), col_input->size());
            TargetBitmapView valid_view(col_input->GetValidRawData(),
                                        col_input->size());

            auto [element_bitset, valid_element_bitset] =
                struct_element_offsets->RowBitsetToElementBitset(
                    view, valid_view, 0);

            query_context_->set_active_element_count(element_bitset.size());
            if (element_bitset.empty()) {
                query_context_->set_search_result(
                    empty_search_result(num_queries, ph.element_level_));
                return input_;
            }

            std::vector<VectorPtr> col_res;
            col_res.push_back(std::make_shared<ColumnVector>(
                std::move(element_bitset), std::move(valid_element_bitset)));
            input_ = std::make_shared<RowVector>(std::move(col_res));
            query_context_->set_bitset_is_element_level(true);
        }

        auto col_input = GetColumnVector(input_);
        TargetBitmapView view(col_input->GetRawData(), col_input->size());

        if (view.all()) {
            auto search_result = empty_search_result(num_queries);
            search_result.total_data_cnt_ = data_cnt;
            search_result.element_level_ = ph.element_level_;
            query_context_->set_search_result(std::move(search_result));
            return input_;
        }

        // TODO: uniform knowhere BitsetView and milvus BitsetView
        search_view = milvus::BitsetView((uint8_t*)col_input->GetRawData(),
                                         col_input->size());
        data_cnt = search_view.size();
    }

    // Single search + metrics path
    milvus::SearchResult search_result;
    if (query::CanUseStrictGroupSearch(search_info_, num_queries) &&
        !search_view.empty()) {
        search_result.vector_search_filter_owner_ = GetColumnVector(input_);
    }
    const auto& predicate = query_context_->offset_predicate;
    auto op_context = query_context_->get_op_context();
    if (predicate != nullptr) {
        search_view.attach_in_filter(&predicate->view());
    }
    try {
#ifdef MILVUS_RR_TEST_CHECKPOINTS
        std::optional<rrtest::ComputeCheckpoint> checkpoint;
        // SegCoreSearch stores the request trace in SearchInfo before constructing
        // the execution plan. Its OpContext carries cancellation but need not have
        // trace_context populated on this path.
        if (op_context != nullptr &&
            search_info_.trace_ctx_.traceID != nullptr) {
            checkpoint = rrtest::ComputeCheckpoint::Match(
                tracer::GetTraceIDAsHexStr(&search_info_.trace_ctx_),
                num_queries,
                segment_->get_segment_id(),
                search_info_.trace_ctx_.spanID == nullptr
                    ? std::string{}
                    : tracer::GetSpanIDAsHexStr(&search_info_.trace_ctx_));
        }
        if (checkpoint) {
            // Deliberately narrow test contract. Never silently change unsupported
            // query semantics when a checkpoint is armed.
            auto field = segment_->get_field_meta(search_info_.field_id_);
            AssertInfo(
                field.get_data_type() == DataType::VECTOR_FLOAT &&
                    !ph.element_level_ && src_offsets == nullptr &&
                    !search_info_.has_group_by() &&
                    !search_info_.iterative_filter_execution,
                "T14 compute checkpoint requires plain FLOAT_VECTOR search");
            // The first query is real work from the original batch, not a probe.
            segment_->vector_search(search_info_,
                                    src_data,
                                    nullptr,
                                    1,
                                    query_timestamp_,
                                    search_view,
                                    op_context,
                                    search_result);
            AssertInfo(search_result.total_nq_ == 1 &&
                           !search_result.vector_iterators_.has_value(),
                       "Unexpected first-batch result at T14 checkpoint");
            checkpoint->AfterFirstBatch([&] {
                return op_context->cancellation_token.isCancellationRequested();
            });
            // Use the existing native cancellation check; no injected error.
            milvus::exec::checkCancellation(query_context_);
            SearchResult tail;
            const auto* remaining =
                reinterpret_cast<const float*>(src_data) + field.get_dim();
            segment_->vector_search(search_info_,
                                    remaining,
                                    nullptr,
                                    num_queries - 1,
                                    query_timestamp_,
                                    search_view,
                                    op_context,
                                    tail);
            AssertInfo(tail.total_nq_ == num_queries - 1 &&
                           search_result.unity_topK_ == tail.unity_topK_ &&
                           !tail.vector_iterators_.has_value() &&
                           search_result.topk_per_nq_prefix_sum_.empty() &&
                           tail.topk_per_nq_prefix_sum_.empty(),
                       "Unexpected tail-batch result at T14 checkpoint");
            search_result.seg_offsets_.insert(search_result.seg_offsets_.end(),
                                              tail.seg_offsets_.begin(),
                                              tail.seg_offsets_.end());
            search_result.distances_.insert(search_result.distances_.end(),
                                            tail.distances_.begin(),
                                            tail.distances_.end());
            search_result.search_storage_cost_.scanned_remote_bytes +=
                tail.search_storage_cost_.scanned_remote_bytes;
            search_result.search_storage_cost_.scanned_total_bytes +=
                tail.search_storage_cost_.scanned_total_bytes;
            search_result.total_nq_ = num_queries;
            search_result.used_interim_index_ |= tail.used_interim_index_;
        } else {
#endif
            segment_->vector_search(search_info_,
                                    src_data,
                                    src_offsets,
                                    num_queries,
                                    query_timestamp_,
                                    search_view,
                                    op_context,
                                    search_result);
#ifdef MILVUS_RR_TEST_CHECKPOINTS
        }
#endif
    } catch (...) {
        if (predicate != nullptr) {
            predicate->RethrowIfFailed();
        }
        throw;
    }
    if (predicate != nullptr) {
        predicate->RethrowIfFailed();
    }
    if (search_result.used_interim_index_) {
        MarkFeature(query_context_->get_plan_options().feature_recorder.get(),
                    FeatureBit::InterimIndexSearch);
    }

    search_result.total_data_cnt_ = data_cnt;
    search_result.element_level_ = ph.element_level_;

    span.SetAttribute("result_count",
                      static_cast<int>(search_result.seg_offsets_.size()));
    query_context_->set_search_result(std::move(search_result));

    std::chrono::high_resolution_clock::time_point vector_end =
        std::chrono::high_resolution_clock::now();
    double vector_cost =
        std::chrono::duration<double, std::micro>(vector_end - vector_start)
            .count();
    milvus::monitor::internal_core_search_latency_vector.Observe(vector_cost /
                                                                 1000);
    // vector search stores result in query_context;
    // this node returns the bitset for downstream operators
    return input_;
}

bool
PhyVectorSearchNode::IsFinished() {
    return is_finished_;
}

}  // namespace exec
}  // namespace milvus
