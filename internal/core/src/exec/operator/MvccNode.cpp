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

#include "MvccNode.h"

#include <utility>
#include <vector>

#include "common/Tracer.h"
#include "exec/QueryContext.h"
#include "exec/expression/Utils.h"
#include "fmt/core.h"
#include "log/Log.h"
#include "plan/PlanNode.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentInterface.h"

namespace milvus {
namespace exec {

PhyMvccNode::PhyMvccNode(int32_t operator_id,
                         DriverContext* driverctx,
                         const std::shared_ptr<const plan::MvccNode>& mvcc_node)
    : Operator(driverctx,
               mvcc_node->output_type(),
               operator_id,
               mvcc_node->id(),
               "PhyIterativeFilterNode") {
    ExecContext* exec_context = operator_context_->get_exec_context();
    QueryContext* query_context = exec_context->get_query_context();
    segment_ = query_context->get_segment();
    query_timestamp_ = query_context->get_query_timestamp();
    active_count_ = query_context->get_active_count();
    is_source_node_ = mvcc_node->sources().size() == 0;
    collection_ttl_timestamp_ = query_context->get_collection_ttl();
}

void
PhyMvccNode::AddInput(RowVectorPtr& input) {
    input_ = std::move(input);
}

RowVectorPtr
PhyMvccNode::GetOutput() {
    auto* query_context =
        operator_context_->get_exec_context()->get_query_context();
    milvus::exec::checkCancellation(query_context);

    if (is_finished_) {
        return nullptr;
    }

    tracer::AutoSpan span("PhyMvccNode::Execute", tracer::GetRootSpan(), true);

    if (active_count_ == 0) {
        is_finished_ = true;
        return nullptr;
    }

    if (!is_source_node_ && input_ == nullptr) {
        return nullptr;
    }

    tracer::AddEvent(fmt::format("input_rows: {}", active_count_));
    WaitPrefetch();

    if (!is_source_node_) {
        auto col_input = GetColumnVector(input_);
        if (col_input->IsBitmap() &&
            col_input->GetBitmap().is_enumerable_filtered()) {
            AssertInfo(col_input->size() == active_count_,
                       "Sparse filter visibility universe mismatch: {} vs {}",
                       col_input->size(),
                       active_count_);
            const size_t before_candidates =
                col_input->GetBitmap().size() - col_input->GetBitmap().count();
            TargetBitmap excluded(active_count_);
            TargetBitmapView mask(excluded);
            segment_->mask_with_timestamps(
                mask, query_timestamp_, collection_ttl_timestamp_);
            segment_->mask_with_delete(mask, active_count_, query_timestamp_);
            col_input->GetMutableBitmap().inplace_or(mask, active_count_);
            const size_t after_candidates =
                col_input->GetBitmap().size() - col_input->GetBitmap().count();
            LOG_DEBUG(
                "[SparseFilter] MvccNode applied visibility mask on sparse "
                "bitset: segment_id={} rows={} candidates_before={} "
                "candidates_after={}",
                segment_->get_segment_id(),
                active_count_,
                before_candidates,
                after_candidates);
            is_finished_ = true;
            return std::make_shared<RowVector>(
                std::vector<VectorPtr>{col_input});
        }
    }

    // ── Sealed-segment fast path (skip timestamp mask) ──
    // On a sealed segment without TTL, when query_ts covers all inserts,
    // mask_with_timestamps is redundant (all rows pass).  Only apply the
    // delete mask — which is a no-op when no deletes exist.  Then decide
    // all_rows_visible from the actual bitmap instead of a racy
    // get_deleted_count() check.
    if (is_source_node_ && segment_->type() == SegmentType::Sealed &&
        collection_ttl_timestamp_ == 0 &&
        query_timestamp_ >= segment_->get_max_timestamp()) {
        auto col_input = std::make_shared<ColumnVector>(
            TargetBitmap(active_count_), TargetBitmap(active_count_));
        TargetBitmapView data(col_input->GetRawData(), col_input->size());
        segment_->mask_with_delete(data, active_count_, query_timestamp_);

        if (data.none()) {
            query_context->set_all_rows_visible(true);
        }

        is_finished_ = true;
        return std::make_shared<RowVector>(std::vector<VectorPtr>{col_input});
    }

    // Default path (has filter / growing / TTL)
    // the first vector is filtering result and second bitset is a valid bitset
    // if valid_bitset[i]==false, means result[i] is null
    auto col_input = is_source_node_ ? std::make_shared<ColumnVector>(
                                           TargetBitmap(active_count_),
                                           TargetBitmap(active_count_))
                                     : GetColumnVector(input_);

    TargetBitmapView data(col_input->GetRawData(), col_input->size());
    segment_->mask_with_timestamps(
        data, query_timestamp_, collection_ttl_timestamp_);
    segment_->mask_with_delete(data, active_count_, query_timestamp_);
    is_finished_ = true;

    // input_ have already been updated
    return std::make_shared<RowVector>(std::vector<VectorPtr>{col_input});
}

bool
PhyMvccNode::IsFinished() {
    return is_finished_;
}

}  // namespace exec
}  // namespace milvus
