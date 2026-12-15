// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

//
// Created by hanchun on 24-10-18.
//

#include "AggregationNode.h"

#include <functional>
#include <utility>

#include "common/Utils.h"
#include "exec/VectorHasher.h"
#include "exec/operator/query-agg/AggregateInfo.h"
#include "plan/PlanNode.h"

namespace milvus {
namespace exec {

PhyAggregationNode::PhyAggregationNode(
    int32_t operator_id,
    milvus::exec::DriverContext* ctx,
    const std::shared_ptr<const plan::AggregationNode>& node)
    : Operator(
          ctx, node->output_type(), operator_id, node->id(), "AggregationNode"),
      aggregationNode_(node),
      isGlobal_(node->GroupingKeys().empty()) {
}

void
PhyAggregationNode::initialize() {
    Operator::initialize();
    const auto& aggs = aggregationNode_->aggregates();
    if (aggs.size() == 1 && aggs.front().extrema_topk_ > 0) {
        extrema_ = std::make_unique<ExtremaTopK>(
            aggs.front().extrema_topk_, aggs.front().call_->fun_name() == KMax);
        aggregationNode_.reset();
        return;
    }
    // aggregation operator will always have single one source
    const auto& input_type = aggregationNode_->sources()[0]->output_type();
    auto hashers =
        createVectorHashers(input_type, aggregationNode_->GroupingKeys());
    auto numHashers = hashers.size();
    std::vector<AggregateInfo> aggregateInfos =
        toAggregateInfo(*aggregationNode_, *operator_context_, numHashers);
    grouping_set_ = std::make_unique<GroupingSet>(
        input_type, std::move(hashers), std::move(aggregateInfos));
    aggregationNode_.reset();
}

void
PhyAggregationNode::AddInput(RowVectorPtr& input) {
    if (extrema_) {
        // ProjectNode emits [primary key, measure] for this layout.
        const auto keys =
            std::static_pointer_cast<ColumnVector>(input->child(0));
        const auto values =
            std::static_pointer_cast<ColumnVector>(input->child(1));
        AssertInfo(keys->type() == DataType::INT64 &&
                       (values->type() == DataType::FLOAT ||
                        values->type() == DataType::DOUBLE) &&
                       keys->nullCount() == 0 && values->nullCount() == 0,
                   "invalid ordered extrema projection");
        auto add = [&]<typename T>() {
            return extrema_->AddBatch(keys->RawAsValues<int64_t>(),
                                      values->RawAsValues<T>(),
                                      input->size());
        };
        const bool valid = values->type() == DataType::FLOAT
                               ? add.template operator()<float>()
                               : add.template operator()<double>();
        AssertInfo(valid, "NaN in ordered aggregate input");
    } else {
        grouping_set_->addInput(input);
    }
    numInputRows_ += input->size();
}

RowVectorPtr
PhyAggregationNode::GetOutput() {
    if (finished_ || !no_more_input_) {
        input_ = nullptr;
        return nullptr;
    }
    DeferLambda([&]() { finished_ = true; });
    if (extrema_) {
        if (extrema_->Size() == 0) {
            return nullptr;
        }
        output_ = std::make_shared<RowVector>(output_type_, extrema_->Size());
        const auto keys =
            std::static_pointer_cast<ColumnVector>(output_->child(0));
        const auto values =
            std::static_pointer_cast<ColumnVector>(output_->child(1));
        size_t index = 0;
        extrema_->ForEach([&](int64_t id, double score) {
            keys->SetValueAt<int64_t>(index, id);
            if (values->type() == DataType::FLOAT) {
                values->SetValueAt<float>(index, static_cast<float>(score));
            } else {
                values->SetValueAt<double>(index, score);
            }
            ++index;
        });
        numOutputRows_ += index;
        return output_;
    }
    const auto outputRowCount = isGlobal_ ? 1 : grouping_set_->outputRowCount();
    output_ = std::make_shared<RowVector>(output_type_, outputRowCount);
    const bool hasData = grouping_set_->getOutput(output_);
    if (!hasData) {
        return nullptr;
    }
    numOutputRows_ += output_->size();
    return output_;
}

};  // namespace exec
};  // namespace milvus
