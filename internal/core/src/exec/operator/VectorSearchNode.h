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

#pragma once

#include <folly/futures/Future.h>
#include <stdint.h>
#include <memory>
#include <optional>
#include <string>

#include "common/Promise.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/Types.h"
#include "common/Vector.h"
#include "common/protobuf_utils.h"
#include "exec/Driver.h"
#include "exec/PrefetchTask.h"
#include "exec/QueryContext.h"
#include "exec/operator/Operator.h"
#include "monitor/QueryMetrics.h"
#include "plan/PlanNode.h"
#include "query/PlanImpl.h"
#include "segcore/SegmentInterface.h"

namespace milvus {
namespace exec {

class PhyVectorSearchNode : public Operator {
 public:
    PhyVectorSearchNode(
        int32_t operator_id,
        DriverContext* ctx,
        const std::shared_ptr<const plan::VectorSearchNode>& search_node);

    bool
    IsFilter() const override {
        return false;
    }

    bool
    NeedInput() const override {
        return !is_finished_;
    }

    void
    AddInput(RowVectorPtr& input) override;

    RowVectorPtr
    GetOutput() override;

    bool
    IsFinished() override;

    void
    Close() override {
    }

    BlockingReason
    IsBlocked(ContinueFuture* /* unused */) override {
        return BlockingReason::kNotBlocked;
    }

    virtual std::string
    ToString() const override {
        return "PhyVectorSearchNode";
    }

    void
    PrefetchAsync(const std::shared_ptr<folly::CPUThreadPoolExecutor> pool,
                  const folly::CancellationToken& token = {}) override;

    void
    WaitPrefetch() override;
    void
    DrainPrefetch() override;

 private:
    const milvus::segcore::SegmentInternalInterface* segment_;
    QueryContext* query_context_;
    milvus::Timestamp query_timestamp_;
    int64_t active_count_;
    bool is_finished_{false};

    const milvus::query::PlaceholderGroup* placeholder_group_;
    milvus::SearchInfo search_info_;

    BestEffortPrefetchTask prefetch_task_;
};
}  // namespace exec
}  // namespace milvus
