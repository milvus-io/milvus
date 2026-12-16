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

#include "segcore/load_action/LoadAction.h"
#include "segcore/load_action/LoadEstimateContext.h"
#include "segcore/load_action/LoadExecutionContext.h"
#include "common/Utils.h"
#include "segcore/Utils.h"
namespace milvus::segcore {
void
LoadExecutionContext::InstallFieldData() {
    if (!diff.binlogs_to_load.empty()) {
        segment.LoadBatchFieldData(trace_ctx,
                                   diff.binlogs_to_load,
                                   segment_load_info,
                                   schema_snapshot,
                                   op_ctx,
                                   false,
                                   committer,
                                   diff.binlog_policies);
    }

    CheckCancellation(op_ctx,
                      segment.get_segment_id(),
                      "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (!diff.binlogs_to_replace.empty()) {
        segment.LoadBatchFieldData(trace_ctx,
                                   diff.binlogs_to_replace,
                                   segment_load_info,
                                   schema_snapshot,
                                   op_ctx,
                                   true,
                                   committer,
                                   diff.binlog_policies);
    }
}

namespace {
using namespace load_resource;

class LoadFieldDataAction final : public ILoadAction {
 public:
    LoadFieldDataAction() : ILoadAction(Phase::FieldData) {
    }

    void
    Estimate(LoadEstimateContext& ctx) const override {
        ctx.ResolveInputs();
    }

    void
    Execute(LoadExecutionContext& ctx) const override {
        ctx.InstallFieldData();
    }
};
}  // namespace

void
PrepareFieldData(const SegmentLoadInfo& info,
                 const LoadDiff& diff,
                 LoadActions& out) {
    if (!diff.binlogs_to_load.empty() || !diff.binlogs_to_replace.empty()) {
        out.push_back(std::make_unique<LoadFieldDataAction>());
    }
}
}  // namespace milvus::segcore
