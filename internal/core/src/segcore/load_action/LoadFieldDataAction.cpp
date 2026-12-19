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

namespace milvus::segcore {
void
LoadExecutionContext::InstallFieldData(
    decltype(LoadDiff::binlogs_to_load)& batch, bool replace) {
    segment.LoadBatchFieldData(trace_ctx,
                               batch,
                               segment_load_info,
                               schema_snapshot,
                               op_ctx,
                               replace,
                               committer,
                               diff.binlog_policies);
}

namespace {
using namespace load_resource;

class LoadFieldDataAction final : public ILoadAction {
    template <typename Diff>
    auto&
    Batch(Diff& diff) const {
        return replace_ ? diff.binlogs_to_replace : diff.binlogs_to_load;
    }

 public:
    explicit LoadFieldDataAction(bool replace)
        : ILoadAction(Phase::FieldData), replace_(replace) {
    }

    void
    Estimate(LoadEstimateContext& ctx) const override {
        // V2 additions and replacements can share one physical binlog.
        // Resolve and charge both projections together, once per plan.
        ctx.ResolveInputs();
    }

    void
    Execute(LoadExecutionContext& ctx) const override {
        ctx.InstallFieldData(Batch(ctx.diff), replace_);
    }

 private:
    const bool replace_;
};
}  // namespace

void
PrepareFieldData(const SegmentLoadInfo& info,
                 const LoadDiff& diff,
                 LoadActions& out) {
    if (!diff.binlogs_to_load.empty()) {
        out.push_back(std::make_unique<LoadFieldDataAction>(false));
    }
    if (!diff.binlogs_to_replace.empty()) {
        out.push_back(std::make_unique<LoadFieldDataAction>(true));
    }
}
}  // namespace milvus::segcore
