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
LoadExecutionContext::InstallTextIndexes() {
    segment.LoadBatchTextIndexes(op_ctx,
                                 diff.text_indexes_to_load,
                                 schema_snapshot,
                                 segment_load_info,
                                 committer);
    for (const auto& [field_id, _] : diff.text_indexes_to_load) {
        segment_load_info.ClearTextIndexCreated(field_id);
    }
}

namespace {
using namespace load_resource;

class LoadTextIndexesAction final : public ILoadAction {
 public:
    LoadTextIndexesAction() : ILoadAction(Phase::TextIndexes) {
    }

    void
    Estimate(LoadEstimateContext& ctx) const override {
        for (const auto& [id, action] : ctx.diff.text_indexes_to_load) {
            if (action.lazy) {
                continue;
            }
            const auto& info = action.info;
            const auto* stats = ctx.target.GetTextStatsLog(id.get());
            const bool packed =
                info->files_size() == 1 && info->files(0).ends_with(".v3");

            ctx.plan.ops.emplace_back(
                LoadTextIndexOp{id,
                                info->index_size(),
                                stats ? stats->log_size() : 0,
                                packed,
                                info->enable_mmap()});
        }
    }

    void
    Execute(LoadExecutionContext& ctx) const override {
        ctx.InstallTextIndexes();
    }
};
}  // namespace

void
PrepareTextIndexes(const SegmentLoadInfo& info,
                   const LoadDiff& diff,
                   LoadActions& out) {
    if (!diff.text_indexes_to_load.empty()) {
        out.push_back(std::make_unique<LoadTextIndexesAction>());
    }
}
}  // namespace milvus::segcore
