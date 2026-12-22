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
LoadExecutionContext::InstallStructOffsets() {
    std::unordered_set<FieldId> excluded_fields(
        diff.fields_to_fill_default.begin(), diff.fields_to_fill_default.end());
    excluded_fields.insert(diff.default_fields_to_mark_only.begin(),
                           diff.default_fields_to_mark_only.end());
    committer.Commit(
        [&](RuntimeResourceState& runtime, PublishedSegmentState&) {
            segment.BuildStructElementOffsets(runtime,
                                              schema_snapshot,
                                              segment_load_info,
                                              diff.struct_offsets_to_build,
                                              op_ctx,
                                              diff.loaded_column_fields,
                                              excluded_fields);
        });
}

namespace {
using namespace load_resource;

class LoadStructOffsetsAction final : public ILoadAction {
 public:
    LoadStructOffsetsAction() : ILoadAction(Phase::FieldData) {
    }

    void
    Estimate(LoadEstimateContext& ctx) const override {
        if (!ctx.retained.empty()) {
            ctx.ResolveInputs();
        }
        for (const auto& [name, build] : ctx.diff.struct_offsets_to_build) {
            if (build.retained_vortex) {
                ctx.plan.ops.emplace_back(
                    LoadRetainedVortexOp{*build.retained_vortex});
            }
        }
        ctx.plan.ops.emplace_back(
            BuildStructOffsetsOp{ctx.diff.struct_offsets_to_build.size()});
    }

    void
    Execute(LoadExecutionContext& ctx) const override {
        ctx.InstallStructOffsets();
    }
};
}  // namespace

void
PrepareStructOffsets(const SegmentLoadInfo& info,
                     const LoadDiff& diff,
                     LoadActions& out) {
    if (!diff.struct_offsets_to_build.empty()) {
        out.push_back(std::make_unique<LoadStructOffsetsAction>());
    }
}
}  // namespace milvus::segcore
