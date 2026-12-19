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
LoadExecutionContext::InstallInterimIndexes() {
    segment.BuildInterimIndexes(
        diff.interim_indexes_to_build, schema_snapshot, op_ctx, committer);
}

namespace {
using namespace load_resource;

class LoadInterimIndexesAction final : public ILoadAction {
 public:
    LoadInterimIndexesAction() : ILoadAction(Phase::Finalize) {
    }

    void
    Estimate(LoadEstimateContext& ctx) const override {
        auto& interim = ctx.interim;
        auto& plan = ctx.plan;
        if (!interim.fields.empty()) {
            interim.inputs.reserve(plan.projections.size());
            for (const auto& input : plan.projections) {
                const auto& group = input.group;
                const bool builds_interim =
                    group.child_fields().empty()
                        ? interim.fields.contains(group.fieldid())
                        : std::any_of(group.child_fields().begin(),
                                      group.child_fields().end(),
                                      [&](int64_t id) {
                                          return interim.fields.contains(id);
                                      });
                if (builds_interim) {
                    interim.inputs.push_back(&input);
                }
            }
            plan.ops.emplace_back(std::move(interim));
        }
    }

    void
    Execute(LoadExecutionContext& ctx) const override {
        ctx.InstallInterimIndexes();
    }
};
}  // namespace

void
PrepareInterimIndexes(const SegmentLoadInfo& info,
                      const LoadDiff& diff,
                      LoadActions& out) {
    if (!diff.interim_indexes_to_build.empty()) {
        out.push_back(std::make_unique<LoadInterimIndexesAction>());
    }
}
}  // namespace milvus::segcore
