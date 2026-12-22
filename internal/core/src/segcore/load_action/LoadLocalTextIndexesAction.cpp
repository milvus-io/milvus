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
LoadExecutionContext::InstallLocalTextIndexes() {
    for (const auto& [field_id, build] : diff.text_indexes_to_create) {
        segment.CreateTextIndexWithSchema(
            field_id, schema_snapshot, build, op_ctx, committer);
        segment.RecordTextIndexCreated(segment_load_info, field_id);
    }
    auto snapshot = std::make_shared<const SegmentLoadInfo>(segment_load_info);
    committer.Commit(
        [&](RuntimeResourceState&, PublishedSegmentState& staged_state) {
            staged_state.load_info = std::move(snapshot);
        });
}

namespace {
using namespace load_resource;

class LoadLocalTextIndexesAction final : public ILoadAction {
 public:
    LoadLocalTextIndexesAction() : ILoadAction(Phase::CreateTextIndexes) {
    }

    void
    Estimate(LoadEstimateContext& ctx) const override {
        if (!ctx.retained.empty()) {
            ctx.ResolveInputs();
        }
        auto& plan = ctx.plan;
        const auto& diff = ctx.diff;
        const auto& fields = *plan.fields;
        const auto& planned_raw_heap = ctx.planned_raw_heap;
        auto add_retained_vortex = [&](const RetainedVortexSource& source) {
            plan.ops.emplace_back(LoadRetainedVortexOp{source});
        };
        for (const auto& [id, build] : diff.text_indexes_to_create) {
            if (build.retained_vortex &&
                !diff.default_field_policies.contains(id)) {
                add_retained_vortex(*build.retained_vortex);
            }
        }
        const auto rows = plan.rows;
        auto sources = LegacyMetadataResolver::ResolveTextSources(
            diff, ctx.supplied, planned_raw_heap, fields);
        for (const auto& [id, build] : diff.text_indexes_to_create) {
            const auto& field = fields[id];
            const auto docs =
                build.element_count
                    ? Nonnegative(*build.element_count)
                    : static_cast<uint64_t>(TextDocumentCount(field, rows));
            const bool defaulted = diff.default_field_policies.contains(id);
            const bool file_backed = build.enable_mmap;
            // The retained column may predate current mmap settings. Reserve its
            // materialization independently of the destination index's mmap mode.
            const bool charged_index = build.reads_scalar_index &&
                                       (diff.indexes_to_load.contains(id) ||
                                        diff.indexes_to_replace.contains(id));
            const bool retained_source =
                !defaulted && !charged_index && !build.retained_vortex &&
                !build.retained_source_mmap && !planned_raw_heap.contains(id);

            plan.ops.emplace_back(BuildTextIndexOp{id,
                                                   docs,
                                                   defaulted,
                                                   file_backed,
                                                   build.reads_scalar_index,
                                                   retained_source,
                                                   std::move(sources[id])});
        }
    }

    void
    Execute(LoadExecutionContext& ctx) const override {
        ctx.InstallLocalTextIndexes();
    }
};
}  // namespace

void
PrepareLocalTextIndexes(const SegmentLoadInfo& info,
                        const LoadDiff& diff,
                        LoadActions& out) {
    if (!diff.text_indexes_to_create.empty()) {
        out.push_back(std::make_unique<LoadLocalTextIndexesAction>());
    }
}
}  // namespace milvus::segcore
