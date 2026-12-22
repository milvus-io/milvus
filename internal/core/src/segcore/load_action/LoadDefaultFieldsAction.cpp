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
LoadExecutionContext::InstallDefaultFields() {
    segment.FillDefaultValueFields(diff.fields_to_fill_default,
                                   segment_load_info,
                                   schema_snapshot,
                                   committer,
                                   diff.default_field_policies);
}

namespace {
using namespace load_resource;

bool
DefaultMmap(const LoadEstimateContext& ctx, FieldId id) {
    const auto& policies = ctx.diff.default_field_policies;
    if (auto it = policies.find(id); it != policies.end()) {
        return it->second.enable_mmap;
    }
    // TODO(plan): Remove this fallback when estimate-only callers supply
    // prepared policies too. Executable plans always provide a policy.
    if (auto it = ctx.retained.find(id); it != ctx.retained.end()) {
        return it->second;
    }
    const auto& fields = *ctx.plan.fields;
    const auto [configured, mmap] = fields.MmapEnabled(id);
    if (configured) {
        return mmap;
    }
    const auto [scalar, vector] = ctx.diff.field_mmap_defaults;
    return IsVectorDataType(fields[id].get_data_type()) ? vector : scalar;
}

class LoadDefaultFieldsAction final : public ILoadAction {
 public:
    LoadDefaultFieldsAction() : ILoadAction(Phase::DefaultFields) {
    }

    void
    Estimate(LoadEstimateContext& ctx) const override {
        auto& plan = ctx.plan;
        const auto& fields = plan.fields;
        const auto& diff = ctx.diff;
        auto& interim = ctx.interim;
        for (const auto id : diff.fields_to_fill_default) {
            const auto& field = (*fields)[id];

            const auto rows = Nonnegative(plan.rows);
            std::optional<uint64_t> struct_text_elements;
            if (const auto it = diff.text_indexes_to_create.find(id);
                it != diff.text_indexes_to_create.end()) {
                const auto& count = it->second.element_count;
                struct_text_elements =
                    count ? *count : TextDocumentCount(field, rows);
            }
            const auto cost = storagev1translator::DefaultValueChunkTranslator::
                EstimateLoadCost(field, rows, struct_text_elements);

            const FillDefaultFieldOp op{id, cost, DefaultMmap(ctx, id)};
            plan.ops.emplace_back(op);
            if (interim.fields.contains(id.get())) {
                interim.default_bytes =
                    SaturatingAdd(interim.default_bytes, op.ResidentBytes());
            }
        }
    }

    void
    Execute(LoadExecutionContext& ctx) const override {
        ctx.InstallDefaultFields();
    }
};
}  // namespace

void
PrepareDefaultFields(const SegmentLoadInfo& info,
                     const LoadDiff& diff,
                     LoadActions& out) {
    if (!diff.fields_to_fill_default.empty()) {
        out.push_back(std::make_unique<LoadDefaultFieldsAction>());
    }
}
}  // namespace milvus::segcore
