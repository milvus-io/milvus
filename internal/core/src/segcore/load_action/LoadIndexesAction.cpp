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
LoadExecutionContext::InstallIndexes() {
    if (!diff.indexes_to_load.empty()) {
        segment.LoadBatchIndexes(trace_ctx,
                                 diff.indexes_to_load,
                                 schema_snapshot,
                                 op_ctx,
                                 false,
                                 committer);
    }

    CheckCancellation(op_ctx,
                      segment.get_segment_id(),
                      "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (!diff.indexes_to_replace.empty()) {
        segment.LoadBatchIndexes(trace_ctx,
                                 diff.indexes_to_replace,
                                 schema_snapshot,
                                 op_ctx,
                                 true,
                                 committer);
    }
}

namespace {
using namespace load_resource;

class LoadIndexesAction final : public ILoadAction {
 public:
    LoadIndexesAction() : ILoadAction(Phase::Indexes) {
    }

    void
    Estimate(LoadEstimateContext& ctx) const override {
        auto& plan = ctx.plan;
        const auto& diff = ctx.diff;
        auto add_indexes = [&](const auto& indexes) {
            for (const auto& [id, entries] : indexes) {
                for (const auto& index : entries) {
                    if (index.use_lazy_slot) {
                        const auto build = diff.text_indexes_to_create.find(id);
                        if (build == diff.text_indexes_to_create.end() ||
                            !build->second.reads_scalar_index) {
                            continue;
                        }
                    }
                    if (!plan.fields->has_field(
                            FieldId(index.schema.fieldid()))) {
                        continue;
                    }
                    LoadIndexOp op;
                    auto* info = &op.info;
                    *info->mutable_field() = index.schema;
                    info->set_enable_mmap(index.enable_mmap);
                    info->set_index_engine_version(index.index_engine_version);
                    info->set_index_file_size(index.index_size);
                    info->set_num_rows(index.num_rows);
                    if (index.encrypted.has_value()) {
                        info->set_encryption_state(
                            *index.encrypted
                                ? proto::index::INDEX_ENCRYPTION_ENCRYPTED
                                : proto::index::INDEX_ENCRYPTION_PLAIN);
                    }
                    for (const auto& [key, value] : index.index_params) {
                        (*info->mutable_index_params())[key] = value;
                    }
                    plan.ops.emplace_back(std::move(op));
                }
            }
        };
        // TODO(plan): Capture whether a retained scalar slot used for text
        // construction still needs materialization. It has no load action here.
        add_indexes(diff.indexes_to_load);
        add_indexes(diff.indexes_to_replace);
    }

    void
    Execute(LoadExecutionContext& ctx) const override {
        ctx.InstallIndexes();
    }
};
}  // namespace

void
PrepareIndexes(const SegmentLoadInfo& info,
               const LoadDiff& diff,
               LoadActions& out) {
    if (!diff.indexes_to_load.empty() || !diff.indexes_to_replace.empty()) {
        out.push_back(std::make_unique<LoadIndexesAction>());
    }
}
}  // namespace milvus::segcore
