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
LoadExecutionContext::InstallTextLobPaths() {
    segment.InitTextLobPaths(
        segment_load_info.GetManifestPath(), schema_snapshot, committer);
}

namespace {
using namespace load_resource;

class LoadTextLobPathsAction final : public ILoadAction {
 public:
    LoadTextLobPathsAction() : ILoadAction(Phase::TextLob) {
    }

    void
    Estimate(LoadEstimateContext& ctx) const override {
        // Only the per-field path is installed here. Body reads belong to
        // subsequent access. Bound each prefix by the serialized manifest length.
        const auto prefix = ctx.target.GetManifestPath().size();
        for (auto id : ctx.plan.fields->get_field_ids()) {
            if ((*ctx.plan.fields)[id].get_data_type() == DataType::TEXT) {
                constexpr size_t suffix =
                    sizeof("/lobs/") + std::numeric_limits<int64_t>::digits10 +
                    2;
                ctx.plan.lob_path_bytes = SaturatingAdd(
                    ctx.plan.lob_path_bytes,
                    prefix + suffix +
                        sizeof(std::pair<const FieldId, std::string>));
            }
        }
    }

    void
    Execute(LoadExecutionContext& ctx) const override {
        ctx.InstallTextLobPaths();
    }
};
}  // namespace

void
PrepareTextLobPaths(const SegmentLoadInfo& info,
                    const LoadDiff& diff,
                    LoadActions& out) {
    if (info.HasManifestPath()) {
        out.push_back(std::make_unique<LoadTextLobPathsAction>());
    }
}
}  // namespace milvus::segcore
