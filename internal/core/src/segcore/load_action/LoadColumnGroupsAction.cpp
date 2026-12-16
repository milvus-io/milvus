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
#include "storage/Types.h"
#include "storage/PluginLoader.h"
#include "storage/KeyRetriever.h"
#include "storage/loon_ffi/property_singleton.h"
#include "monitor/QueryMetrics.h"
#include "milvus-storage/reader.h"
namespace milvus::segcore {
void
LoadExecutionContext::InstallColumnGroups() {
    const auto& storage_properties =
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance();
    auto properties = storage_properties.GetProperties(
        {.talon_stage = milvus::storage::kTalonStageLoadOpen});
    auto column_groups = segment_load_info.GetColumnGroups();
    auto arrow_schema = schema_snapshot->ConvertToLoonArrowSchema(
        /*text_lob_as_binary=*/true);
    auto needed_columns = std::make_shared<std::vector<std::string>>();
    needed_columns->reserve(schema_snapshot->get_field_ids().size());
    for (const auto& field_id : schema_snapshot->get_field_ids()) {
        needed_columns->push_back(std::to_string(field_id.get()));
    }
    auto reader = std::shared_ptr<milvus_storage::api::Reader>(
        milvus_storage::api::Reader::create(
            column_groups, arrow_schema, needed_columns, properties)
            .release());
    if (storage::PluginLoader::GetInstance().getCipherPlugin()) {
        reader->set_keyretriever([](const std::string& key_metadata) {
            return storage::KeyRetriever().GetKey(key_metadata);
        });
    }
    committer.Commit(
        [reader = std::move(reader)](RuntimeResourceState& runtime,
                                     PublishedSegmentState&) mutable {
            runtime.reader = std::move(reader);
        });

    const auto& column_groups_to_load = diff.column_groups_to_load;
    const auto& column_groups_to_lazyload = diff.column_groups_to_lazyload;
    const auto& column_groups_to_replace = diff.column_groups_to_replace;
    const auto& column_groups_to_lazyreplace =
        diff.column_groups_to_lazyreplace;
    const auto& local_formats = diff.column_group_formats;

    // The external overload times its entire operation, including
    // system-field synthesis. Internal loads time each batch here.
    using Groups = decltype(diff.column_groups_to_load);
    auto load_batch =
        [&](const Groups& eager, const Groups& lazy, bool replace) {
            if (eager.empty() && lazy.empty()) {
                return;
            }
            milvus::monitor::QueryStageTimer batch_timer(
                milvus::monitor::QueryStage::LoadColumnGroupsBatch);
            segment.LoadColumnGroups(column_groups,
                                     properties,
                                     eager,
                                     lazy,
                                     local_formats,
                                     segment_load_info,
                                     schema_snapshot,
                                     op_ctx,
                                     replace,
                                     committer);
        };
    load_batch(column_groups_to_load, column_groups_to_lazyload, false);
    load_batch(column_groups_to_replace, {}, true);
    load_batch({}, column_groups_to_lazyreplace, true);
}

namespace {
using namespace load_resource;

class LoadColumnGroupsAction final : public ILoadAction {
 public:
    LoadColumnGroupsAction() : ILoadAction(Phase::ColumnGroups) {
    }

    void
    Estimate(LoadEstimateContext& ctx) const override {
        ctx.ResolveInputs();
    }

    void
    Execute(LoadExecutionContext& ctx) const override {
        ctx.InstallColumnGroups();
    }
};
}  // namespace

void
PrepareColumnGroups(const SegmentLoadInfo& info,
                    const LoadDiff& diff,
                    LoadActions& out) {
    if (!diff.load_external_manifest &&
        (!diff.column_groups_to_load.empty() ||
         !diff.column_groups_to_replace.empty() ||
         !diff.column_groups_to_lazyload.empty() ||
         !diff.column_groups_to_lazyreplace.empty())) {
        out.push_back(std::make_unique<LoadColumnGroupsAction>());
    }
}
}  // namespace milvus::segcore
