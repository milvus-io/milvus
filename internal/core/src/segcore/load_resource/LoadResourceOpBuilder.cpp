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

#include "segcore/load_resource/LoadResourceOpBuilder.h"

#include "segcore/load_action/LoadEstimateContext.h"

#include <algorithm>
#include <optional>
#include <utility>

#include "common/Types.h"
#include "common/Utils.h"
#include "segcore/load_resource/LegacyMetadataResolver.h"

namespace milvus::segcore::load_resource {

namespace {
using Groups = LegacyMetadataResolver::Groups;
using Backings = LegacyMetadataResolver::Backings;

// A lazy scalar index becomes resident when a text build gathers from it.
void
AddIndexes(PreparedResourcePlan& plan, const LoadDiff& diff) {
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
                if (!plan.fields->has_field(FieldId(index.schema.fieldid()))) {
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

// A retained sibling can share an already resident source with a new index.
void
AddTextIndexes(PreparedResourcePlan& plan,
               const SegmentLoadInfo& target,
               const LoadDiff& diff,
               const Groups& sources_by_group,
               const Backings& planned_raw_heap) {
    const auto& fields = *plan.fields;
    if (diff.text_indexes_to_load.empty() &&
        diff.text_indexes_to_create.empty()) {
        return;
    }
    const auto rows = plan.rows;
    for (const auto& [id, action] : diff.text_indexes_to_load) {
        if (action.lazy) {
            continue;
        }
        const auto& info = action.info;
        const auto* stats = target.GetTextStatsLog(id.get());
        const bool packed =
            info->files_size() == 1 && info->files(0).ends_with(".v3");

        plan.ops.emplace_back(LoadTextIndexOp{id,
                                              info->index_size(),
                                              stats ? stats->log_size() : 0,
                                              packed,
                                              info->enable_mmap()});
    }
    if (diff.text_indexes_to_create.empty()) {
        return;
    }

    auto sources = LegacyMetadataResolver::ResolveTextSources(
        diff, sources_by_group, planned_raw_heap);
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
        const bool gather =
            build.reads_scalar_index && (diff.indexes_to_load.contains(id) ||
                                         diff.indexes_to_replace.contains(id));
        const bool retained_source =
            !defaulted && !gather && !build.retained_vortex &&
            !build.retained_source_mmap && !planned_raw_heap.contains(id);

        plan.ops.emplace_back(BuildTextIndexOp{id,
                                               docs,
                                               defaulted,
                                               file_backed,
                                               gather,
                                               retained_source,
                                               std::move(sources[id])});
    }
}

// Default payloads also contribute to the input size of interim indexes.
void
AddDefaults(PreparedResourcePlan& plan,
            const LoadDiff& diff,
            const Backings& retained,
            BuildInterimIndexOp& interim) {
    const auto& fields = plan.fields;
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
        const auto cost =
            storagev1translator::DefaultValueChunkTranslator::EstimateLoadCost(
                field, rows, struct_text_elements);

        const auto [has_mmap, mmap] = fields->MmapEnabled(id);
        const auto old = retained.find(id);
        const auto [scalar_mmap, vector_mmap] = diff.field_mmap_defaults;
        const bool default_mmap =
            IsVectorDataType(field.get_data_type()) ? vector_mmap : scalar_mmap;
        const bool mapped = old != retained.end()
                                ? old->second
                                : (has_mmap ? mmap : default_mmap);
        const FillDefaultFieldOp op{id, cost, mapped};
        plan.ops.emplace_back(op);
        if (interim.fields.contains(id.get())) {
            interim.default_bytes =
                SaturatingAdd(interim.default_bytes, op.ResidentBytes());
        }
    }
}
}  // namespace

PreparedResourcePlan
BuildPreparedResourcePlan(const SegmentLoadInfo& target,
                          const LoadDiff& diff,
                          const SealedFieldLayoutPtr& fields,
                          CSegmentLoadEstimateOptions options,
                          const LoadActions& actions) {
    PreparedResourcePlan plan;
    if (!diff.HasChanges()) {
        return plan;
    }
    plan.fields = fields;
    plan.options = options;
    plan.ops.reserve(
        diff.binlogs_to_load.size() + diff.binlogs_to_replace.size() +
        diff.column_groups_to_load.size() +
        diff.column_groups_to_replace.size() +
        diff.column_groups_to_lazyload.size() +
        diff.column_groups_to_lazyreplace.size() +
        diff.fields_to_fill_default.size() + diff.text_indexes_to_load.size() +
        diff.text_indexes_to_create.size() + diff.indexes_to_load.size() +
        diff.indexes_to_replace.size());
    plan.rows = target.GetNumOfRows();
    plan.storage_version = target.GetStorageVersion();
    Backings planned_raw_heap, retained;
    const auto& metadata = target.GetProto();
    const auto& supplied = metadata.binlog_paths().empty()
                               ? metadata.estimate_column_groups()
                               : metadata.binlog_paths();
    for (const auto& [name, build] : diff.struct_offsets_to_build) {
        if (build.source && build.retained_source_mmap.has_value()) {
            retained.emplace(*build.source, *build.retained_source_mmap);
        }
    }
    for (const auto& [id, build] : diff.text_indexes_to_create) {
        if (build.retained_source_mmap &&
            !diff.default_field_policies.contains(id)) {
            retained.emplace(id, *build.retained_source_mmap);
        }
    }

    AddIndexes(plan, diff);
    LegacyMetadataResolver(
        plan, target, diff, supplied, retained, planned_raw_heap)
        .Resolve();
    BuildInterimIndexOp interim;
    for (const auto& ids : diff.interim_indexes_to_build) {
        for (const auto id : ids) {
            interim.fields.insert(id.get());
        }
    }

    LoadEstimateContext ctx{target, diff, plan, supplied, retained,
                            planned_raw_heap, interim};
    for (const auto& action : actions) {
        action->Estimate(ctx);
    }
    AddDefaults(plan, diff, retained, interim);
    auto add_retained_vortex = [&](const RetainedVortexSource& source) {
        plan.ops.emplace_back(LoadRetainedVortexOp{source});
    };
    for (const auto& [name, build] : diff.struct_offsets_to_build) {
        if (build.retained_vortex) {
            add_retained_vortex(*build.retained_vortex);
        }
    }
    for (const auto& [id, build] : diff.text_indexes_to_create) {
        if (build.retained_vortex &&
            !diff.default_field_policies.contains(id)) {
            add_retained_vortex(*build.retained_vortex);
        }
    }
    const auto pk = fields->get_primary_field_id();
    const bool builds_pk =
        !diff.pk_index_warmup.empty() &&
        (plan.storage_version < 2 || diff.pk_index_warmup == "sync");

    if (builds_pk && pk) {
        plan.ops.emplace_back(BuildSystemPkOp{(*fields)[*pk].get_data_type(),
                                              diff.pk_index_sorted});
    }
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
    AddTextIndexes(plan, target, diff, supplied, planned_raw_heap);
    for (const auto* batch :
         {&diff.json_stats_to_load, &diff.json_stats_to_replace}) {
        for (const auto& [id, load] : *batch) {
            const auto& stats = target.GetJsonKeyStatsLogs().at(id.get());

            plan.ops.emplace_back(LoadJsonStatsOp{
                stats.memory_size(), load->stats_size(), load->enable_mmap()});
        }
    }
    if (!diff.struct_offsets_to_build.empty()) {
        plan.ops.emplace_back(
            BuildStructOffsetsOp{diff.struct_offsets_to_build.size()});
    }
    return plan;
}

}  // namespace milvus::segcore::load_resource
