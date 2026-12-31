// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <algorithm>
#include <cctype>
#include <iterator>
#include <memory>
#include <optional>

#include <arrow/util/key_value_metadata.h>

#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "index/Meta.h"
#include "log/Log.h"
#include "mmap/ChunkedColumnGroup.h"
#include "mmap/VortexColumn.h"
#include "common/resource_c.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/manifest.h"
#include "pb/schema.pb.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/IndexConfigGenerator.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentLoadInfo.h"
#include "segcore/Utils.h"
#include "segcore/default_fs.h"
#include "storage/LocalChunkManager.h"
#include "storage/LocalChunkManagerSingleton.h"
#include "storage/MmapManager.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"
#include "mmap/StorageColumn.h"
#include "storage/KeyRetriever.h"

namespace milvus::segcore {

LoadDiffInputState
LoadDiffInputState::Capture(const PublishedSegmentState* snapshot) {
    LoadDiffInputState input;
    if (snapshot == nullptr) {
        return input;
    }
    input.fields = snapshot->fields;
    if (snapshot->fields) {
        const auto& ready = snapshot->field_data_ready_bitset;
        for (const auto field : snapshot->fields->get_field_ids()) {
            const auto pos = field.get() - START_USER_FIELDID;
            auto ready_in = [pos](const auto& bits) {
                return pos >= 0 && static_cast<size_t>(pos) < bits.size() &&
                       bits[pos];
            };
            if (ready_in(ready)) {
                input.raw_ready_fields.insert(field);
            }
            const auto raw = snapshot->index_has_raw_data.find(field);
            const bool has_raw =
                raw != snapshot->index_has_raw_data.end() && raw->second;
            if (ready_in(snapshot->index_ready_bitset)) {
                input.ready_index_raw_data.emplace(field, has_raw);
            } else if (has_raw && ready_in(snapshot->binlog_index_bitset)) {
                input.interim_raw_fields.insert(field);
            }
        }
    }
    if (snapshot->runtime) {
        for (const auto& [name, offsets] :
             snapshot->runtime->struct_to_element_offsets) {
            if (offsets) {
                input.struct_element_counts.emplace(
                    name,
                    StructCounts{offsets->GetRowCount(),
                                 offsets->GetTotalElementCount()});
            }
        }
        // Copy group identities, not columns or pins, across admission.
        std::unordered_map<const VortexColumnGroup*, FieldId> vortex_groups;
        std::unordered_map<const ChunkedColumnGroup*, FieldId> raw_groups;
        for (const auto& [field, column] : snapshot->runtime->fields) {
            input.stored_fields.insert(field);
            const bool mmap = snapshot->runtime->mmap_field_ids.contains(field);
            if (const auto* vortex =
                    dynamic_cast<const VortexColumn*>(column.get())) {
                const auto& group = vortex->Group();
                const auto key =
                    vortex_groups.try_emplace(&group, field).first->second;
                input.vortex_sources.emplace(
                    field,
                    RetainedVortexSource{key,
                                         group.file_size(),
                                         mmap,
                                         group.num_fields(),
                                         group.files().size()});
            } else if (const auto* proxy =
                           dynamic_cast<const ProxyChunkColumn*>(
                               column.get())) {
                RawProjection projection{field, mmap};
                if (input.fields && input.fields->is_external_collection()) {
                    const auto& group = proxy->Group();
                    projection.group_key =
                        raw_groups.try_emplace(&group, field).first->second;
                    projection.field_count = group.NumFieldsInGroup();
                    projection.warmup =
                        WarmupPolicyToString(group.WarmupPolicy());
                }
                input.raw_proxies.emplace(field, std::move(projection));
            }
        }
        input.text_indexes = snapshot->runtime->indexes.Keys(IndexKind::Text);
        for (const auto& [field, config] :
             snapshot->runtime->vec_binlog_config) {
            input.interim_index_fields.insert(field);
        }
    }
    return input;
}

ManifestFieldMetadata::ManifestFieldMetadata(
    std::shared_ptr<milvus_storage::api::ColumnGroups> groups,
    std::shared_ptr<const ExternalStructBindings> struct_bindings)
    : groups(std::move(groups)), struct_bindings(std::move(struct_bindings)) {
    // Storage resolves projected columns by dereferencing each group.
    if (this->groups &&
        std::find(this->groups->begin(), this->groups->end(), nullptr) !=
            this->groups->end()) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "manifest contains a null column group");
    }
}

std::pair<SegmentLoadInfo, SealedFieldLayoutPtr>
SegmentLoadInfo::PrepareForLoad(const ProtoType& info,
                                SealedFieldLayoutPtr fields,
                                const SegmentLoadInfo& current,
                                bool restrict_to_load_fields,
                                ManifestFieldMetadata metadata) {
    SegmentLoadInfo prepared(info);
    if (metadata.groups) {
        prepared.SetCachedManifestMetadata(std::move(metadata));
    } else {
        prepared.InheritCachedColumnGroupsFrom(current);
    }
    fields = prepared.BindManifestFields(fields);
    prepared.restrict_load_fields_ =
        restrict_to_load_fields || fields->HasExplicitLoadScope();
    prepared.SetFieldSelection(*fields);
    prepared.BuildCache(fields);
    return {std::move(prepared), std::move(fields)};
}

void
SegmentLoadInfo::BuildCache(const SealedFieldLayoutPtr& fields) {
    BuildFieldBinlogCache();

    // Single derivation point for index identity: field_index_id_cache_ (which
    // indexes exist) and converted_field_index_cache_ (what they are, and where
    // their files are). When the segment manifest carries the index files, this is
    // the only place that has to learn to read them from there.

    // Convert index infos to LoadIndexInfo and build per-field cache
    converted_field_index_cache_.clear();
    field_index_id_cache_.clear();
    field_index_has_raw_data_.clear();
    // per field: {number of indexes, number of them that can provide raw data}
    std::unordered_map<FieldId, std::pair<size_t, size_t>> raw_data_counts;
    const auto pk_fid = fields->get_primary_field_id().value_or(FieldId(-1));
    for (int i = 0; i < info_.index_infos_size(); i++) {
        const auto& index_info = info_.index_infos(i);
        if (index_info.index_file_paths_size() == 0) {
            continue;
        }
        auto field_id = FieldId(index_info.fieldid());
        if (!HasFieldInSchema(field_id)) {
            continue;
        }
        field_index_id_cache_[field_id].push_back(index_info.indexid());
        auto load_index_info = ConvertFieldIndexInfoToLoadIndexInfo(
            &index_info, info_.segmentid(), fields);
        // Use metadata-only estimates for capabilities, not as an override
        // of the translator's file-aware loading resource estimate.
        auto request = milvus::index::IndexLoadResource(
            load_index_info.field_type,
            load_index_info.element_type,
            load_index_info.index_engine_version,
            load_index_info.index_size,
            load_index_info.index_params,
            load_index_info.enable_mmap,
            load_index_info.num_rows,
            load_index_info.dim,
            load_index_info.encrypted);
        // Count total indexes and indexes with raw data per non-primary
        // field: primary key columns are always loaded for Delete and PK
        // lookups, and only single-index fields skip raw columns below.
        auto& counts = raw_data_counts[field_id];
        ++counts.first;
        if (field_id != pk_fid &&
            milvus::index::CanUseIndexRawDataForField(
                load_index_info.field_type, request.has_raw_data)) {
            ++counts.second;
        }
        converted_field_index_cache_[field_id].push_back(
            std::move(load_index_info));
    }

    // Single-index rule: a field-level raw-data answer applies only when the
    // field carries a single index that provides raw data. When a field has
    // two or more indexes, keep it out of this set so the raw column stays
    // loaded (matching NormalizePublishedState and StorageV3).
    for (const auto& [field_id, counts] : raw_data_counts) {
        if (counts.first == 1 && counts.second == 1) {
            field_index_has_raw_data_.insert(field_id);
        }
    }
}

std::shared_ptr<milvus_storage::api::ColumnGroups>
SegmentLoadInfo::LoadPlanningMetadata() const {
    auto manifest_path = GetManifestPath();
    if (manifest_path.empty()) {
        return nullptr;
    }
    // return cached result if exists
    if (manifest_metadata_.groups) {
        return manifest_metadata_.groups;
    }
    auto properties =
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .GetProperties(
                {.talon_stage = milvus::storage::kTalonStageManifest});

    auto loon_manifest = ::GetLoonManifest(manifest_path, properties);
    manifest_metadata_ = {std::make_shared<milvus_storage::api::ColumnGroups>(
                              loon_manifest->columnGroups()),
                          ReadExternalStructBindings(*loon_manifest)};
    return manifest_metadata_.groups;
}

std::shared_ptr<milvus_storage::api::ColumnGroups>
SegmentLoadInfo::GetColumnGroups() const {
    AssertInfo(!HasManifestPath() || manifest_metadata_.groups != nullptr,
               "manifest metadata must be prepared before accessing groups");
    return manifest_metadata_.groups;
}

SealedFieldLayoutPtr
SegmentLoadInfo::BindManifestFields(const SealedFieldLayoutPtr& fields) const {
    if (!fields->is_external_collection() || !HasManifestPath()) {
        return fields;
    }
    auto groups = LoadPlanningMetadata();
    auto mapping = IsMilvusTableExternalSpec(fields->get_external_spec())
                       ? ResolveMilvusTableFieldIdMapping(*groups)
                       : ReadMilvusTableFieldIdMapping(*groups);
    return fields->WithManifestMapping(std::move(mapping),
                                       manifest_metadata_.struct_bindings);
}

void
SegmentLoadInfo::InheritCachedColumnGroupsFrom(const SegmentLoadInfo& source) {
    if (source.HasManifestPath() &&
        ::IsSameLoonManifestPath(source.GetManifestPath(), GetManifestPath())) {
        manifest_metadata_ = source.manifest_metadata_;
    }
}

// Looks up a storage column in the cached manifest column groups only.
bool
SegmentLoadInfo::HasManifestColumn(const std::string& column_name) const {
    auto column_groups = manifest_metadata_.groups;
    if (column_groups == nullptr) {
        return false;
    }
    for (const auto& group : *column_groups) {
        if (group == nullptr) {
            continue;
        }
        for (const auto& column : group->columns) {
            if (column == column_name) {
                return true;
            }
        }
    }
    return false;
}

LoadIndexInfo
SegmentLoadInfo::ConvertFieldIndexInfoToLoadIndexInfo(
    const proto::segcore::FieldIndexInfo* field_index_info,
    int64_t segment_id,
    const SealedFieldLayoutPtr& fields) const {
    LoadIndexInfo load_index_info;

    load_index_info.segment_id = segment_id;
    // Extract field ID
    auto field_id = FieldId(field_index_info->fieldid());
    load_index_info.field_id = field_id.get();
    load_index_info.collection_id = GetCollectionID();
    load_index_info.partition_id = GetPartitionID();
    load_index_info.shard = GetInsertChannel();

    // Get field type from schema
    const auto& field_meta = fields->operator[](field_id);
    load_index_info.field_type = field_meta.get_data_type();
    load_index_info.element_type = field_meta.get_element_type();

    // Set index metadata
    load_index_info.index_id = field_index_info->indexid();
    load_index_info.index_build_id = field_index_info->buildid();
    load_index_info.index_version = field_index_info->index_version();
    load_index_info.index_store_path_version =
        field_index_info->index_store_path_version();
    load_index_info.index_engine_version =
        static_cast<IndexVersion>(field_index_info->current_index_version());
    load_index_info.index_size = field_index_info->index_size();
    load_index_info.num_rows = field_index_info->num_rows();
    load_index_info.schema = field_meta.ToProto();
    switch (field_index_info->encryption_state()) {
        case proto::index::INDEX_ENCRYPTION_PLAIN:
            load_index_info.encrypted = false;
            break;
        case proto::index::INDEX_ENCRYPTION_ENCRYPTED:
            load_index_info.encrypted = true;
            break;
        default:
            load_index_info.encrypted.reset();
    }

    // Copy index file paths, excluding indexParams file
    for (const auto& file_path : field_index_info->index_file_paths()) {
        size_t last_slash = file_path.find_last_of('/');
        std::string filename = (last_slash != std::string::npos)
                                   ? file_path.substr(last_slash + 1)
                                   : file_path;

        if (filename != "indexParams") {
            load_index_info.index_files.push_back(file_path);
        }
    }

    auto& mmap_config = storage::MmapManager::GetInstance().GetMmapConfig();
    auto use_mmap = IsVectorDataType(field_meta.get_data_type())
                        ? mmap_config.GetVectorIndexEnableMmap()
                        : mmap_config.GetScalarIndexEnableMmap();

    // Set index params
    for (const auto& kv_pair : field_index_info->index_params()) {
        if (kv_pair.key() == "mmap.enabled") {
            std::string lower;
            std::transform(kv_pair.value().begin(),
                           kv_pair.value().end(),
                           std::back_inserter(lower),
                           ::tolower);
            // Accept the boolean aliases allowed by Go index validation.
            use_mmap = lower == "true" || lower == "1" || lower == "t";
        }
        // Extract warmup policy from index params
        if (kv_pair.key() == "warmup") {
            load_index_info.warmup_policy = kv_pair.value();
        }
        load_index_info.index_params[kv_pair.key()] = kv_pair.value();
    }

    // Register every required index, but do not prewarm unhinted fields.
    if (!fields->ShouldPreload(field_id)) {
        load_index_info.warmup_policy = "disable";
    }

    // Inject scalar index version into index_params for scalar indexes
    auto scalar_version = field_index_info->current_scalar_index_version();
    if (scalar_version > 0) {
        load_index_info
            .index_params[milvus::index::SCALAR_INDEX_ENGINE_VERSION] =
            std::to_string(scalar_version);
    }
    size_t dim =
        IsVectorDataType(field_meta.get_data_type()) &&
                !IsSparseFloatVectorDataType(field_meta.get_data_type())
            ? field_meta.get_dim()
            : 1;
    load_index_info.dim = dim;
    load_index_info.mmap_dir_path =
        milvus::storage::LocalChunkManagerSingleton::GetInstance()
            .GetChunkManager()
            ->GetRootPath();
    load_index_info.enable_mmap = use_mmap;

    return load_index_info;
}

std::shared_ptr<proto::indexcgo::LoadTextIndexInfo>
SegmentLoadInfo::ConvertTextIndexStatsToLoadTextIndexInfo(
    const proto::segcore::TextIndexStats& text_index_stats,
    FieldId field_id,
    const SealedFieldLayoutPtr& fields) const {
    auto info = std::make_shared<proto::indexcgo::LoadTextIndexInfo>();

    info->set_fieldid(text_index_stats.fieldid());
    info->set_version(text_index_stats.version());
    info->set_buildid(text_index_stats.buildid());
    for (const auto& f : text_index_stats.files()) {
        info->add_files(f);
    }

    const auto& field_meta = fields->operator[](field_id);
    *info->mutable_schema() = field_meta.ToProto();

    info->set_collectionid(GetCollectionID());
    info->set_partitionid(GetPartitionID());
    info->set_load_priority(GetPriority());

    // Text match index mmap config is based on the scalar field mmap
    auto& mmap_config = storage::MmapManager::GetInstance().GetMmapConfig();
    auto [field_has_setting, field_mmap_enabled] =
        fields->MmapEnabled(field_id);
    bool enable_mmap = field_has_setting
                           ? field_mmap_enabled
                           : mmap_config.GetScalarFieldEnableMmap();
    info->set_enable_mmap(enable_mmap);
    info->set_index_size(text_index_stats.memory_size());
    info->set_current_scalar_index_version(
        text_index_stats.current_scalar_index_version());

    // Text match index warmup policy based on scalar field's warmup
    auto [field_has_warmup, field_warmup_policy] =
        fields->WarmupPolicy(field_id, /*is_vector=*/false, /*is_index=*/false);
    if (field_has_warmup) {
        info->set_warmup_policy(field_warmup_policy);
    }

    // Propagate base_path for unified (basePath + relativeFiles) model
    if (!text_index_stats.base_path().empty()) {
        info->set_base_path(text_index_stats.base_path());
    }

    return info;
}

std::shared_ptr<proto::indexcgo::LoadJsonKeyIndexInfo>
SegmentLoadInfo::ConvertJsonKeyStatsToLoadJsonKeyIndexInfo(
    const proto::segcore::JsonKeyStats& json_key_stats,
    FieldId field_id,
    const SealedFieldLayoutPtr& fields) const {
    auto info = std::make_shared<proto::indexcgo::LoadJsonKeyIndexInfo>();

    info->set_fieldid(json_key_stats.fieldid());
    info->set_version(json_key_stats.version());
    info->set_buildid(json_key_stats.buildid());
    for (const auto& f : json_key_stats.files()) {
        info->add_files(f);
    }

    const auto& field_meta = fields->operator[](field_id);
    *info->mutable_schema() = field_meta.ToProto();

    info->set_collectionid(GetCollectionID());
    info->set_partitionid(GetPartitionID());
    info->set_load_priority(GetPriority());
    info->set_stats_size(json_key_stats.log_size());

    auto& mmap_config = storage::MmapManager::GetInstance().GetMmapConfig();
    info->set_enable_mmap(mmap_config.GetJsonStatsEnableMmap());
    info->set_mmap_dir_path(mmap_config.GetJsonStatsMmapPath());

    auto [field_has_warmup, field_warmup_policy] =
        fields->WarmupPolicy(field_id, /*is_vector=*/false, /*is_index=*/false);
    if (field_has_warmup) {
        info->set_warmup_policy(field_warmup_policy);
    }

    if (!json_key_stats.base_path().empty()) {
        info->set_base_path(json_key_stats.base_path());
    }

    return info;
}

void
SegmentLoadInfo::ComputeDiffIndexes(LoadDiff& diff, SegmentLoadInfo& new_info) {
    // Get current index IDs from the lightweight identity cache.
    std::set<int64_t> current_index_ids;
    // Build a set of field IDs that currently have indexes loaded
    std::set<FieldId> current_indexed_fields;
    for (const auto& [field_id, index_ids] : field_index_id_cache_) {
        current_indexed_fields.insert(field_id);
        for (auto index_id : index_ids) {
            current_index_ids.insert(index_id);
        }
    }

    std::set<int64_t> new_index_ids;
    for (const auto& [field_id, index_ids] : new_info.field_index_id_cache_) {
        if (!new_info.HasFieldInSchema(field_id)) {
            continue;
        }
        for (auto index_id : index_ids) {
            new_index_ids.insert(index_id);
        }
    }
    // Find indexes to load/replace: indexes in new_info but not in current.
    // Scalar indexes always use indexes_to_load + indexes_to_drop by indexID;
    // indexes_to_replace is reserved strictly for vector index replacement.
    for (const auto& [field_id, load_index_infos] :
         new_info.converted_field_index_cache_) {
        if (!new_info.HasFieldInSchema(field_id)) {
            continue;
        }
        for (const auto& load_index_info : load_index_infos) {
            if (current_index_ids.find(load_index_info.index_id) ==
                current_index_ids.end()) {
                auto& actions = (IsVectorDataType(load_index_info.field_type) &&
                                 current_indexed_fields.contains(field_id))
                                    ? diff.indexes_to_replace[field_id]
                                    : diff.indexes_to_load[field_id];
                auto& action = actions.emplace_back(load_index_info);
                action.warmup_policy = WarmupPolicyToString(
                    getCacheWarmupPolicy(action.warmup_policy,
                                         IsVectorDataType(action.field_type),
                                         true));
                action.use_lazy_slot = CanLazyCreateSealedIndexSlot(action);
            }
        }
    }

    // Find indexes to drop by indexID. Vector replacement retires the previous
    // index inside LoadVecIndex rather than emitting a separate drop.
    for (const auto& [field_id, index_ids] : field_index_id_cache_) {
        if (diff.indexes_to_replace.count(field_id) > 0) {
            continue;
        }
        for (auto index_id : index_ids) {
            if (new_info.HasFieldInSchema(field_id) &&
                new_index_ids.find(index_id) != new_index_ids.end()) {
                continue;
            }
            diff.indexes_to_drop[field_id].insert(index_id);
        }
    }
}

void
SegmentLoadInfo::ComputeDiffBinlogs(LoadDiff& diff,
                                    SegmentLoadInfo& new_info,
                                    const SealedFieldLayoutPtr& old_fields,
                                    const SealedFieldLayoutPtr& fields,
                                    const LoadDiffInputState& existing) {
    auto prefer_field_data =
        SegcoreConfig::default_config()
            .get_prefer_field_data_when_index_has_raw_data();

    // field id -> binlog group id
    std::map<int64_t, int64_t> current_fields;
    for (int i = 0; i < GetBinlogPathCount(); i++) {
        auto& field_binlog = GetBinlogPath(i);
        std::vector<int64_t> child_fields(field_binlog.child_fields().begin(),
                                          field_binlog.child_fields().end());
        // v1 or legacy, group id == field id
        if (child_fields.empty()) {
            child_fields.emplace_back(field_binlog.fieldid());
        }

        for (auto child_id : child_fields) {
            if (HasFieldInSchema(FieldId(child_id))) {
                current_fields[child_id] = field_binlog.fieldid();
            }
        }
    }

    // Two FieldBinlogs at the same group id are equivalent only when their
    // underlying log files (log_path sequence) match. Compaction/version
    // bumps can swap files under the same fieldid, and without detecting
    // that here the loader never evicts the stale column cache.
    auto same_binlog_files = [](const proto::segcore::FieldBinlog& a,
                                const proto::segcore::FieldBinlog& b) -> bool {
        if (a.binlogs_size() != b.binlogs_size()) {
            return false;
        }
        for (int j = 0; j < a.binlogs_size(); j++) {
            if (a.binlogs(j).log_path() != b.binlogs(j).log_path()) {
                return false;
            }
        }
        return true;
    };

    const auto has_resident_column = [&](FieldId id) {
        return fields_filled_with_default_.contains(id) ||
               existing.stored_fields.contains(id) ||
               existing.raw_ready_fields.contains(id);
    };
    std::map<int64_t, int64_t> new_binlog_fields;
    for (int i = 0; i < new_info.GetBinlogPathCount(); i++) {
        auto& new_field_binlog = new_info.GetBinlogPath(i);
        std::vector<FieldId> ids_to_load;
        std::vector<FieldId> ids_to_replace;
        std::vector<int64_t> child_fields(
            new_field_binlog.child_fields().begin(),
            new_field_binlog.child_fields().end());
        // v1 or legacy, group id == field id
        if (child_fields.empty()) {
            child_fields.emplace_back(new_field_binlog.fieldid());
        }

        auto* cur_field_binlog =
            GetFieldBinlog(FieldId(new_field_binlog.fieldid()));
        bool group_files_changed =
            cur_field_binlog != nullptr &&
            !same_binlog_files(*cur_field_binlog, new_field_binlog);

        bool can_drop_vector_group = !prefer_field_data;
        bool gained_skippable_index = false;
        for (auto child_id : child_fields) {
            auto child_field_id = FieldId(child_id);
            if (!new_info.HasFieldInSchema(child_field_id)) {
                continue;
            }
            new_binlog_fields[child_id] = new_field_binlog.fieldid();
            // current_fields is keyed by child field id, so look up the
            // child — keying by new_field_binlog.fieldid() misses multi-
            // field groups (whose group id is not itself a map key) and
            // spuriously classifies unchanged groups as moved.
            auto iter = current_fields.find(child_id);
            const bool was_in_current = iter != current_fields.end();
            const bool had_resident_column =
                !was_in_current && has_resident_column(child_field_id);
            // A binlog entry needs (re)loading when
            //   (a) the group this child belongs to differs between
            //       current and new,
            //   (b) the group maps the same way but the underlying log
            //       files changed (e.g. compaction rewrote the segment), or
            //   (c) the field previously relied on index raw data and no longer
            //       does (index dropped, replaced by non-raw, or joined by a
            //       second index).
            const bool group_mapping_differs =
                !was_in_current || iter->second != new_field_binlog.fieldid();
            const bool skipped_before =
                IndexSkipsRawFieldData(child_field_id, old_fields);
            const bool skips_now =
                new_info.IndexSkipsRawFieldData(child_field_id, fields);
            can_drop_vector_group = can_drop_vector_group && skips_now &&
                                    (*fields)[child_field_id].is_vector();
            gained_skippable_index |=
                ((was_in_current && !skipped_before) || had_resident_column) &&
                skips_now;
            const bool restore_raw =
                !prefer_field_data && skipped_before && !skips_now;
            if (!group_mapping_differs && !group_files_changed &&
                !restore_raw) {
                continue;
            }
            // Pre-existing children go to replace (to evict stale cached
            // columns); genuinely new children go to load.
            if (was_in_current || had_resident_column || restore_raw) {
                ids_to_replace.emplace_back(child_id);
            } else {
                ids_to_load.emplace_back(child_id);
            }
        }
        // Release resident columns only when the whole vector group can go.
        if (can_drop_vector_group && gained_skippable_index) {
            for (auto child_id : child_fields) {
                const FieldId id(child_id);
                if (new_info.HasFieldInSchema(id) &&
                    (current_fields.contains(child_id) ||
                     has_resident_column(id))) {
                    diff.field_data_to_drop.insert(id);
                }
            }
            continue;
        }
        if (!ids_to_load.empty()) {
            diff.binlogs_to_load.emplace_back(ids_to_load, new_field_binlog);
        }
        if (!ids_to_replace.empty()) {
            diff.binlogs_to_replace.emplace_back(ids_to_replace,
                                                 new_field_binlog);
        }
    }

    // Find field data to drop: fields in current but not in new_info.
    for (const auto& [field_id, group_id] : current_fields) {
        auto fid = FieldId(field_id);
        if (!new_info.HasFieldInSchema(fid)) {
            diff.field_data_to_drop.emplace(field_id);
            continue;
        }
        if (new_binlog_fields.find(field_id) == new_binlog_fields.end()) {
            if (prefer_field_data &&
                new_info.IndexSkipsRawFieldData(fid, fields)) {
                continue;
            }
            diff.field_data_to_drop.emplace(field_id);
        }
    }
}

void
SegmentLoadInfo::ComputeColumnLoaderDiff(
    LoadDiff& diff,
    const SegmentLoadInfo& target,
    const SealedFieldLayoutPtr& fields,
    const LoadDiffInputState& existing) const {
    const auto& config = SegcoreConfig::default_config();
    const auto& old_fields = existing.fields ? existing.fields : fields;
    const bool prefer_field_data =
        config.get_prefer_field_data_when_index_has_raw_data();
    const auto groups = target.LoadPlanningMetadata();
    const auto previous = LoadPlanningMetadata();
    const auto pk = fields->get_primary_field_id();
    const auto& mmap = storage::MmapManager::GetInstance().GetMmapConfig();

    // Bind policies only for fields that can use a logical accessor. The
    // physical diff below still covers every column in both manifests.
    auto arrow_fields = fields->ConvertToLoonArrowSchema(true)->fields();
    std::unordered_set<FieldId> accessor_fields;
    for (auto& field : arrow_fields) {
        const FieldId id(std::stoll(field->name()));
        if (id.get() < START_USER_FIELDID || pk == id ||
            !target.HasFieldInSchema(id)) {
            continue;
        }
        const auto& meta = (*fields)[id];
        if (!StorageColumn::Supports(meta) || meta.enable_match() ||
            GetStructNameForArrayField(meta) ||
            target.IsInterimIndexCandidate(id, fields, diff) ||
            (meta.get_data_type() == DataType::GEOMETRY &&
             config.get_enable_geometry_cache())) {
            continue;
        }
        accessor_fields.insert(id);
        const bool eager =
            target.ShouldEagerLoadManifestField(id, fields, prefer_field_data);
        const auto [has_warmup, warmup] =
            fields->WarmupPolicy(id, false, false);
        const auto [has_mmap, use_mmap] = fields->MmapEnabled(id);
        const bool mmap_enabled =
            has_mmap ? use_mmap : mmap.GetScalarFieldEnableMmap();
        field = field->WithMergedMetadata(arrow::key_value_metadata(
            {"preload", "warmup", "mmap", "has_index"},
            {eager ? "true" : "false",
             WarmupPolicyToString(getCacheWarmupPolicy(
                 has_warmup ? warmup : "", false, false, eager)),
             mmap_enabled ? "true" : "false",
             target.HasPersistedIndex(id) ? "true" : "false"}));
    }

    using milvus_storage::api::Manifest;
    auto loader = milvus_storage::api::ColumnLoader::create(
        std::make_shared<const Manifest>(*groups),
        arrow::schema(std::move(arrow_fields)),
        config.GetColumnLoaderProperties(),
        storage::MakeManifestKeyRetriever(fields->NeedsManifestKeyRetriever()));
    const auto changes = loader->diff(
        previous ? std::make_shared<const Manifest>(*previous) : nullptr);
    if (!changes.ok()) {
        throw milvus_storage::ToSegcoreError(changes.status());
    }
    for (const auto& name : changes->removed) {
        const FieldId id(std::stoll(name));
        if (HasFieldInSchema(id) &&
            (!target.HasFieldInSchema(id) || !prefer_field_data ||
             !target.IndexSkipsRawFieldData(id, fields))) {
            diff.field_data_to_drop.insert(id);
        }
    }

    const std::unordered_set<std::string_view> added(changes->added.begin(),
                                                     changes->added.end());
    const std::unordered_set<std::string_view> replaced(
        changes->replaced.begin(), changes->replaced.end());
    auto formats = ResolveVortexColumnGroupLocalFormats(groups, fields);
    for (int i = 0; i < groups->size(); ++i) {
        const auto& group = *groups->at(i);
        // Native Vortex tasks expand to all siblings. Use projected readers
        // for physical fields in a group shared with a logical accessor.
        if (formats[i] == VortexColumnGroupLocalFormat::Vortex &&
            std::any_of(group.columns.begin(),
                        group.columns.end(),
                        [&](const auto& name) {
                            return accessor_fields.contains(
                                FieldId(std::stoll(name)));
                        })) {
            formats[i] = VortexColumnGroupLocalFormat::Raw;
        }

        const bool vortex = formats[i] == VortexColumnGroupLocalFormat::Vortex;
        bool reproject = false;
        if (vortex && previous) {
            // Storage compares files per column. A native Vortex projection
            // also shares its backing and warmup across the selected fields.
            const RetainedVortexSource* source = nullptr;
            size_t projected_fields = 0;
            bool was_eager = false, now_eager = false;
            for (const auto& name : group.columns) {
                const FieldId id(std::stoll(name));
                const bool selected = target.HasFieldInSchema(id);
                if (HasFieldInSchema(id) != selected ||
                    (selected && old_fields != fields &&
                     !old_fields->SameVortexLoadPolicy(id, *fields))) {
                    reproject = true;
                    break;
                }
                if (!selected) {
                    continue;
                }
                // A merge changes the source identity, a split its field count.
                ++projected_fields;
                const auto it = existing.vortex_sources.find(id);
                if (it != existing.vortex_sources.end()) {
                    if (source && source->group_key != it->second.group_key) {
                        reproject = true;
                        break;
                    }
                    source = &it->second;
                }
                was_eager = was_eager || ShouldEagerLoadManifestField(
                                             id, old_fields, prefer_field_data);
                now_eager = now_eager || target.ShouldEagerLoadManifestField(
                                             id, fields, prefer_field_data);
            }
            reproject |= (source && source->field_count != projected_fields) ||
                         was_eager != now_eager;
        }

        std::vector<FieldId> load_fields;
        std::vector<FieldId> replace_fields;
        for (const auto& name : group.columns) {
            const FieldId id(std::stoll(name));
            const bool retained = !added.contains(name) && HasFieldInSchema(id);
            if (!target.HasFieldInSchema(id)) {
                if (retained) {
                    diff.field_data_to_drop.insert(id);
                }
                continue;
            }
            const bool had_resident_column =
                !retained && (fields_filled_with_default_.contains(id) ||
                              existing.stored_fields.contains(id) ||
                              existing.raw_ready_fields.contains(id));
            const bool skip_raw =
                !prefer_field_data && target.IndexSkipsRawFieldData(id, fields);
            if (id.get() >= START_USER_FIELDID && skip_raw &&
                (*fields)[id].is_vector()) {
                if ((retained && !IndexSkipsRawFieldData(id, old_fields)) ||
                    had_resident_column) {
                    diff.field_data_to_drop.insert(id);
                }
                continue;
            }
            const bool restore_raw = !prefer_field_data && !skip_raw &&
                                     IndexSkipsRawFieldData(id, old_fields);
            const bool replace = had_resident_column || restore_raw ||
                                 (retained && replaced.contains(name));
            if (accessor_fields.contains(id)) {
                const bool policy_changed =
                    retained && old_fields != fields &&
                    !old_fields->SameVortexLoadPolicy(id, *fields);
                diff.use_column_loader = true;
                if (!retained || replace || policy_changed ||
                    (existing.fields && !existing.stored_fields.contains(id)) ||
                    ShouldEagerLoadManifestField(
                        id, old_fields, prefer_field_data) !=
                        target.ShouldEagerLoadManifestField(
                            id, fields, prefer_field_data)) {
                    diff.needed_columns.push_back(name);
                    diff.loaded_column_fields.insert(id);
                }
                continue;
            }

            // System fields, primary keys and physical consumers use the
            // same storage delta, with group tasks for their chunk readers.
            const bool backend_changed =
                existing.stored_fields.contains(id) &&
                existing.vortex_sources.contains(id) != vortex;
            if (retained && !replace && !backend_changed && !reproject) {
                continue;
            }
            if (target.ShouldEagerLoadManifestField(
                    id, fields, prefer_field_data)) {
                (replace ? replace_fields : load_fields).push_back(id);
            } else {
                auto& lazy = replace ? diff.column_groups_to_lazyreplace
                                     : diff.column_groups_to_lazyload;
                lazy.emplace_back(i, std::vector<FieldId>{id});
            }
        }
        if (!load_fields.empty()) {
            diff.column_groups_to_load.emplace_back(i, std::move(load_fields));
        }
        if (!replace_fields.empty()) {
            diff.column_groups_to_replace.emplace_back(
                i, std::move(replace_fields));
        }
    }
    if (diff.HasColumnGroupActions()) {
        diff.column_group_formats = std::move(formats);
    }
    if (!diff.needed_columns.empty()) {
        diff.column_loader = std::move(loader);
    }
}

void
SegmentLoadInfo::ComputeDiffColumnGroups(LoadDiff& diff,
                                         SegmentLoadInfo& new_info,
                                         const SealedFieldLayoutPtr& fields,
                                         const LoadDiffInputState& existing) {
    const auto& config = SegcoreConfig::default_config();
    const bool use_loader = config.get_use_column_loader() &&
                            new_info.GetStorageVersion() == STORAGE_V3;
    if (use_loader) {
        ComputeColumnLoaderDiff(diff, new_info, fields, existing);
        return;
    }

    const auto& old_fields = existing.fields ? existing.fields : fields;
    const bool prefer_field_data =
        config.get_prefer_field_data_when_index_has_raw_data();
    const auto cur_column_group =
        HasManifestPath()
            ? LoadPlanningMetadata()
            : std::make_shared<milvus_storage::api::ColumnGroups>();
    auto new_column_group = new_info.LoadPlanningMetadata();

    AssertInfo(cur_column_group, "current column groups shall not be null");
    AssertInfo(new_column_group, "new column groups shall not be null");

    // A field can move between groups without changing its backing files.
    // Manifest group indices are local to each revision, not stable IDs.
    std::map<int64_t, size_t> cur_field_to_group;
    for (size_t i = 0; i < cur_column_group->size(); ++i) {
        const auto& cg = cur_column_group->at(i);
        if (!cg) {
            continue;
        }
        for (const auto& column : cg->columns) {
            auto field_id = std::stoll(column);
            if (HasFieldInSchema(FieldId(field_id))) {
                cur_field_to_group[field_id] = i;
            }
        }
    }

    // Compare path + row range: storage v2 packed files can share a path
    // across compactions while the row window (start_index/end_index)
    // changes, so path-only comparison would leave stale cache in place.
    auto same_files =
        [](const std::vector<milvus_storage::api::ColumnGroupFile>& a,
           const std::vector<milvus_storage::api::ColumnGroupFile>& b,
           bool vortex) -> bool {
        if (a.size() != b.size()) {
            return false;
        }
        for (size_t j = 0; j < a.size(); j++) {
            if (a[j].path != b[j].path ||
                a[j].start_index != b[j].start_index ||
                a[j].end_index != b[j].end_index) {
                return false;
            }
            if (vortex) {
                // Zero is an absent size hint, not a change to the backing.
                const auto size = b[j].Get<uint64_t>(
                    milvus_storage::api::kPropertyFileSize, 0);
                if (size != 0 &&
                    size != a[j].Get<uint64_t>(
                                milvus_storage::api::kPropertyFileSize, 0)) {
                    return false;
                }
            }
        }
        return true;
    };

    // Find column groups to load/replace on the new side
    const bool different_groups = cur_column_group != new_column_group;
    const bool index_coverage_changed =
        !prefer_field_data &&
        field_index_has_raw_data_ != new_info.field_index_has_raw_data_;
    // The same layout can be loaded with a different field selection.
    const bool only_check_eagerness = index_coverage_changed &&
                                      old_fields == fields &&
                                      field_ids_ == new_info.field_ids_;
    const bool compare_formats = !cur_field_to_group.empty() &&
                                 (old_fields != fields || different_groups);
    const bool check_policy = compare_formats || (!cur_field_to_group.empty() &&
                                                  index_coverage_changed);
    const auto old_formats =
        compare_formats
            ? ResolveVortexColumnGroupLocalFormats(cur_column_group, old_fields)
            : std::vector<VortexColumnGroupLocalFormat>{};
    auto formats = check_policy ? ResolveVortexColumnGroupLocalFormats(
                                      new_column_group, fields)
                                : std::vector<VortexColumnGroupLocalFormat>{};
    std::set<int64_t> new_seen_field_ids;
    // Each old group may split; compare its files once per new group.
    std::vector<std::pair<int, bool>> file_comparisons(
        different_groups ? cur_column_group->size() : 0, {-1, false});
    for (int i = 0; i < new_column_group->size(); i++) {
        const auto& cg = new_column_group->at(i);
        if (!cg) {
            continue;
        }
        std::vector<FieldId> fields_to_load;
        std::vector<FieldId> replace_fields;
        std::vector<FieldId> lazy_fields;
        std::vector<FieldId> lazy_replace_fields;
        // A retained Vortex field shares its backing with the whole projection.
        // A shrinking scope or a policy-only change need not change any files.
        const bool vortex =
            check_policy && formats[i] == VortexColumnGroupLocalFormat::Vortex;
        bool compare_membership = vortex && different_groups;
        bool reproject = false;
        if (vortex && (old_fields != fields || index_coverage_changed)) {
            // Warmup is disabled only when the last eager member goes cold.
            bool was_eager = false, now_eager = false;
            for (const auto& name : cg->columns) {
                const FieldId id(std::stoll(name));
                if (!HasFieldInSchema(id)) {
                    continue;
                }
                if (!new_info.HasFieldInSchema(id) ||
                    (old_fields != fields &&
                     !old_fields->SameVortexLoadPolicy(id, *fields))) {
                    reproject = true;
                    break;
                }
                was_eager = was_eager || ShouldEagerLoadManifestField(
                                             id, old_fields, prefer_field_data);
                now_eager = now_eager || new_info.ShouldEagerLoadManifestField(
                                             id, fields, prefer_field_data);
                if (only_check_eagerness && was_eager && now_eager) {
                    break;
                }
            }
            reproject |= was_eager != now_eager;
        }
        for (const auto& column : cg->columns) {
            auto field_id = std::stoll(column);
            auto fid = FieldId(field_id);
            if (!new_info.HasFieldInSchema(fid)) {
                continue;
            }
            new_seen_field_ids.emplace(field_id);

            const auto cur_iter = cur_field_to_group.find(field_id);
            const bool retained = cur_iter != cur_field_to_group.end();
            if (compare_membership && retained) {
                // One retained member identifies the old projection. A split
                // can drop the only mmap field without changing this file.
                const auto& previous =
                    cur_column_group->at(cur_iter->second)->columns;
                reproject |= previous.size() != cg->columns.size();
                if (!reproject && previous != cg->columns) {
                    // Column order is immaterial; file/slice order is not.
                    std::unordered_set<std::string_view> members(
                        previous.begin(), previous.end());
                    reproject = std::any_of(
                        cg->columns.begin(),
                        cg->columns.end(),
                        [&](const auto& name) { return !members.erase(name); });
                }
                compare_membership = false;
            }
            const bool backend_changed =
                compare_formats && retained &&
                (old_formats[cur_iter->second] ==
                 VortexColumnGroupLocalFormat::Vortex) != vortex;
            const bool was_default_filled =
                fields_filled_with_default_.count(fid) > 0;
            const bool had_resident_column =
                !retained &&
                (was_default_filled || existing.stored_fields.contains(fid) ||
                 existing.raw_ready_fields.contains(fid));
            const bool restore_raw =
                !prefer_field_data && IndexSkipsRawFieldData(fid, old_fields) &&
                !new_info.IndexSkipsRawFieldData(fid, fields);
            const bool is_new_field =
                !retained && !had_resident_column && !restore_raw;
            bool files_changed = false;
            if (retained && different_groups) {
                const auto previous = cur_iter->second;
                auto& [compared_with, changed] = file_comparisons[previous];
                if (compared_with != i) {
                    changed = !same_files(cur_column_group->at(previous)->files,
                                          cg->files,
                                          vortex);
                    compared_with = i;
                }
                files_changed = changed;
            }
            const bool is_replace_field =
                had_resident_column || files_changed || restore_raw;
            bool is_vector_field =
                IsVectorDataType(fields->operator[](fid).get_data_type());
            // Indexed BM25 outputs and vectors retrievable from the index
            // can omit the raw column. Scalar consumers still use the column.
            if (field_id >= START_USER_FIELDID && is_vector_field &&
                !prefer_field_data &&
                new_info.IndexSkipsRawFieldData(fid, fields)) {
                // Drop the old raw column when the new index makes it redundant.
                if ((retained && !IndexSkipsRawFieldData(fid, old_fields)) ||
                    had_resident_column) {
                    diff.field_data_to_drop.emplace(field_id);
                }
                continue;
            }
            if (!is_new_field && !is_replace_field && !backend_changed &&
                !reproject) {
                continue;
            }
            // A backend or projection change alone can reuse a compatible group.
            auto& eager = is_replace_field ? replace_fields : fields_to_load;
            auto& lazy = is_replace_field ? lazy_replace_fields : lazy_fields;
            auto& target = new_info.ShouldEagerLoadManifestField(
                               fid, fields, prefer_field_data)
                               ? eager
                               : lazy;
            target.emplace_back(field_id);
        }
        if (!fields_to_load.empty()) {
            diff.column_groups_to_load.emplace_back(i,
                                                    std::move(fields_to_load));
        }
        if (!replace_fields.empty()) {
            diff.column_groups_to_replace.emplace_back(
                i, std::move(replace_fields));
        }
        // Lazy entries are emitted one-per-field on purpose: each entry maps
        // to a separate single-column projected ChunkReader in
        // LoadColumnGroup, so touching one lazy field never co-loads chunks
        // for sibling lazy fields in the same column group. Reader-sharing
        // policy is therefore encoded in the diff entry shape itself rather
        // than re-derived inside the loader.
        for (const auto& fid : lazy_fields) {
            diff.column_groups_to_lazyload.emplace_back(
                i, std::vector<FieldId>{fid});
        }
        for (const auto& fid : lazy_replace_fields) {
            diff.column_groups_to_lazyreplace.emplace_back(
                i, std::vector<FieldId>{fid});
        }
    }

    if (diff.HasColumnGroupActions()) {
        diff.column_group_formats = std::move(formats);
    }

    // Find field data to drop: fields in current but not in new
    for (const auto& [field_id, _] : cur_field_to_group) {
        auto fid = FieldId(field_id);
        if (!new_info.HasFieldInSchema(fid)) {
            diff.field_data_to_drop.emplace(field_id);
            continue;
        }
        if (new_seen_field_ids.find(field_id) == new_seen_field_ids.end()) {
            if (prefer_field_data &&
                new_info.IndexSkipsRawFieldData(fid, fields)) {
                continue;
            }
            diff.field_data_to_drop.emplace(field_id);
        }
    }
}

void
SegmentLoadInfo::ResolveLegacyBinlogChildFields(
    const SealedFieldLayoutPtr& fields, const SegmentLoadInfo* known) {
    if (GetStorageVersion() != STORAGE_V2 || HasManifestPath()) {
        return;
    }
    auto same_files = [](const proto::segcore::FieldBinlog& a,
                         const proto::segcore::FieldBinlog& b) {
        if (a.binlogs_size() != b.binlogs_size()) {
            return false;
        }
        for (int j = 0; j < a.binlogs_size(); j++) {
            if (a.binlogs(j).log_path() != b.binlogs(j).log_path()) {
                return false;
            }
        }
        return true;
    };
    milvus_storage::ArrowFileSystemPtr fs;
    std::shared_ptr<arrow::Schema> arrow_schema;
    bool changed = false;
    for (int i = 0; i < info_.binlog_paths_size(); i++) {
        auto* binlog = info_.mutable_binlog_paths(i);
        // A group id at or above START_USER_FIELDID is the id of its only
        // field, as the loader assumes.
        if (binlog->child_fields_size() > 0 ||
            binlog->fieldid() >= START_USER_FIELDID ||
            binlog->binlogs_size() == 0) {
            continue;
        }
        const auto* resolved =
            known != nullptr ? known->GetFieldBinlog(FieldId(binlog->fieldid()))
                             : nullptr;
        if (resolved != nullptr && resolved->child_fields_size() > 0 &&
            same_files(*resolved, *binlog)) {
            *binlog->mutable_child_fields() = resolved->child_fields();
            changed = true;
            continue;
        }
        if (fs == nullptr) {
            fs = milvus::segcore::GetDefaultArrowFileSystem();
            arrow_schema = fields->ConvertToArrowSchema();
        }
        // The loader reads the group's field ids from its first file.
        std::vector<std::string> files;
        for (const auto& log : binlog->binlogs()) {
            files.push_back(log.log_path());
        }
        storage::SortByPath(files);
        auto field_ids = storage::GetFieldIDList(
            FieldId(binlog->fieldid()), files[0], arrow_schema, fs);
        for (size_t k = 0; k < field_ids.size(); k++) {
            binlog->add_child_fields(field_ids.Get(k));
        }
        changed = true;
    }
    if (changed) {
        BuildFieldBinlogCache();
    }
}

std::set<FieldId>
SegmentLoadInfo::CollectDataFields() const {
    auto fields = CollectRowColumnFields();
    for (const auto& field_id : field_index_has_raw_data_) {
        fields.insert(field_id);
    }
    return fields;
}

std::set<FieldId>
SegmentLoadInfo::CollectRowColumnFields() const {
    std::set<FieldId> fields;

    for (int i = 0; i < GetBinlogPathCount(); i++) {
        auto& binlog = GetBinlogPath(i);
        std::vector<int64_t> child_fields(binlog.child_fields().begin(),
                                          binlog.child_fields().end());
        if (child_fields.empty()) {
            child_fields.emplace_back(binlog.fieldid());
        }
        for (auto child_id : child_fields) {
            fields.emplace(child_id);
        }
    }

    if (HasManifestPath()) {
        auto column_groups = LoadPlanningMetadata();
        if (column_groups) {
            for (size_t i = 0; i < column_groups->size(); i++) {
                auto cg = column_groups->at(i);
                for (const auto& column : cg->columns) {
                    fields.emplace(std::stoll(column));
                }
            }
        }
    }
    return fields;
}

std::set<FieldId>
SegmentLoadInfo::GetDefaultFilledFieldsForNewInfo(
    const SegmentLoadInfo& new_info) const {
    if (external_ || new_info.external_) {
        return {};
    }

    // On reopen, carry a default-filled column's marker only while that
    // column stays in runtime->fields. A raw scalar index leaves it resident.
    // Clear the marker when a binlog or manifest group replaces it or lets
    // a vector index drop it, or when the field leaves the schema.
    auto new_info_fields = new_info.CollectRowColumnFields();
    std::set<FieldId> fields;
    for (const auto& field_id : fields_filled_with_default_) {
        if (!new_info.HasFieldInSchema(field_id)) {
            continue;
        }
        if (new_info_fields.count(field_id) > 0) {
            continue;
        }
        fields.insert(field_id);
    }
    return fields;
}

void
SegmentLoadInfo::ComputeDiffDefaultFields(LoadDiff& diff,
                                          SegmentLoadInfo& new_info,
                                          const SealedFieldLayoutPtr& fields,
                                          const LoadDiffInputState& existing) {
    std::set<FieldId> new_info_fields = new_info.CollectDataFields();
    // Only fields with materialized row/column storage (or previously default-filled)
    // already own a column in runtime->fields. Fields that previously relied solely on
    // a raw-data-carrying index (e.g. STL_SORT) have no column in runtime->fields and
    // must be default-filled if that index coverage disappears on reopen.
    std::set<FieldId> current_fields = CollectRowColumnFields();

    // Build "current handled" set:
    // - Fields with data source in current
    // - Fields already filled with default values
    std::set<FieldId> current_handled = current_fields;
    current_handled.insert(fields_filled_with_default_.begin(),
                           fields_filled_with_default_.end());

    // Compute: new schema fields - new_info_fields - current_handled
    for (const auto field_id : fields->get_field_ids()) {
        if (field_id.get() < START_USER_FIELDID ||
            !new_info.HasFieldInSchema(field_id)) {
            continue;
        }

        if (new_info_fields.count(field_id)) {
            continue;
        }

        if (current_handled.count(field_id) ||
            existing.raw_ready_fields.contains(field_id)) {
            continue;
        }

        if (fields->is_function_output(field_id)) {
            continue;
        }

        diff.fields_to_fill_default.push_back(field_id);
    }
}

namespace {

int64_t
CurrentJsonStatsDataFormatVersion() {
    return std::stoll(JSON_STATS_DATA_FORMAT_VERSION);
}

bool
JsonStatsFilesEqual(const proto::segcore::JsonKeyStats& lhs,
                    const proto::segcore::JsonKeyStats& rhs) {
    if (lhs.files_size() != rhs.files_size()) {
        return false;
    }
    for (int i = 0; i < lhs.files_size(); ++i) {
        if (lhs.files(i) != rhs.files(i)) {
            return false;
        }
    }
    return true;
}

bool
TextStatsLoadIdentityEqual(const proto::segcore::TextIndexStats& lhs,
                           const proto::segcore::TextIndexStats& rhs) {
    return lhs.buildid() == rhs.buildid() && lhs.version() == rhs.version() &&
           lhs.base_path() == rhs.base_path() &&
           lhs.memory_size() == rhs.memory_size() &&
           lhs.current_scalar_index_version() ==
               rhs.current_scalar_index_version() &&
           std::equal(lhs.files().begin(),
                      lhs.files().end(),
                      rhs.files().begin(),
                      rhs.files().end());
}

bool
JsonStatsLoadIdentityEqual(const proto::segcore::JsonKeyStats& lhs,
                           const proto::segcore::JsonKeyStats& rhs) {
    return lhs.version() == rhs.version() && lhs.buildid() == rhs.buildid() &&
           lhs.json_key_stats_data_format() ==
               rhs.json_key_stats_data_format() &&
           lhs.base_path() == rhs.base_path() &&
           lhs.log_size() == rhs.log_size() &&
           lhs.memory_size() == rhs.memory_size() &&
           JsonStatsFilesEqual(lhs, rhs);
}

}  // namespace

TextIndexBuildInfo
TextIndexBuildInfo::Prepare(const SealedFieldLayout& fields, FieldId field_id) {
    auto& config = storage::MmapManager::GetInstance().GetMmapConfig();
    const auto [has_setting, enabled] = fields.MmapEnabled(field_id);
    const bool use_mmap =
        has_setting ? enabled : config.GetScalarIndexEnableMmap();
    return {use_mmap, use_mmap ? config.GetMmapPath() : std::string{}};
}

PreparedTextIndexLoad
PreparedTextIndexLoad::Prepare(
    std::shared_ptr<proto::indexcgo::LoadTextIndexInfo> info) {
    const auto warmup =
        getCacheWarmupPolicy(info->warmup_policy(), false, true);
    info->set_warmup_policy(WarmupPolicyToString(warmup));
    return {std::move(info),
            SegcoreConfig::default_config().get_lazy_index_slot_enabled() &&
                warmup == CacheWarmupPolicy::CacheWarmupPolicy_Disable};
}

void
SegmentLoadInfo::ComputeDiffTextIndexes(LoadDiff& diff,
                                        SegmentLoadInfo& new_info,
                                        const SealedFieldLayoutPtr& fields) {
    for (const auto& [field_id, stats] : new_info.GetTextStatsLogs()) {
        const auto fid = FieldId(field_id);
        if (!new_info.HasFieldInSchema(fid)) {
            continue;
        }
        const auto& field_meta = (*fields)[fid];
        if (field_meta.is_array_text_field() && !field_meta.enable_match()) {
            continue;
        }
        const auto* current =
            HasFieldInSchema(fid) ? GetTextStatsLog(field_id) : nullptr;
        if (current == nullptr || HasTextIndexCreated(fid) ||
            !TextStatsLoadIdentityEqual(*current, stats)) {
            diff.text_indexes_to_load[fid] = PreparedTextIndexLoad::Prepare(
                new_info.ConvertTextIndexStatsToLoadTextIndexInfo(
                    stats, fid, fields));
        }
    }

    // Find text indexes to create: enable_match fields without pre-built index
    for (const auto field_id : fields->get_field_ids()) {
        const auto& field_meta = (*fields)[field_id];
        if (!field_meta.enable_match() ||
            !new_info.HasFieldInSchema(field_id)) {
            continue;
        }
        // Skip if has pre-built index in new_info
        if (new_info.HasTextStatsLog(field_id.get())) {
            continue;
        }
        // Local postings belong to the same source as the staged row reader.
        if (HasTextIndexCreated(field_id) &&
            !(external_ && diff.manifest_updated)) {
            continue;
        }
        // A pending build reads the column eagerly. Only a successful build
        // can restore the marker used by lazy field admission.
        new_info.ClearTextIndexCreated(field_id);
        diff.text_indexes_to_create.emplace(
            field_id, TextIndexBuildInfo::Prepare(*fields, field_id));
    }
}

void
SegmentLoadInfo::ComputeDiffJsonKeyStats(LoadDiff& diff,
                                         SegmentLoadInfo& new_info,
                                         const SealedFieldLayoutPtr& fields) {
    if (!JSON_KEY_STATS_ENABLED.load()) {
        auto stats_count = GetJsonKeyStatsLogs().size() +
                           new_info.GetJsonKeyStatsLogs().size();
        if (stats_count > 0) {
            LOG_WARN(
                "skip json key stats diff because json key stats is disabled, "
                "segment:{}, json_stats_count:{}",
                new_info.GetSegmentID(),
                stats_count);
        }
        return;
    }

    const auto expected_format = CurrentJsonStatsDataFormatVersion();
    std::set<FieldId> current_fields;
    for (const auto& [field_id, stats] : GetJsonKeyStatsLogs()) {
        if (HasFieldInSchema(FieldId(field_id))) {
            current_fields.insert(FieldId(field_id));
        }
    }

    std::set<FieldId> new_fields;
    for (const auto& [field_id, stats] : new_info.GetJsonKeyStatsLogs()) {
        auto fid = FieldId(field_id);
        if (!new_info.HasFieldInSchema(fid)) {
            continue;
        }
        new_fields.insert(fid);
        auto current_stats =
            HasFieldInSchema(fid) ? GetJsonKeyStatsLog(field_id) : nullptr;
        if (stats.json_key_stats_data_format() != expected_format) {
            LOG_WARN(
                "skip json key stats diff because data format is invalid, "
                "segment:{}, field:{}, build:{}, version:{}, format:{}, "
                "expected_format:{}, file_count:{}",
                new_info.GetSegmentID(),
                field_id,
                stats.buildid(),
                stats.version(),
                stats.json_key_stats_data_format(),
                expected_format,
                stats.files_size());
            if (current_stats != nullptr) {
                diff.json_stats_to_drop.insert(fid);
                LOG_INFO(
                    "json key stats diff drop invalid format, segment:{}, "
                    "field:{}",
                    new_info.GetSegmentID(),
                    field_id);
            }
            continue;
        }

        if (current_stats == nullptr) {
            diff.json_stats_to_load[fid] =
                new_info.ConvertJsonKeyStatsToLoadJsonKeyIndexInfo(
                    stats, fid, fields);
            LOG_INFO(
                "json key stats diff load, segment:{}, field:{}, build:{}, "
                "version:{}",
                new_info.GetSegmentID(),
                field_id,
                stats.buildid(),
                stats.version());
            continue;
        }

        if (!JsonStatsLoadIdentityEqual(*current_stats, stats)) {
            diff.json_stats_to_replace[fid] =
                new_info.ConvertJsonKeyStatsToLoadJsonKeyIndexInfo(
                    stats, fid, fields);
            LOG_INFO(
                "json key stats diff replace, segment:{}, field:{}, build:{}, "
                "version:{}",
                new_info.GetSegmentID(),
                field_id,
                stats.buildid(),
                stats.version());
        }
    }

    for (const auto& field_id : current_fields) {
        if (new_fields.find(field_id) == new_fields.end()) {
            diff.json_stats_to_drop.insert(field_id);
            LOG_INFO("json key stats diff drop, segment:{}, field:{}",
                     new_info.GetSegmentID(),
                     field_id.get());
        }
    }
}

// Preserve logical replacement scope even when execution expands a Vortex group.
void
SegmentLoadInfo::ComputeRetirements(LoadDiff& diff,
                                    const LoadDiffInputState& existing) const {
    auto retire = [&](const auto& ids) {
        for (const auto field : ids) {
            if (existing.interim_index_fields.contains(field)) {
                diff.interim_indexes_to_retire.insert(field);
            }
        }
    };
    for (const auto& [ids, binlog] : diff.binlogs_to_replace) {
        retire(ids);
    }
    for (const auto* groups :
         {&diff.column_groups_to_replace, &diff.column_groups_to_lazyreplace}) {
        for (const auto& action : *groups) {
            retire(action.field_ids);
        }
    }
    if (diff.load_external_manifest && diff.manifest_updated) {
        retire(existing.interim_index_fields);
    }
    for (const auto field : existing.stored_fields) {
        if (!HasFieldInSchema(field) &&
            !diff.field_data_to_drop.contains(field)) {
            diff.schema_fields_to_drop.push_back(field);
        }
    }
    // Normalizing the target clears readiness bits for excluded fields.
    // Retire their interim bindings from the captured inventory instead.
    retire(diff.field_data_to_drop);
    retire(diff.schema_fields_to_drop);
    for (const auto& key : existing.text_indexes) {
        if (!HasFieldInSchema(key.field_id)) {
            diff.schema_text_indexes_to_drop.push_back(key);
        }
    }
}

// Select from the target state, never from the progress of in-flight index loads.
bool
SegmentLoadInfo::IsInterimIndexCandidate(FieldId field_id,
                                         const SealedFieldLayoutPtr& fields,
                                         const LoadDiff& diff) const {
    if (!HasFieldInSchema(field_id) || !fields->has_field(field_id) ||
        HasPersistedIndex(field_id) ||
        diff.field_data_to_drop.contains(field_id)) {
        return false;
    }
    const auto& index_meta = fields->index_meta();
    return index_meta && index_meta->HasField(field_id) &&
           VecIndexConfig::SupportsInterimIndex(
               (*fields)[field_id].get_data_type(),
               index_meta->GetFieldIndexMeta(field_id));
}

void
SegmentLoadInfo::ComputeInterimIndexes(
    LoadDiff& diff,
    const SealedFieldLayoutPtr& fields,
    const LoadDiffInputState& existing) const {
    auto eligible = [&](FieldId field_id, bool column_replaced) {
        // A retained interim index binds the column it was built from. A
        // replaced column invalidates that binding, so the build must be
        // re-planned instead of skipped; the rebuild retires the stale
        // registration.
        if (!column_replaced &&
            existing.interim_index_fields.contains(field_id)) {
            return false;
        }
        return IsInterimIndexCandidate(field_id, fields, diff);
    };
    std::unordered_set<FieldId> planned_fields;
    auto add_group = [&](const std::vector<FieldId>& field_ids,
                         bool column_replaced) {
        std::vector<FieldId> group;
        group.reserve(field_ids.size());
        for (const auto field_id : field_ids) {
            if (eligible(field_id, column_replaced) &&
                planned_fields.insert(field_id).second) {
                group.push_back(field_id);
            }
        }
        if (!group.empty()) {
            diff.interim_indexes_to_build.push_back(std::move(group));
        }
    };
    for (const auto* groups :
         {&diff.column_groups_to_load, &diff.column_groups_to_lazyload}) {
        for (const auto& action : *groups) {
            add_group(action.field_ids, false);
        }
    }
    for (const auto* groups :
         {&diff.column_groups_to_replace, &diff.column_groups_to_lazyreplace}) {
        for (const auto& action : *groups) {
            add_group(action.field_ids, true);
        }
    }
    for (const auto& [field_ids, binlog] : diff.binlogs_to_load) {
        add_group(field_ids, false);
    }
    for (const auto& [field_ids, binlog] : diff.binlogs_to_replace) {
        add_group(field_ids, true);
    }
    if (diff.load_external_manifest) {
        std::unordered_map<std::string, std::vector<FieldId>> candidates;
        for (const auto field_id : fields->get_field_ids()) {
            if (eligible(field_id, diff.manifest_updated) &&
                (diff.manifest_updated ||
                 !existing.raw_ready_fields.contains(field_id))) {
                candidates[fields->get_storage_column_name(field_id)].push_back(
                    field_id);
            }
        }
        if (candidates.empty()) {
            return;
        }
        // Candidates have no usable index, so external raw columns follow
        // vector-index warmup, just like LoadColumnGroups.
        const auto [has_warmup, warmup] =
            fields->CollectionWarmupPolicy(/*vector=*/true, /*index=*/true);
        const bool preload =
            getCacheWarmupPolicy(has_warmup ? warmup : "", true, true, true) !=
            CacheWarmupPolicy::CacheWarmupPolicy_Disable;
        const auto groups = LoadPlanningMetadata();
        if (!groups) {
            return;
        }
        for (const auto& cg : *groups) {
            if (!cg) {
                continue;
            }
            std::vector<FieldId> eager;
            eager.reserve(cg->columns.size());
            for (const auto& column : cg->columns) {
                const auto it = candidates.find(column);
                if (it == candidates.end()) {
                    continue;
                }
                for (const auto field_id : it->second) {
                    if (preload && fields->ShouldPreload(field_id)) {
                        eager.push_back(field_id);
                    } else {
                        add_group({field_id}, diff.manifest_updated);
                    }
                }
            }
            add_group(eager, diff.manifest_updated);
        }
    }
}

LoadDiff
SegmentLoadInfo::ComputeDiff(
    SegmentLoadInfo& new_info,
    const SealedFieldLayoutPtr& fields,
    const std::shared_ptr<const PublishedSegmentState>& existing_snapshot) {
    return ComputeDiffFromState(
        new_info, fields, LoadDiffInputState::Capture(existing_snapshot.get()));
}

LoadDiff
SegmentLoadInfo::ComputeDiffFromState(SegmentLoadInfo& new_info,
                                      const SealedFieldLayoutPtr& fields,
                                      const LoadDiffInputState& existing) {
    const auto& old_fields = existing.fields ? existing.fields : fields;
    LoadDiff diff;

    // Handle index changes
    ComputeDiffIndexes(diff, new_info);

    // Compute JSON key stats changes
    ComputeDiffJsonKeyStats(diff, new_info, fields);

    // Handle field data changes
    // Note: Updates can only happen within the same category:
    // - binlog -> binlog
    // - manifest -> manifest
    // Cross-category changes are not supported.
    if (HasManifestPath()) {
        AssertInfo(new_info.HasManifestPath(),
                   "manifest could only be updated with other manifest");
        // Compare revisions, not text: another spelling of the same manifest
        // revision must not reload anything.
        // Both Raw and Vortex readers bind the external filesystem at open.
        if (!::IsSameLoonManifestPath(GetManifestPath(),
                                      new_info.GetManifestPath()) ||
            (external_ && (old_fields->get_external_source() !=
                               fields->get_external_source() ||
                           old_fields->get_external_spec() !=
                               fields->get_external_spec()))) {
            diff.manifest_updated = true;
            diff.new_manifest_path = new_info.GetManifestPath();
        }
        if (external_) {
            diff.load_external_manifest = diff.manifest_updated;
            std::unordered_set<std::string> changed;
            if (!diff.load_external_manifest) {
                for (const auto field_id : fields->get_field_ids()) {
                    if (new_info.HasFieldInSchema(field_id) &&
                        (!HasFieldInSchema(field_id) ||
                         (IndexSkipsRawFieldData(field_id, old_fields) &&
                          !new_info.IndexSkipsRawFieldData(field_id,
                                                           fields)))) {
                        diff.load_external_manifest = true;
                        break;
                    }
                    // A Raw vector switches between index and field warmup even
                    // when adding the index does not change the schema or files.
                    if ((*fields)[field_id].is_vector() &&
                        fields->ShouldPreload(field_id) &&
                        fields->IsExternalManifestStoredField(field_id) &&
                        HasPersistedIndex(field_id) !=
                            new_info.HasPersistedIndex(field_id)) {
                        changed.insert(
                            fields->get_storage_column_name(field_id));
                    }
                }
            }
            // Removing an alias or changing a preload hint can affect the
            // group without adding a field or changing the manifest.
            if (!diff.load_external_manifest &&
                (old_fields != fields || !changed.empty())) {
                const auto groups = new_info.LoadPlanningMetadata();
                const auto before =
                    ResolveVortexColumnGroupLocalFormats(groups, old_fields);
                auto after =
                    ResolveVortexColumnGroupLocalFormats(groups, fields);
                for (const auto id : old_fields->get_field_ids()) {
                    if (old_fields->IsExternalManifestStoredField(id) &&
                        (!new_info.HasFieldInSchema(id) ||
                         !old_fields->SameVortexLoadPolicy(id, *fields))) {
                        changed.insert(old_fields->get_storage_column_name(id));
                    }
                }
                if (!changed.empty() || before != after) {
                    std::optional<std::unordered_set<std::string_view>>
                        selected;
                    for (size_t i = 0; i < groups->size(); ++i) {
                        const auto& group = *groups->at(i);
                        const auto& columns = group.columns;
                        const auto intersects = [&](const auto& names) {
                            return std::any_of(columns.begin(),
                                               columns.end(),
                                               [&](const auto& name) {
                                                   return names.contains(name);
                                               });
                        };
                        if (before[i] == after[i] &&
                            (changed.empty() ||
                             group.format != LOON_FORMAT_VORTEX ||
                             !intersects(changed))) {
                            continue;
                        }
                        // The changed and retained names can be different siblings.
                        if (!selected) {
                            const auto names = fields->GetExternalColumnNames();
                            selected.emplace(names->begin(), names->end());
                        }
                        if (intersects(*selected)) {
                            diff.load_external_manifest = true;
                            diff.column_group_formats = std::move(after);
                            break;
                        }
                    }
                }
            }
        } else {
            ComputeDiffColumnGroups(diff, new_info, fields, existing);
        }
    } else {
        AssertInfo(
            !new_info.HasManifestPath(),
            "field binlogs could only be updated with non-manfest load info");
        ComputeDiffBinlogs(diff, new_info, old_fields, fields, existing);
    }

    // Compute fields that need default value filling (schema evolution)
    if (!external_) {
        ComputeDiffDefaultFields(diff, new_info, fields, existing);
    }

    for (auto field_id : fields_filled_with_default_) {
        if (!new_info.HasFieldInSchema(field_id)) {
            diff.field_data_to_drop.insert(field_id);
        }
    }

    ComputeDiffTextIndexes(diff, new_info, fields);
    new_info.ComputeInterimIndexes(diff, fields, existing);
    new_info.ComputeRetirements(diff, existing);
    return diff;
}

LoadDiff
SegmentLoadInfo::GetLoadDiff(
    const SealedFieldLayoutPtr& fields,
    const std::shared_ptr<const PublishedSegmentState>& existing_snapshot) {
    return GetLoadDiffFromState(
        fields, LoadDiffInputState::Capture(existing_snapshot.get()));
}

LoadDiff
SegmentLoadInfo::GetLoadDiffFromState(const SealedFieldLayoutPtr& fields,
                                      const LoadDiffInputState& existing) {
    // GetLoadDiff requires non-empty load info (must have data sources)
    AssertInfo(GetBinlogPathCount() > 0 || GetIndexInfoCount() > 0 ||
                   HasManifestPath(),
               "GetLoadDiff called on empty SegmentLoadInfo");

    LoadDiff diff;

    milvus::proto::segcore::SegmentLoadInfo empty_load_info;

    SegmentLoadInfo empty_info(empty_load_info, fields);

    // Handle index changes
    empty_info.ComputeDiffIndexes(diff, *this);

    // Handle JSON key stats changes
    empty_info.ComputeDiffJsonKeyStats(diff, *this, fields);

    // Handle field data changes
    // Note: Updates can only happen within the same category:
    // - binlog -> binlog
    // - manifest -> manifest
    // Cross-category changes are not supported.
    if (HasManifestPath()) {
        if (external_) {
            // External collections use parquet field names (e.g., "id",
            // "value") as column group column names, not numeric field IDs.
            // ComputeDiffColumnGroups calls std::stoll which would crash.
            // Flag for direct manifest loading in ApplyLoadDiff.
            diff.load_external_manifest = true;
        } else {
            empty_info.ComputeDiffColumnGroups(diff, *this, fields, existing);
        }
    } else {
        empty_info.ComputeDiffBinlogs(diff, *this, fields, fields, existing);
    }

    // Compute fields that need default value filling (schema evolution)
    // Skip for external collections: collect_data_fields() calls std::stoll
    // on column group names, and external collections don't need default fills
    // (all fields are either external or virtual PK).
    if (!external_) {
        empty_info.ComputeDiffDefaultFields(diff, *this, fields, existing);
    }

    empty_info.ComputeDiffTextIndexes(diff, *this, fields);
    ComputeInterimIndexes(diff, fields, existing);
    ComputeRetirements(diff, existing);
    return diff;
}

}  // namespace milvus::segcore
