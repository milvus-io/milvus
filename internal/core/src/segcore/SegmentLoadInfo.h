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

#pragma once

#include <stddef.h>
#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <sstream>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "NamedType/underlying_functionalities.hpp"
#include "common/Schema.h"
#include "common/LoadInfo.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "index/LoadResource.h"
#include "index/Meta.h"
#include "milvus-storage/column_groups.h"
#include "pb/common.pb.h"
#include "pb/index_cgo_msg.pb.h"
#include "pb/segcore.pb.h"
#include "segcore/Types.h"
#include "segcore/indexing/FieldIndexCapability.h"

#include "segcore/SealedFieldLayout.h"

namespace milvus::segcore {

struct PublishedSegmentState;

enum class VortexColumnGroupLocalFormat {
    Vortex,
    Default,
    Raw,
};

// Only metadata survives preparation. The first field seen in a group
// identifies its shared physical files within this snapshot.
struct RetainedVortexSource {
    FieldId group_key;
    uint64_t file_bytes;
    bool mmap;
    size_t field_count{};
    size_t file_count{};
};

struct TextIndexBuildInfo {
    bool enable_mmap{false};
    std::string mmap_dir_path;
    bool reads_scalar_index{false};
    // A retained source may use a different backing than the new index.
    std::optional<bool> retained_source_mmap{};
    std::optional<RetainedVortexSource> retained_vortex{};
    // Known struct text document count, including zero for a new struct.
    std::optional<int64_t> element_count{};

    static TextIndexBuildInfo
    Prepare(const SealedFieldLayout& fields, FieldId field_id);
};

struct PreparedTextIndexLoad {
    std::shared_ptr<const proto::indexcgo::LoadTextIndexInfo> info;
    bool lazy{false};

    static PreparedTextIndexLoad
    Prepare(std::shared_ptr<proto::indexcgo::LoadTextIndexInfo> info);
};

// Both projections come from the same immutable manifest revision. A populated
// groups pointer with null struct_bindings denotes a legacy manifest.
struct ManifestFieldMetadata {
    ManifestFieldMetadata() = default;
    ManifestFieldMetadata(
        std::shared_ptr<milvus_storage::api::ColumnGroups> groups,
        std::shared_ptr<const ExternalStructBindings> struct_bindings);

    std::shared_ptr<milvus_storage::api::ColumnGroups> groups;
    std::shared_ptr<const ExternalStructBindings> struct_bindings;
};

// Planning inputs copied from one published generation. They do not retain
// the runtime resources while a prepared plan waits for admission.
struct LoadDiffInputState {
    SealedFieldLayoutPtr fields;
    std::unordered_set<FieldId> raw_ready_fields;
    // Presence means a persisted index is ready, even without raw values.
    std::unordered_map<FieldId, bool> ready_index_raw_data;
    std::unordered_set<FieldId> interim_raw_fields;
    std::unordered_set<FieldId> interim_index_fields;
    std::unordered_set<FieldId> stored_fields;
    struct RawProjection {
        FieldId group_key;
        bool mmap;
        // Only external projections participate in whole-group matching.
        size_t field_count{};
        std::string warmup{};
    };
    std::unordered_map<FieldId, RawProjection> raw_proxies;
    std::unordered_map<FieldId, RetainedVortexSource> vortex_sources;
    struct StructCounts {
        int64_t rows;
        int64_t elements;
    };
    std::unordered_map<std::string, StructCounts> struct_element_counts;
    std::vector<IndexKey> text_indexes;

    static LoadDiffInputState
    Capture(const PublishedSegmentState* snapshot);
};

// Each parent shares one offset table across all its children.
struct StructOffsetBuild {
    std::vector<FieldId> children;
    std::optional<FieldId> source;
    // Present only for a retained proxy. Its backing predates the target layout.
    std::optional<bool> retained_source_mmap;
    std::optional<RetainedVortexSource> retained_vortex{};
};
using StructOffsetBuilds = std::unordered_map<std::string, StructOffsetBuild>;
using BinlogLoadPolicies = std::map<std::vector<FieldId>, FieldLoadPolicy>;
struct ColumnGroupLoadPolicy {
    FieldLoadPolicy fields;
    bool lazy_materialization{false};
    // Source in the generation checked by ExecuteLoadPlan, not a retained pin.
    std::optional<RetainedVortexSource> reuse_vortex{};
};
struct ColumnGroupLoadAction {
    int group_id;
    std::vector<FieldId> field_ids;
    ColumnGroupLoadPolicy policy{};
    // A lazy proxy still reads its payload when another action needs it.
    bool defer_payload{false};
};
using DefaultFieldLoadPolicies = std::unordered_map<FieldId, FieldLoadPolicy>;

std::string
ResolveIndexWarmupPolicy(const std::string& index_warmup_policy,
                         bool is_vector,
                         const SealedFieldLayout& fields,
                         FieldId field_id);
/**
 * @brief Structure representing the difference between two SegmentLoadInfos,
 *       used for reopening segments.
 *
 * Note: SegmentLoadInfo can only have updates within the same category:
 * - binlog -> binlog updates
 * - manifest -> manifest updates
 * Cross-category changes (binlog <-> manifest) are not supported.
 */
struct LoadDiff {
    // Empty unless a surviving raw projection installs a system PK slot.
    std::string pk_index_warmup;
    bool pk_index_sorted{false};

    // Indexes that need to be loaded for fields without existing index
    std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes_to_load;

    // Indexes that need to replace existing indexes (field already has an index)
    std::unordered_map<FieldId, std::vector<LoadIndexInfo>> indexes_to_replace;

    // Field binlog paths that need to be loaded (new fields)
    // Only populated when both current and new use binlog mode
    std::vector<std::pair<std::vector<FieldId>, proto::segcore::FieldBinlog>>
        binlogs_to_load;

    // Field binlog paths that need to replace existing field data
    std::vector<std::pair<std::vector<FieldId>, proto::segcore::FieldBinlog>>
        binlogs_to_replace;

    // list of column group indices and related field ids to load (new fields)
    // same index could appear multiple times if same group using different setups
    std::vector<ColumnGroupLoadAction> column_groups_to_load;

    // list of column group indices and related field ids to replace
    // (field moved between column groups or column group data changed)
    std::vector<ColumnGroupLoadAction> column_groups_to_replace;

    // list of column group indices and related field ids to lazy load (new fields)
    // used for lazy load fields or fields with index has raw data
    std::vector<ColumnGroupLoadAction> column_groups_to_lazyload;

    // list of column group indices and related field ids to lazy replace
    std::vector<ColumnGroupLoadAction> column_groups_to_lazyreplace;

    BinlogLoadPolicies binlog_policies;
    DefaultFieldLoadPolicies default_field_policies;
    // Used by the metadata estimator with the same per-field overrides.
    std::pair<bool, bool> field_mmap_defaults{};

    // Reuse the target layout resolved while comparing the two generations.
    std::vector<VortexColumnGroupLocalFormat> column_group_formats;
    std::unordered_set<FieldId> loaded_column_fields;
    StructOffsetBuilds struct_offsets_to_build;

    [[nodiscard]] bool
    HasColumnGroupActions() const {
        return !column_groups_to_load.empty() ||
               !column_groups_to_replace.empty() ||
               !column_groups_to_lazyload.empty() ||
               !column_groups_to_lazyreplace.empty();
    }

    template <typename Fn>
    void
    ForEachColumnGroup(Fn&& visit) const {
        for (const auto* actions : {&column_groups_to_load,
                                    &column_groups_to_lazyload,
                                    &column_groups_to_replace,
                                    &column_groups_to_lazyreplace}) {
            for (const auto& action : *actions) {
                visit(action);
            }
        }
    }

    // Attempt interim construction after these raw fields are prepared. Target
    // persisted indexes and interim indexes retained from the input snapshot
    // are excluded before any load task starts; data/config checks remain local.
    // A group builds serially, preserving the field loader's peak concurrency.
    std::vector<std::vector<FieldId>> interim_indexes_to_build;

    // Retirement actions captured before physical column-group expansion.
    std::unordered_set<FieldId> interim_indexes_to_retire;
    std::vector<FieldId> schema_fields_to_drop;
    std::vector<IndexKey> schema_text_indexes_to_drop;

    // Indexes that need to be dropped (field_id set)
    std::set<FieldId> indexes_to_drop;

    // JSON indexes that need to be dropped, keyed by field and nested path.
    // JSON fields may have multiple indexes, so a field-only drop loses the
    // identity needed to preserve sibling paths.
    std::unordered_map<FieldId, std::unordered_set<std::string>>
        json_indexes_to_drop;

    // Field data that need to be dropped (field_id set)
    // Only populated when both current and new use binlog mode
    std::unordered_set<FieldId> field_data_to_drop;

    // Fields that need to be filled with default values (schema evolution scenario)
    // These fields exist in schema but have no data source (binlog/index/column_group)
    std::vector<FieldId> fields_to_fill_default;
    // Preserve schema-evolution markers even when the value is already available.
    std::vector<FieldId> default_fields_to_mark_only;

    // Text indexes that need to be loaded from pre-built files
    // (field_id -> converted LoadTextIndexInfo)
    std::unordered_map<FieldId, PreparedTextIndexLoad> text_indexes_to_load;

    // JSON stats that need to be loaded from pre-built files
    std::unordered_map<FieldId,
                       std::shared_ptr<proto::indexcgo::LoadJsonKeyIndexInfo>>
        json_stats_to_load;

    // JSON stats that need to replace existing stats
    std::unordered_map<FieldId,
                       std::shared_ptr<proto::indexcgo::LoadJsonKeyIndexInfo>>
        json_stats_to_replace;

    // JSON stats that need to be dropped
    std::unordered_set<FieldId> json_stats_to_drop;

    // Text builds scheduled from raw data. Defaults for any field here (and
    // other fields) are filled before these builds run.
    std::unordered_map<FieldId, TextIndexBuildInfo> text_indexes_to_create;

    // External collections with manifest should bypass ComputeDiffColumnGroups
    // (their column names are parquet field names, not numeric field IDs)
    // and use LoadColumnGroups(manifest_path) directly in ApplyLoadDiff
    bool load_external_manifest = false;

    // Whether the manifest revision or its external storage binding changed.
    bool manifest_updated = false;

    // New manifest path (valid when manifest_updated is true)
    std::string new_manifest_path;

    [[nodiscard]] bool
    HasChanges() const {
        return !struct_offsets_to_build.empty() || !indexes_to_load.empty() ||
               !indexes_to_replace.empty() || !binlogs_to_load.empty() ||
               !binlogs_to_replace.empty() || HasColumnGroupActions() ||
               !interim_indexes_to_build.empty() ||
               !interim_indexes_to_retire.empty() ||
               !schema_fields_to_drop.empty() ||
               !schema_text_indexes_to_drop.empty() ||
               !indexes_to_drop.empty() || !json_indexes_to_drop.empty() ||
               !field_data_to_drop.empty() || !fields_to_fill_default.empty() ||
               !default_fields_to_mark_only.empty() ||
               !text_indexes_to_load.empty() || !json_stats_to_load.empty() ||
               !json_stats_to_replace.empty() || !json_stats_to_drop.empty() ||
               !text_indexes_to_create.empty() || manifest_updated ||
               load_external_manifest;
    }

    [[nodiscard]] std::string
    ToString() const {
        std::ostringstream oss;
        oss << "LoadDiff{";

        // indexes_to_load
        oss << "indexes_to_load=[";
        bool first = true;
        for (const auto& [field_id, infos] : indexes_to_load) {
            if (!first)
                oss << ", ";
            first = false;
            oss << field_id.get() << ":" << infos.size() << " indexes";
        }
        oss << "], ";

        // indexes_to_replace
        oss << "indexes_to_replace=[";
        first = true;
        for (const auto& [field_id, infos] : indexes_to_replace) {
            if (!first)
                oss << ", ";
            first = false;
            oss << field_id.get() << ":" << infos.size() << " indexes";
        }
        oss << "], ";

        // binlogs_to_load
        oss << "binlogs_to_load=[";
        first = true;
        for (const auto& [field_ids, binlog] : binlogs_to_load) {
            if (!first)
                oss << ", ";
            first = false;
            oss << "[";
            for (size_t i = 0; i < field_ids.size(); ++i) {
                if (i > 0)
                    oss << ",";
                oss << field_ids[i].get();
            }
            oss << "]";
        }
        oss << "], ";

        // binlogs_to_replace
        oss << "binlogs_to_replace=[";
        first = true;
        for (const auto& [field_ids, binlog] : binlogs_to_replace) {
            if (!first)
                oss << ", ";
            first = false;
            oss << "[";
            for (size_t i = 0; i < field_ids.size(); ++i) {
                if (i > 0)
                    oss << ",";
                oss << field_ids[i].get();
            }
            oss << "]";
        }
        oss << "], ";

        auto print_groups = [&](const char* name, const auto& actions) {
            oss << name << "=[";
            bool first_group = true;
            for (const auto& action : actions) {
                if (!first_group)
                    oss << ", ";
                first_group = false;
                oss << "group" << action.group_id << ":[";
                for (size_t i = 0; i < action.field_ids.size(); ++i) {
                    if (i > 0)
                        oss << ",";
                    oss << action.field_ids[i].get();
                }
                oss << "]";
            }
            oss << "], ";
        };
        print_groups("column_groups_to_load", column_groups_to_load);
        print_groups("column_groups_to_replace", column_groups_to_replace);
        print_groups("column_groups_to_lazyload", column_groups_to_lazyload);
        print_groups("column_groups_to_lazyreplace",
                     column_groups_to_lazyreplace);

        // indexes_to_drop
        oss << "indexes_to_drop=[";
        first = true;
        for (const auto& field_id : indexes_to_drop) {
            if (!first)
                oss << ", ";
            first = false;
            oss << field_id.get();
        }
        oss << "], ";

        // json_indexes_to_drop
        oss << "json_indexes_to_drop=[";
        first = true;
        for (const auto& [field_id, paths] : json_indexes_to_drop) {
            for (const auto& path : paths) {
                if (!first)
                    oss << ", ";
                first = false;
                oss << field_id.get() << ":" << path;
            }
        }
        oss << "], ";

        // field_data_to_drop
        oss << "field_data_to_drop=[";
        first = true;
        for (const auto& field_id : field_data_to_drop) {
            if (!first)
                oss << ", ";
            first = false;
            oss << field_id.get();
        }
        oss << "], ";

        // fields_to_fill_default
        oss << "fields_to_fill_default=[";
        first = true;
        for (const auto& field_id : fields_to_fill_default) {
            if (!first)
                oss << ", ";
            first = false;
            oss << field_id.get();
        }
        oss << "], ";

        // text_indexes_to_load
        oss << "text_indexes_to_load=[";
        first = true;
        for (const auto& [field_id, stats] : text_indexes_to_load) {
            if (!first)
                oss << ", ";
            first = false;
            oss << field_id.get();
        }
        oss << "], ";

        // json_stats_to_load
        oss << "json_stats_to_load=[";
        first = true;
        for (const auto& [field_id, stats] : json_stats_to_load) {
            if (!first)
                oss << ", ";
            first = false;
            oss << field_id.get();
        }
        oss << "], ";

        // json_stats_to_replace
        oss << "json_stats_to_replace=[";
        first = true;
        for (const auto& [field_id, stats] : json_stats_to_replace) {
            if (!first)
                oss << ", ";
            first = false;
            oss << field_id.get();
        }
        oss << "], ";

        // json_stats_to_drop
        oss << "json_stats_to_drop=[";
        first = true;
        for (const auto& field_id : json_stats_to_drop) {
            if (!first)
                oss << ", ";
            first = false;
            oss << field_id.get();
        }
        oss << "], ";

        // text_indexes_to_create
        oss << "text_indexes_to_create=[";
        first = true;
        for (const auto& [field_id, build] : text_indexes_to_create) {
            if (!first)
                oss << ", ";
            first = false;
            oss << field_id.get();
        }
        oss << "], ";

        oss << "interim_indexes_to_build=[";
        first = true;
        for (const auto& group : interim_indexes_to_build) {
            if (!first)
                oss << ", ";
            first = false;
            oss << "[";
            for (size_t i = 0; i < group.size(); ++i) {
                if (i != 0)
                    oss << ", ";
                oss << group[i].get();
            }
            oss << "]";
        }
        oss << "], ";

        // manifest_updated and new_manifest_path
        oss << "manifest_updated=" << (manifest_updated ? "true" : "false");
        if (manifest_updated) {
            oss << ", new_manifest_path=" << new_manifest_path;
        }

        // load_external_manifest
        if (load_external_manifest) {
            oss << ", load_external_manifest=true";
        }

        oss << "}";
        return oss.str();
    }
};

/**
 * @brief Utility class that wraps milvus::proto::segcore::SegmentLoadInfo
 *        and provides convenient accessor methods.
 *
 * This class simplifies access to SegmentLoadInfo fields and provides
 * utility methods for common operations like field lookups, index queries,
 * and binlog path management.
 */
class SegmentLoadInfo {
 public:
    using ProtoType = milvus::proto::segcore::SegmentLoadInfo;

    SegmentLoadInfo() = delete;

    // Full Load/Reopen have a fresh proto. Bind the layout before selecting
    // fields or converting index metadata from that proto.
    static std::pair<SegmentLoadInfo, SealedFieldLayoutPtr>
    PrepareForLoad(const ProtoType& info,
                   SealedFieldLayoutPtr fields,
                   const SegmentLoadInfo& current,
                   bool restrict_to_load_fields = false,
                   ManifestFieldMetadata metadata = {});

    explicit SegmentLoadInfo(const ProtoType& info, SchemaPtr schema)
        : SegmentLoadInfo(info,
                          std::make_shared<const SealedFieldLayout>(
                              schema, LoadScope::FromLegacySchema(*schema))) {
    }

    explicit SegmentLoadInfo(ProtoType&& info, SchemaPtr schema)
        : SegmentLoadInfo(std::move(info),
                          std::make_shared<const SealedFieldLayout>(
                              schema, LoadScope::FromLegacySchema(*schema))) {
    }

    SegmentLoadInfo(const ProtoType& info,
                    SchemaPtr schema,
                    const LoadScope& scope)
        : info_(info), restrict_load_fields_(true) {
        const auto fields =
            std::make_shared<const SealedFieldLayout>(schema, scope);
        SetFieldSelection(*fields);
        BuildCache(fields);
    }

    SegmentLoadInfo(const ProtoType& info, const SealedFieldLayoutPtr& fields)
        : info_(info) {
        restrict_load_fields_ = fields->HasExplicitLoadScope();
        SetFieldSelection(*fields);
        BuildCache(fields);
    }

    SegmentLoadInfo(ProtoType&& info, const SealedFieldLayoutPtr& fields)
        : info_(std::move(info)) {
        restrict_load_fields_ = fields->HasExplicitLoadScope();
        SetFieldSelection(*fields);
        BuildCache(fields);
    }

    /**
     * @brief Copy constructor
     * @note Reuses converted field-index cache; binlog pointers are rebuilt for
     *       this instance's protobuf storage.
     */
    SegmentLoadInfo(const SegmentLoadInfo& other)
        : info_(other.info_),
          field_ids_(other.field_ids_),
          external_(other.external_),
          restrict_load_fields_(other.restrict_load_fields_),
          converted_field_index_cache_(other.converted_field_index_cache_),
          field_index_id_cache_(other.field_index_id_cache_),
          required_ann_indexes_(other.required_ann_indexes_),
          required_ttl_indexes_(other.required_ttl_indexes_),
          json_index_path_cache_(other.json_index_path_cache_),
          field_index_has_raw_data_(other.field_index_has_raw_data_),
          fields_filled_with_default_(other.fields_filled_with_default_),
          manifest_metadata_(other.manifest_metadata_),
          created_text_indexes_(other.created_text_indexes_) {
        BuildFieldBinlogCache();
    }

    /**
     * @brief Move constructor
     */
    SegmentLoadInfo(SegmentLoadInfo&& other) noexcept
        : info_(std::move(other.info_)),
          field_ids_(std::move(other.field_ids_)),
          external_(other.external_),
          restrict_load_fields_(other.restrict_load_fields_),
          converted_field_index_cache_(
              std::move(other.converted_field_index_cache_)),
          field_index_id_cache_(std::move(other.field_index_id_cache_)),
          required_ann_indexes_(std::move(other.required_ann_indexes_)),
          required_ttl_indexes_(std::move(other.required_ttl_indexes_)),
          json_index_path_cache_(std::move(other.json_index_path_cache_)),
          field_index_has_raw_data_(std::move(other.field_index_has_raw_data_)),
          fields_filled_with_default_(
              std::move(other.fields_filled_with_default_)),
          field_binlog_cache_(std::move(other.field_binlog_cache_)),
          manifest_metadata_(std::move(other.manifest_metadata_)),
          created_text_indexes_(std::move(other.created_text_indexes_)) {
    }

    /**
     * @brief Copy assignment operator
     * @note Reuses converted field-index cache; binlog pointers are rebuilt for
     *       this instance's protobuf storage.
     */
    SegmentLoadInfo&
    operator=(const SegmentLoadInfo& other) {
        if (this != &other) {
            info_ = other.info_;
            field_ids_ = other.field_ids_;
            external_ = other.external_;
            restrict_load_fields_ = other.restrict_load_fields_;
            converted_field_index_cache_ = other.converted_field_index_cache_;
            field_index_id_cache_ = other.field_index_id_cache_;
            required_ann_indexes_ = other.required_ann_indexes_;
            required_ttl_indexes_ = other.required_ttl_indexes_;
            json_index_path_cache_ = other.json_index_path_cache_;
            field_index_has_raw_data_ = other.field_index_has_raw_data_;
            manifest_metadata_ = other.manifest_metadata_;
            fields_filled_with_default_ = other.fields_filled_with_default_;
            created_text_indexes_ = other.created_text_indexes_;
            BuildFieldBinlogCache();
        }
        return *this;
    }

    /**
     * @brief Move assignment operator
     */
    SegmentLoadInfo&
    operator=(SegmentLoadInfo&& other) noexcept {
        if (this != &other) {
            info_ = std::move(other.info_);
            field_ids_ = std::move(other.field_ids_);
            external_ = other.external_;
            restrict_load_fields_ = other.restrict_load_fields_;
            converted_field_index_cache_ =
                std::move(other.converted_field_index_cache_);
            field_index_id_cache_ = std::move(other.field_index_id_cache_);
            required_ann_indexes_ = std::move(other.required_ann_indexes_);
            required_ttl_indexes_ = std::move(other.required_ttl_indexes_);
            json_index_path_cache_ = std::move(other.json_index_path_cache_);
            field_index_has_raw_data_ =
                std::move(other.field_index_has_raw_data_);
            fields_filled_with_default_ =
                std::move(other.fields_filled_with_default_);
            field_binlog_cache_ = std::move(other.field_binlog_cache_);
            manifest_metadata_ = std::move(other.manifest_metadata_);
            created_text_indexes_ = std::move(other.created_text_indexes_);
        }
        return *this;
    }

    /**
     * @brief Set from protobuf (copy)
     */
    void
    Set(const ProtoType& info, SchemaPtr schema) {
        info_ = info;
        const auto fields = std::make_shared<const SealedFieldLayout>(
            schema, LoadScope::FromLegacySchema(*schema));
        SetFieldSelection(*fields);
        BuildCache(fields);
    }

    /**
     * @brief Set from protobuf (move)
     */
    void
    Set(ProtoType&& info, SchemaPtr schema) {
        info_ = std::move(info);
        const auto fields = std::make_shared<const SealedFieldLayout>(
            schema, LoadScope::FromLegacySchema(*schema));
        SetFieldSelection(*fields);
        BuildCache(fields);
    }

    // ==================== Basic Accessors ====================

    [[nodiscard]] int64_t
    GetSegmentID() const {
        return info_.segmentid();
    }

    [[nodiscard]] int64_t
    GetPartitionID() const {
        return info_.partitionid();
    }

    [[nodiscard]] int64_t
    GetCollectionID() const {
        return info_.collectionid();
    }

    [[nodiscard]] int64_t
    GetDbID() const {
        return info_.dbid();
    }

    [[nodiscard]] int64_t
    GetNumOfRows() const {
        return info_.num_of_rows();
    }

    [[nodiscard]] int64_t
    GetFlushTime() const {
        return info_.flush_time();
    }

    [[nodiscard]] int64_t
    GetReadableVersion() const {
        return info_.readableversion();
    }

    [[nodiscard]] int64_t
    GetStorageVersion() const {
        return info_.storageversion();
    }

    [[nodiscard]] bool
    IsSorted() const {
        return info_.is_sorted();
    }

    [[nodiscard]] const std::string&
    GetInsertChannel() const {
        return info_.insert_channel();
    }

    [[nodiscard]] const std::string&
    GetManifestPath() const {
        return info_.manifest_path();
    }

    [[nodiscard]] bool
    HasManifestPath() const {
        return !info_.manifest_path().empty();
    }

    [[nodiscard]] proto::common::LoadPriority
    GetPriority() const {
        return info_.priority();
    }

    [[nodiscard]] bool
    GetUseTakeForOutput() const {
        return info_.use_take_for_output();
    }

    // Field IDs of the segment's row columns (binlogs and column groups of
    // the manifest), including fields that are no longer in the schema.
    // Unlike CollectDataFields it leaves out fields that only an index with
    // raw data provides: such an index can be built from a field's default
    // for a segment that has no row column of it, so it does not show when
    // the segment's rows were written.
    [[nodiscard]] std::set<FieldId>
    GetRowColumnFieldIds() const {
        return CollectRowColumnFields();
    }

    // Unlike the load descriptors, index identities survive manifest compaction.
    bool
    HasPersistedIndex(FieldId field_id) const {
        return field_index_id_cache_.contains(field_id);
    }

    [[nodiscard]] bool
    IsInterimIndexCandidate(FieldId field_id,
                            const SealedFieldLayoutPtr& fields,
                            const LoadDiff& diff) const;

    // Whether an index of the field provides its raw data.
    [[nodiscard]] bool
    FieldIndexHasRawData(FieldId field_id) const {
        return field_index_has_raw_data_.count(field_id) > 0;
    }

    [[nodiscard]] bool
    ShouldEagerLoadManifestField(FieldId field_id,
                                 const SealedFieldLayoutPtr& fields,
                                 bool prefer_field_data) const {
        return field_id.get() < START_USER_FIELDID ||
               (fields->ShouldLoadField(field_id) &&
                (prefer_field_data ||
                 !IndexSkipsRawFieldData(field_id, fields)));
    }

    [[nodiscard]] bool
    HasFieldInSchema(FieldId field_id) const {
        return field_id.get() < START_USER_FIELDID ||
               std::binary_search(
                   field_ids_.begin(), field_ids_.end(), field_id);
    }

    [[nodiscard]] int64_t
    GetEstimatedBytesPerRow() const {
        return info_.estimated_bytes_per_row();
    }

    // ==================== Compaction Info ====================

    [[nodiscard]] const google::protobuf::RepeatedField<int64_t>&
    GetCompactionFrom() const {
        return info_.compactionfrom();
    }

    [[nodiscard]] bool
    IsCompacted() const {
        return info_.compactionfrom_size() > 0;
    }

    [[nodiscard]] int
    GetCompactionFromCount() const {
        return info_.compactionfrom_size();
    }

    // ==================== Index Info ====================

    [[nodiscard]] int
    GetIndexInfoCount() const {
        return info_.index_infos_size();
    }

    /**
     * @brief Check if a field has index info
     * @param field_id The field ID to check
     * @return true if the field has at least one index info
     */
    [[nodiscard]] bool
    HasIndexInfo(FieldId field_id) const {
        return converted_field_index_cache_.find(field_id) !=
               converted_field_index_cache_.end();
    }

    /**
     * @brief Get all index infos for a specific field
     * @param field_id The field ID
     * @return Vector of pointers to FieldIndexInfo, empty if field has no index
     */
    [[nodiscard]] std::vector<LoadIndexInfo>
    GetFieldIndexInfos(FieldId field_id) const {
        auto it = converted_field_index_cache_.find(field_id);
        if (it != converted_field_index_cache_.end()) {
            return it->second;
        }
        return {};
    }

    // Keep artifact identity and the per-index override across manifest compaction.
    // Each reopen resolves warmup against its target field layout.
    struct RequiredANNIndex {
        int64_t index_id;
        int64_t build_id;
        int64_t version;
        std::string type;
        std::string index_warmup_policy;

        bool
        operator==(const RequiredANNIndex& other) const {
            return index_id == other.index_id && build_id == other.build_id &&
                   version == other.version && type == other.type;
        }
    };

    const std::vector<RequiredANNIndex>&
    GetRequiredANNIndexes(FieldId field_id) const {
        static const std::vector<RequiredANNIndex> empty;
        auto found = required_ann_indexes_.find(field_id);
        return found == required_ann_indexes_.end() ? empty : found->second;
    }

    const std::vector<RequiredANNIndex>&
    GetRequiredTTLIndexes(FieldId field_id) const {
        static const std::vector<RequiredANNIndex> empty;
        auto found = required_ttl_indexes_.find(field_id);
        return found == required_ttl_indexes_.end() ? empty : found->second;
    }

    /**
     * @brief Get all field IDs that have index info
     * @return Set of field IDs with indexes
     */
    [[nodiscard]] std::set<FieldId>
    GetIndexedFieldIds() const {
        std::set<FieldId> result;
        for (const auto& pair : converted_field_index_cache_) {
            result.insert(pair.first);
        }
        return result;
    }

    // ==================== Binlog Info ====================

    [[nodiscard]] int
    GetBinlogPathCount() const {
        return info_.binlog_paths_size();
    }

    [[nodiscard]] const proto::segcore::FieldBinlog&
    GetBinlogPath(int index) const {
        return info_.binlog_paths(index);
    }

    /**
     * @brief Check if a field/group has binlog paths
     * @param field_id The field ID or group ID
     * @return true if the field has binlog paths
     */
    [[nodiscard]] bool
    HasBinlogPath(FieldId field_id) const {
        return field_binlog_cache_.find(field_id) != field_binlog_cache_.end();
    }

    /**
     * @brief Get binlog info for a specific field/group
     * @param field_id The field ID or group ID
     * @return Pointer to FieldBinlog, nullptr if not found
     */
    [[nodiscard]] const proto::segcore::FieldBinlog*
    GetFieldBinlog(FieldId field_id) const {
        auto it = field_binlog_cache_.find(field_id);
        if (it != field_binlog_cache_.end()) {
            return it->second;
        }
        return nullptr;
    }

    /**
     * @brief Get all binlog file paths for a specific field/group
     * @param field_id The field ID or group ID
     * @return Vector of binlog file paths, empty if field has no binlogs
     */
    [[nodiscard]] std::vector<std::string>
    GetFieldBinlogPaths(FieldId field_id) const {
        auto binlog = GetFieldBinlog(field_id);
        if (binlog == nullptr) {
            return {};
        }
        std::vector<std::string> paths;
        paths.reserve(binlog->binlogs_size());
        for (const auto& log : binlog->binlogs()) {
            paths.push_back(log.log_path());
        }
        return paths;
    }

    /**
     * @brief Calculate total row count from binlogs for a field
     * @param field_id The field ID or group ID
     * @return Total number of entries across all binlogs
     */
    [[nodiscard]] int64_t
    GetFieldBinlogRowCount(FieldId field_id) const {
        auto binlog = GetFieldBinlog(field_id);
        if (binlog == nullptr) {
            return 0;
        }
        int64_t total = 0;
        for (const auto& log : binlog->binlogs()) {
            total += log.entries_num();
        }
        return total;
    }

    /**
     * @brief Get child field IDs for a column group
     * @param group_id The group/field ID
     * @return Vector of child field IDs, empty if not a group or no children
     */
    [[nodiscard]] std::vector<int64_t>
    GetChildFieldIds(FieldId group_id) const {
        auto binlog = GetFieldBinlog(group_id);
        if (binlog == nullptr || binlog->child_fields_size() == 0) {
            return {};
        }
        std::vector<int64_t> result;
        result.reserve(binlog->child_fields_size());
        for (auto child_id : binlog->child_fields()) {
            result.emplace_back(child_id);
        }
        return result;
    }

    /**
     * @brief Check if a binlog entry represents a column group
     * @param field_id The field ID to check
     * @return true if this is a column group with child fields
     */
    [[nodiscard]] bool
    IsColumnGroup(FieldId field_id) const {
        auto binlog = GetFieldBinlog(field_id);
        return binlog != nullptr && binlog->child_fields_size() > 0;
    }

    // ==================== Column Groups Cache ====================

    // Read already prepared metadata; never performs I/O. A manifest-backed
    // instance must have completed LoadPlanningMetadata before this call.
    [[nodiscard]] std::shared_ptr<milvus_storage::api::ColumnGroups>
    GetColumnGroups() const;

    [[nodiscard]] std::shared_ptr<milvus_storage::api::ColumnGroups>
    GetCachedColumnGroups() const {
        return manifest_metadata_.groups;
    }

    const ManifestFieldMetadata&
    GetCachedManifestMetadata() const {
        return manifest_metadata_;
    }

    void
    SetCachedManifestMetadata(ManifestFieldMetadata metadata) {
        manifest_metadata_ = std::move(metadata);
    }

    // Resolve manifest metadata explicitly. First-time calls on the same
    // instance must be serialized; published instances are already prepared.
    std::shared_ptr<milvus_storage::api::ColumnGroups>
    LoadPlanningMetadata() const;

    // Bind the logical layout to this immutable manifest revision before diffing
    // or publishing its reader. Legacy manifests keep identity mapping.
    SealedFieldLayoutPtr
    BindManifestFields(const SealedFieldLayoutPtr& fields) const;

    // Checks the already cached manifest column groups. It intentionally does
    // not parse the manifest on demand because query paths call this method.
    [[nodiscard]] bool
    HasManifestColumn(const std::string& column_name) const;

    // Reuses manifest column groups when another load info points at the same
    // manifest revision.
    void
    InheritCachedColumnGroupsFrom(const SegmentLoadInfo& source);

    // StorageV2 binlogs written by 2.6.0/2.6.1 carry no child_fields and key a
    // multi-field column group by a group id below START_USER_FIELDID, so the
    // fields it stores are known only from its packed file footer. Every load
    // diff keys fields by child_fields, so fill them in from the footer before
    // computing one. A group whose files match one already resolved in
    // `known` reuses its child_fields instead of reading the footer again.
    void
    ResolveLegacyBinlogChildFields(const SealedFieldLayoutPtr& fields,
                                   const SegmentLoadInfo* known);

    /**
     * @brief Pre-populate the column group cache without parsing a manifest
     * @note Test-only hook: lets unit tests exercise diff logic that depends
     *       on ColumnGroup contents without constructing real manifest files.
     */
    void
    SetColumnGroupsForTesting(
        std::shared_ptr<milvus_storage::api::ColumnGroups> cg) {
        manifest_metadata_ = {std::move(cg), nullptr};
    }

    // ==================== Stats & Delta Logs ====================

    [[nodiscard]] int
    GetStatslogCount() const {
        return info_.statslogs_size();
    }

    [[nodiscard]] const proto::segcore::FieldBinlog&
    GetStatslog(int index) const {
        return info_.statslogs(index);
    }

    [[nodiscard]] int
    GetDeltalogCount() const {
        return info_.deltalogs_size();
    }

    [[nodiscard]] const proto::segcore::FieldBinlog&
    GetDeltalog(int index) const {
        return info_.deltalogs(index);
    }

    // ==================== Text Index Stats ====================

    [[nodiscard]] bool
    HasTextStatsLog(int64_t field_id) const {
        return info_.textstatslogs().find(field_id) !=
               info_.textstatslogs().end();
    }

    [[nodiscard]] const proto::segcore::TextIndexStats*
    GetTextStatsLog(int64_t field_id) const {
        auto it = info_.textstatslogs().find(field_id);
        if (it != info_.textstatslogs().end()) {
            return &it->second;
        }
        return nullptr;
    }

    [[nodiscard]] const google::protobuf::Map<int64_t,
                                              proto::segcore::TextIndexStats>&
    GetTextStatsLogs() const {
        return info_.textstatslogs();
    }

    // ==================== BM25 Logs ====================

    [[nodiscard]] int
    GetBm25logCount() const {
        return info_.bm25logs_size();
    }

    [[nodiscard]] const proto::segcore::FieldBinlog&
    GetBm25log(int index) const {
        return info_.bm25logs(index);
    }

    // ==================== JSON Key Stats ====================

    [[nodiscard]] bool
    HasJsonKeyStatsLog(int64_t field_id) const {
        return info_.jsonkeystatslogs().find(field_id) !=
               info_.jsonkeystatslogs().end();
    }

    [[nodiscard]] const proto::segcore::JsonKeyStats*
    GetJsonKeyStatsLog(int64_t field_id) const {
        auto it = info_.jsonkeystatslogs().find(field_id);
        if (it != info_.jsonkeystatslogs().end()) {
            return &it->second;
        }
        return nullptr;
    }

    [[nodiscard]] const google::protobuf::Map<int64_t,
                                              proto::segcore::JsonKeyStats>&
    GetJsonKeyStatsLogs() const {
        return info_.jsonkeystatslogs();
    }

    // ==================== Default-Filled Fields Tracking ====================

    void
    SetFieldFilledWithDefault(FieldId field_id) {
        fields_filled_with_default_.insert(field_id);
    }

    [[nodiscard]] bool
    IsFieldFilledWithDefault(FieldId field_id) const {
        return fields_filled_with_default_.find(field_id) !=
               fields_filled_with_default_.end();
    }

    [[nodiscard]] const std::set<FieldId>&
    GetFieldsFilledWithDefault() const {
        return fields_filled_with_default_;
    }

    void
    SetFieldsFilledWithDefault(const std::set<FieldId>& field_ids) {
        fields_filled_with_default_ = field_ids;
    }

    [[nodiscard]] std::set<FieldId>
    GetDefaultFilledFieldsForNewInfo(const SegmentLoadInfo& new_info) const;

    // ==================== Created Text Indexes Tracking ====================

    void
    SetTextIndexCreated(FieldId field_id) {
        created_text_indexes_.insert(field_id);
    }

    void
    ClearTextIndexCreated(FieldId field_id) {
        created_text_indexes_.erase(field_id);
    }

    [[nodiscard]] bool
    HasTextIndexCreated(FieldId field_id) const {
        return created_text_indexes_.find(field_id) !=
               created_text_indexes_.end();
    }

    [[nodiscard]] const std::unordered_set<FieldId>&
    GetCreatedTextIndexes() const {
        return created_text_indexes_;
    }

    // ==================== Diff Computation ====================

    /**
     * @brief Compute the difference between this SegmentLoadInfo and a new one
     *
     * This method compares the current SegmentLoadInfo with a new version and
     * produces a LoadDiff that describes what needs to be loaded or dropped
     * when reopening a segment.
     *
     * Note: Updates can only happen within the same category:
     * - binlog -> binlog updates
     * - manifest -> manifest updates
     * Cross-category changes (binlog <-> manifest) are not supported.
     *
     * The diff logic for indexes (always computed):
     * - indexes_to_load: Indexes present in new_info but not in this (by field_id)
     * - indexes_to_drop: Indexes present in this but not in new_info (by field_id)
     *
     * The diff logic for field data:
     *
     * Binlog mode (when current has no manifest):
     * - binlogs_to_load: Binlogs present in new_info but not in this
     * - field_data_to_drop: Fields present in this but not in new_info
     *
     * Manifest mode (when current has manifest):
     * - manifest_updated: true if the manifest revision or external binding changed
     * - new_manifest_path: The new manifest path to load from
     * - Caller should reload all fields via the new manifest at runtime
     *   (since manifest content can only be obtained through runtime APIs)
     *
     * @param existing_snapshot Immutable state captured before this load;
     * nullptr means there are no existing runtime resources.
     * @param new_info The new SegmentLoadInfo to compare against
     * @return LoadDiff containing the differences
     */
    [[nodiscard]] LoadDiff
    ComputeDiff(SegmentLoadInfo& new_info,
                const SealedFieldLayoutPtr& fields,
                const std::shared_ptr<const PublishedSegmentState>&
                    existing_snapshot = {});

    /**
     * @brief Get the LoadDiff from the current SegmentLoadInfo
     * @param existing_snapshot Immutable state captured before this load;
     * nullptr means there are no existing runtime resources.
     *
     * This method produces a LoadDiff that describes what needs to be loaded when 
     * load with current load info.
     *
     * @return LoadDiff containing the differences
     */
    [[nodiscard]] LoadDiff
    GetLoadDiff(const SealedFieldLayoutPtr& fields,
                const std::shared_ptr<const PublishedSegmentState>&
                    existing_snapshot = {});

    [[nodiscard]] LoadDiff
    ComputeDiffFromState(SegmentLoadInfo& new_info,
                         const SealedFieldLayoutPtr& fields,
                         const LoadDiffInputState& existing);

    [[nodiscard]] LoadDiff
    GetLoadDiffFromState(const SealedFieldLayoutPtr& fields,
                         const LoadDiffInputState& existing);

    // ==================== Underlying Proto Access ====================

    /**
     * @brief Get const reference to the underlying protobuf message
     */
    [[nodiscard]] const ProtoType&
    GetProto() const {
        return info_;
    }

    /**
     * @brief Get mutable pointer to the underlying protobuf message
     * @note After modifying the proto, call RebuildCache() to update caches
     */
    ProtoType*
    MutableProto() {
        return &info_;
    }

    /**
     * @brief Rebuild internal caches after direct proto modification
     */
    void
    RebuildCache(const SealedFieldLayoutPtr& fields) {
        BuildCache(fields);
    }

    void
    ReplaceSchemaForReopen(SealedFieldLayoutPtr fields) {
        SetFieldSelection(*fields);
        PruneRuntimeStateNotInSchema();
    }

    void
    ReplaceSchemaForReopen(SchemaPtr schema) {
        if (!schema) {
            return;
        }
        const SealedFieldLayout fields(schema,
                                       LoadScope::FromLegacySchema(*schema));
        SetFieldSelection(fields);
        PruneRuntimeStateNotInSchema();
    }

    void
    CompactRuntimeInfoForManifest() {
        if (!HasManifestPath()) {
            return;
        }
        if (info_.index_infos_size() == 0 && info_.binlog_paths_size() == 0 &&
            info_.estimate_column_groups_size() == 0 &&
            info_.statslogs_size() == 0 && info_.deltalogs_size() == 0 &&
            info_.bm25logs_size() == 0 &&
            converted_field_index_cache_.empty()) {
            return;
        }

        ProtoType compact;
        compact.set_segmentid(info_.segmentid());
        compact.set_partitionid(info_.partitionid());
        compact.set_collectionid(info_.collectionid());
        compact.set_dbid(info_.dbid());
        compact.set_flush_time(info_.flush_time());
        compact.set_num_of_rows(info_.num_of_rows());
        *compact.mutable_compactionfrom() = info_.compactionfrom();
        compact.set_segment_size(info_.segment_size());
        compact.set_insert_channel(info_.insert_channel());
        compact.set_readableversion(info_.readableversion());
        compact.set_storageversion(info_.storageversion());
        compact.set_is_sorted(info_.is_sorted());
        *compact.mutable_textstatslogs() = info_.textstatslogs();
        *compact.mutable_jsonkeystatslogs() = info_.jsonkeystatslogs();
        compact.set_priority(info_.priority());
        compact.set_manifest_path(info_.manifest_path());
        compact.set_use_take_for_output(info_.use_take_for_output());
        compact.set_estimated_bytes_per_row(info_.estimated_bytes_per_row());
        compact.set_commit_timestamp(info_.commit_timestamp());
        info_.Swap(&compact);
        field_binlog_cache_.clear();
        decltype(converted_field_index_cache_)().swap(
            converted_field_index_cache_);
    }

    /**
     * @brief Check if the SegmentLoadInfo is empty/unset
     */
    [[nodiscard]] bool
    IsEmpty() const {
        return info_.segmentid() == 0 && info_.num_of_rows() == 0;
    }

    // ==================== LoadIndexInfo Conversion ====================

    /**
     * @brief Convert a FieldIndexInfo to LoadIndexInfo
     *
     * This method converts the protobuf FieldIndexInfo to the internal
     * LoadIndexInfo structure used for loading indexes.
     *
     * @param field_index_info Pointer to the FieldIndexInfo to convert
     * @param segment_id The segment ID for the LoadIndexInfo
     * @return LoadIndexInfo structure populated with the converted data
     */
    [[nodiscard]] LoadIndexInfo
    ConvertFieldIndexInfoToLoadIndexInfo(
        const proto::segcore::FieldIndexInfo* field_index_info,
        int64_t segment_id,
        const SealedFieldLayoutPtr& fields) const;

    /**
     * @brief Convert a TextIndexStats to LoadTextIndexInfo
     *
     * This method converts the protobuf TextIndexStats to the
     * LoadTextIndexInfo structure used for loading pre-built text indexes.
     *
     * @param text_index_stats The TextIndexStats to convert
     * @param field_id The field ID for the text index
     * @return shared_ptr to LoadTextIndexInfo populated with the converted data
     */
    [[nodiscard]] std::shared_ptr<proto::indexcgo::LoadTextIndexInfo>
    ConvertTextIndexStatsToLoadTextIndexInfo(
        const proto::segcore::TextIndexStats& text_index_stats,
        FieldId field_id,
        const SealedFieldLayoutPtr& fields) const;

    [[nodiscard]] std::shared_ptr<proto::indexcgo::LoadJsonKeyIndexInfo>
    ConvertJsonKeyStatsToLoadJsonKeyIndexInfo(
        const proto::segcore::JsonKeyStats& json_key_stats,
        FieldId field_id,
        const SealedFieldLayoutPtr& fields) const;

 private:
    explicit SegmentLoadInfo(const ProtoType& info) : info_(info) {
    }

    void
    SetFieldSelection(const SealedFieldLayout& fields) {
        external_ = fields.is_external_collection();
        field_ids_.clear();
        for (auto id : fields.get_field_ids()) {
            if (!restrict_load_fields_ || fields.IsFieldInLoadScope(id)) {
                field_ids_.push_back(id);
            }
        }
        std::sort(field_ids_.begin(), field_ids_.end());
    }

    void
    PruneRuntimeStateNotInSchema() {
        auto prune_map = [this](auto& values) {
            for (auto it = values.begin(); it != values.end();) {
                if (!HasFieldInSchema(it->first)) {
                    it = values.erase(it);
                } else {
                    ++it;
                }
            }
        };
        auto prune_set = [this](auto& values) {
            for (auto it = values.begin(); it != values.end();) {
                if (!HasFieldInSchema(*it)) {
                    it = values.erase(it);
                } else {
                    ++it;
                }
            }
        };

        prune_map(converted_field_index_cache_);
        prune_map(field_index_id_cache_);
        prune_map(required_ann_indexes_);
        prune_map(required_ttl_indexes_);
        prune_map(json_index_path_cache_);
        prune_set(field_index_has_raw_data_);
        prune_set(fields_filled_with_default_);
        prune_set(created_text_indexes_);
    }

    void
    BuildFieldBinlogCache() {
        field_binlog_cache_.clear();
        // Build binlog cache
        for (int i = 0; i < info_.binlog_paths_size(); i++) {
            const auto& binlog = info_.binlog_paths(i);
            auto field_id = FieldId(binlog.fieldid());
            field_binlog_cache_[field_id] = &binlog;
        }
    }

    static std::string
    IndexParamOrEmpty(const LoadIndexInfo& info, const std::string& key) {
        const auto it = info.index_params.find(key);
        return it == info.index_params.end() ? std::string{} : it->second;
    }

    void
    BuildCache(const SealedFieldLayoutPtr& fields) {
        BuildFieldBinlogCache();

        // Convert index infos to LoadIndexInfo and build per-field cache
        converted_field_index_cache_.clear();
        field_index_id_cache_.clear();
        required_ann_indexes_.clear();
        required_ttl_indexes_.clear();
        json_index_path_cache_.clear();
        field_index_has_raw_data_.clear();
        for (int i = 0; i < info_.index_infos_size(); i++) {
            const auto& index_info = info_.index_infos(i);
            auto field_id = FieldId(index_info.fieldid());
            if (!HasFieldInSchema(field_id)) {
                continue;
            }
            const bool has_artifact_file = std::any_of(
                index_info.index_file_paths().begin(),
                index_info.index_file_paths().end(),
                [](const std::string& file_path) {
                    const size_t last_slash = file_path.find_last_of('/');
                    const auto filename =
                        last_slash != std::string::npos
                            ? std::string_view(file_path).substr(last_slash + 1)
                            : std::string_view(file_path);
                    return filename != "indexParams";
                });
            if (!has_artifact_file) {
                if (fields->is_no_raw_data_mode() &&
                    IsVectorDataType(
                        fields->operator[](field_id).get_data_type())) {
                    ThrowInfo(DataFormatBroken,
                              "no-raw-data vector field {} index {} has no "
                              "index artifact files",
                              field_id.get(),
                              index_info.indexid());
                }
                continue;
            }
            field_index_id_cache_[field_id].push_back(index_info.indexid());
            auto load_index_info = ConvertFieldIndexInfoToLoadIndexInfo(
                &index_info, info_.segmentid(), fields);
            if (fields->is_no_raw_data_mode()) {
                const bool is_vector =
                    IsVectorDataType(load_index_info.field_type);
                if (is_vector ||
                    fields->logical_schema().get_ttl_field_id() == field_id) {
                    auto& required = is_vector ? required_ann_indexes_
                                               : required_ttl_indexes_;
                    required[field_id].push_back(
                        {load_index_info.index_id,
                         load_index_info.index_build_id,
                         load_index_info.index_version,
                         IndexParamOrEmpty(load_index_info, index::INDEX_TYPE),
                         IndexParamOrEmpty(load_index_info, index::WARMUP)});
                }
            }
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
            if (milvus::index::CanUseIndexRawDataForField(
                    load_index_info.field_type, request.has_raw_data)) {
                field_index_has_raw_data_.insert(field_id);
            }
            if (load_index_info.field_type == DataType::JSON) {
                auto path_it = load_index_info.index_params.find(JSON_PATH);
                if (path_it != load_index_info.index_params.end()) {
                    json_index_path_cache_[field_id][index_info.indexid()] =
                        path_it->second;
                }
            }
            converted_field_index_cache_[field_id].push_back(
                std::move(load_index_info));
        }
    }

    bool
    IndexSkipsRawFieldData(FieldId field_id,
                           const SealedFieldLayoutPtr& fields) const {
        return FieldIndexHasRawData(field_id) ||
               (field_index_id_cache_.count(field_id) != 0 &&
                fields->IsBM25FunctionOutput(field_id));
    }

    void
    ComputeDiffIndexes(LoadDiff& diff, SegmentLoadInfo& new_info);

    void
    ComputeDiffBinlogs(LoadDiff& diff,
                       SegmentLoadInfo& new_info,
                       const SealedFieldLayoutPtr& old_fields,
                       const SealedFieldLayoutPtr& fields);

    void
    ComputeDiffColumnGroups(LoadDiff& diff,
                            SegmentLoadInfo& new_info,
                            const SealedFieldLayoutPtr& old_fields,
                            const SealedFieldLayoutPtr& fields);

    // Plan construction from the target index identities and raw-field actions.
    // Resolve retirement against the captured generation, before execution.
    void
    ComputeRetirements(LoadDiff& diff,
                       const LoadDiffInputState& existing) const;

    void
    ComputeInterimIndexes(LoadDiff& diff,
                          const SealedFieldLayoutPtr& fields,
                          const LoadDiffInputState& existing) const;

    void
    ComputeDiffDefaultFields(LoadDiff& diff,
                             SegmentLoadInfo& new_info,
                             const SealedFieldLayoutPtr& fields,
                             const LoadDiffInputState& existing);

    void
    ComputeDiffTextIndexes(LoadDiff& diff,
                           SegmentLoadInfo& new_info,
                           const SealedFieldLayoutPtr& fields);

    void
    ComputeDiffJsonKeyStats(LoadDiff& diff,
                            SegmentLoadInfo& new_info,
                            const SealedFieldLayoutPtr& fields);

    [[nodiscard]] std::set<FieldId>
    CollectDataFields() const;

    // Binlog and manifest column-group fields, without index raw data.
    [[nodiscard]] std::set<FieldId>
    CollectRowColumnFields() const;

    ProtoType info_;

    // Only the prepared field identities survive the operation. FieldMeta,
    // policies and defaults are borrowed from the caller while preparing.
    std::vector<FieldId> field_ids_;
    bool external_{false};
    bool restrict_load_fields_{false};

    // Cache for quick field -> converted LoadIndexInfo lookup
    std::unordered_map<FieldId, std::vector<LoadIndexInfo>>
        converted_field_index_cache_;

    // Lightweight runtime identity for current loaded indexes. Manifest mode
    // can drop converted_field_index_cache_ after load, but reopen diff still
    // needs to know which index ids are already present per field.
    std::unordered_map<FieldId, std::vector<int64_t>> field_index_id_cache_;
    std::unordered_map<FieldId, std::vector<RequiredANNIndex>>
        required_ann_indexes_;
    std::unordered_map<FieldId, std::vector<RequiredANNIndex>>
        required_ttl_indexes_;

    // Lightweight JSON index identity retained after manifest load-info
    // compaction so reopen can drop one nested path without affecting sibling
    // indexes on the same JSON field.
    std::unordered_map<FieldId, std::unordered_map<int64_t, std::string>>
        json_index_path_cache_;

    // set of field ids that corresponding index has raw data
    std::set<FieldId> field_index_has_raw_data_;

    // set of field ids that have been filled with default values
    std::set<FieldId> fields_filled_with_default_;

    // Cache for quick field -> binlog lookup
    std::map<FieldId, const proto::segcore::FieldBinlog*> field_binlog_cache_;

    // Cache for column groups metadata (used with manifest mode). Mutable so
    // LoadPlanningMetadata() can be const — the cache is a memoization of an
    // immutable manifest path.
    mutable ManifestFieldMetadata manifest_metadata_;

    // Field IDs where text indexes were created from raw data (not loaded from files)
    // These should NOT be re-loaded in diff computation
    std::unordered_set<FieldId> created_text_indexes_;
};

}  // namespace milvus::segcore
