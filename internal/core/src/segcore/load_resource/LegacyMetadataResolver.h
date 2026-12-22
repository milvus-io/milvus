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

#pragma once

#include <optional>
#include <span>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "segcore/load_resource/LoadResourceOp.h"

namespace milvus::segcore::load_resource {

/// Isolates historical metadata rules from standard LoadDiff lowering.
/// Matches split V2 binlogs, checks manifest positions against group IDs,
/// falls back to field keys, and synthesizes sizes for uncovered fields.
/// Unresolved groups share a conservative bound. External manifests use
/// whole-segment samples instead of per-group payload estimates.
///
/// Borrows its inputs during lowering. The plan owns all resolved metadata.
class LegacyMetadataResolver {
 public:
    using Groups = google::protobuf::RepeatedPtrField<Descriptor>;
    using Backings = std::unordered_map<FieldId, bool>;

    LegacyMetadataResolver(PreparedResourcePlan& output,
                           const SegmentLoadInfo& target_info,
                           const LoadDiff& actions,
                           const Groups& supplied_groups,
                           const Backings& retained_backings,
                           Backings& raw_heap);

    // Resolve once before building dependent text and interim indexes.
    void
    Resolve();

    // Match text builds to physical descriptors, including retained siblings
    // covered by a heap projection from the same load.
    using TextSources = std::unordered_map<FieldId, std::vector<TextSource>>;
    static TextSources
    ResolveTextSources(const LoadDiff& diff,
                       const Groups& sources_by_group,
                       const Backings& planned_raw_heap,
                       const SealedFieldLayout& fields);

 private:
    void
    Inspect(ResolvedProjection& input);

    void
    ResolveBinlogs();

    void
    ResolveGroups();

    std::optional<VortexLoadEstimate>
    CaptureVortexFiles(const ColumnGroupLoadAction& action);

    bool
    HasSizeHint(const Descriptor& group) const;

    uint64_t
    FieldBytes(FieldId id) const;

    void
    SetProjectionSize(Descriptor& group, uint64_t bytes) const;

    const Descriptor&
    SizedDescriptor(const Descriptor& src);

    const Descriptor*
    FindGroup(std::optional<int> group_id, std::span<const FieldId> ids);

    void
    AddProjection(std::optional<int> group_id,
                  std::span<const FieldId> ids,
                  std::optional<VortexLoadEstimate> vortex = std::nullopt);

    void
    RememberUnknown(std::span<const FieldId> ids);

    void
    ResolveUnknown();

    void
    ResolveSamples(const LoadExternalManifestOp& external);

    PreparedResourcePlan& plan;
    const SegmentLoadInfo& target;
    const LoadDiff& diff;
    const SealedFieldLayoutPtr& fields;
    const Groups& supplied;
    const Backings& retained;
    Backings& planned_raw_heap;
    const bool scalar_mmap, vector_mmap;
    const uint64_t projection_rows;
    proto::schema::CollectionSchema captured_schema;
    std::unordered_map<int64_t, const proto::schema::FieldSchema*> field_map;
    std::optional<FieldInspection> unknown_inspection;
    LoadProxyMetadataOp proxy;
    std::unordered_map<int64_t, const Descriptor*> groups_by_id;
    std::unordered_map<int64_t, std::unordered_set<int64_t>> members_by_group;
    // Resolve membership when an ID lookup misses or names a different projection.
    std::optional<std::unordered_map<int64_t, std::vector<int>>>
        groups_by_field;
    std::vector<int> matched_groups;
    // Lazy and Vortex translators share one allowance for schema copies.
    bool needs_proxy_schema = false;
    std::vector<FieldId> unknown_group_fields;
    bool unknown_heap = false;

    uint64_t unknown_mmap_count{};
    std::optional<FieldSet> payload_fields;
    std::unordered_map<const Descriptor*, const Descriptor*> summaries;
    std::unordered_map<FieldId, Descriptor*> missing_fields;
};

}  // namespace milvus::segcore::load_resource
