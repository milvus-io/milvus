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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <limits>
#include <optional>
#include <unordered_map>
#include <variant>
#include <vector>

#include "mmap/VortexColumnGroup.h"
#include "segcore/SegmentLoadInfo.h"
#include "segcore/load_resource/ResourceLedger.h"
#include "segcore/storagev1translator/DefaultValueChunkTranslator.h"

namespace milvus::segcore::load_resource {

// Summary of the live fields touched by one physical reader.
struct FieldInspection {
    bool any_field_mmap{false};
    bool has_live_field{false};
    bool has_mmap_setting{false};
    bool mmap_enabled{false};
    bool has_vector{false};
    bool has_timestamp{false};
    bool has_array{false};
    uint64_t offset_bytes_per_row{0};
    bool has_sparse{false};
    uint64_t vector_array_fields{0};
    uint64_t vector_array_min_width{std::numeric_limits<uint64_t>::max()};
    bool vector_array_nullable{false};
    bool has_string_or_json{false};
};

/// A projection keeps membership separate from the shared physical descriptors.
/// File maxima bound V2 tasks. V3 uses the entire projected size.
struct ResolvedProjection {
    Descriptor group;
    std::vector<const Descriptor*> descriptors;
    // Indexed membership for field-keyed projections with many sources.
    FieldSet fields;
    FieldInspection inspection;
    uint64_t bytes{}, rows{}, max_file_bytes{}, max_file_rows{};
    bool mmap{};
    // A shared external sample can span both heap and mapped projections.
    bool external_heap{};
    bool unknown_membership{};
    // UnknownGroupFallbackOp counts physical mappings, unlike its sample.
    bool mmap_counted_by_fallback{};
};

struct LoadIndexOp {
    proto::cgo::LoadIndexInfo info;
};

// Projection pointers borrow from the plan and must be set before estimation.
struct LoadBinlogOp {
    const ResolvedProjection* input{nullptr};
};
struct LoadColumnGroupOp {
    const ResolvedProjection* input{nullptr};
    std::optional<VortexLoadEstimate> vortex;
};
// Several unresolved groups share one input bound but have distinct writers.
struct UnknownGroupFallbackOp {
    const ResolvedProjection* input{nullptr};
    uint64_t mmap_groups{0};
    bool mixed_backing{false};
    uint64_t whole_input_bytes{0};
};
struct LoadExternalManifestOp {
    std::vector<const ResolvedProjection*> samples;
    MemoryDiskBytes vortex_floor{};
    bool heap{};
    uint64_t mmap_groups{};
    bool deferred{};
};
struct LoadRetainedSourceOp {
    const ResolvedProjection* input{nullptr};
};
struct LoadRetainedVortexOp {
    RetainedVortexSource source;
};
struct LoadProxyMetadataOp {
    uint64_t schema_bytes{};
    uint64_t vortex_metadata_bytes{};
    std::vector<size_t> lazy_field_counts;
    uint64_t coverage_scratch{};
};
struct FillDefaultFieldOp {
    FieldId id{0};
    storagev1translator::DefaultLoadEstimate cost;
    bool mmap{false};

    // Match the signed size limit used for synthesized binlog metadata.
    uint64_t
    ResidentBytes() const {
        return std::min<uint64_t>(cost.retained_bytes,
                                  std::numeric_limits<int64_t>::max());
    }
};
struct BuildStructOffsetsOp {
    size_t count{0};
};
struct LoadTextIndexOp {
    FieldId id{0};
    int64_t index_bytes{0};
    int64_t log_bytes{0};
    bool packed{false};
    bool mmap{false};
};
struct TextSource {
    uint64_t ordinal{0};
    uint64_t bytes{0};
    bool covered_by_heap{false};
};
struct BuildTextIndexOp {
    FieldId id{0};
    uint64_t docs{0};
    bool defaulted{false};
    bool file_backed{false};
    bool gather{false};
    bool retained_source{false};
    std::vector<TextSource> sources;
};
struct LoadJsonStatsOp {
    MemoryDiskBytes resident;
    uint64_t pinned;
};
struct BuildInterimIndexOp {
    FieldSet fields;
    std::vector<const ResolvedProjection*> inputs;
    uint64_t default_bytes{};
};
struct BuildSystemPkOp {
    DataType type{};
    bool sorted{false};
};

using LoadResourceOp = std::variant<LoadIndexOp,
                                    LoadBinlogOp,
                                    LoadColumnGroupOp,
                                    LoadExternalManifestOp,
                                    LoadRetainedSourceOp,
                                    LoadRetainedVortexOp,
                                    LoadProxyMetadataOp,
                                    FillDefaultFieldOp,
                                    BuildStructOffsetsOp,
                                    LoadTextIndexOp,
                                    BuildTextIndexOp,
                                    LoadJsonStatsOp,
                                    BuildInterimIndexOp,
                                    BuildSystemPkOp,
                                    UnknownGroupFallbackOp>;

/// Owns all metadata used after lowering. Deque growth and plan moves preserve
/// descriptor identity and projection pointers. Copying would alias the old plan.
struct PreparedResourcePlan {
    PreparedResourcePlan() = default;
    PreparedResourcePlan(const PreparedResourcePlan&) = delete;
    PreparedResourcePlan(PreparedResourcePlan&&) = default;
    PreparedResourcePlan&
    operator=(const PreparedResourcePlan&) = delete;
    PreparedResourcePlan&
    operator=(PreparedResourcePlan&&) = default;

    SealedFieldLayoutPtr fields;
    CSegmentLoadEstimateOptions options{};
    std::unordered_map<int64_t, uint64_t> field_sizes;
    int64_t storage_version{};
    int64_t rows{};
    std::deque<Descriptor> descriptors;
    std::deque<ResolvedProjection> projections;
    uint64_t lob_path_bytes{0};
    MemoryDiskBytes json_scratch;
    std::vector<LoadResourceOp> ops;
};

}  // namespace milvus::segcore::load_resource
