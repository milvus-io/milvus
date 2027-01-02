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

#include "segcore/SegmentResourceEstimator.h"

#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include <google/protobuf/util/message_differencer.h>
#include <milvus-storage/lob_column/lob_reference.h>

#include "common/Chunk.h"
#include "common/ColumnarArrayChunk.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/Schema.h"
#include "common/StructElementOffsets.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "index/LoadResource.h"
#include "index/Meta.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/format/vortex/vortex_footer_reader.h"
#include "milvus-storage/format/vortex/vortex_planner.h"
#include "mmap/ChunkedColumnGroup.h"
#include "mmap/VortexColumn.h"
#include "mmap/VortexColumnGroup.h"
#include "segcore/TextColumnCache.h"
#include "segcore/memory_planner.h"
#include "segcore/storagev1translator/DefaultValueChunkTranslator.h"
#include "segcore/storagev2translator/SystemIndexTranslator.h"
#include "storage/AsyncLoadExecutor.h"
#include "storage/EntryStreamUtils.h"
#include "storage/FileWriter.h"
#include "storage/LoadConfig.h"
#include "storage/LocalFileIOPool.h"
#include "storage/MmapManager.h"
#include "tantivy-wrapper.h"
#include "cachinglayer/LoadAdmissionController.h"
#include "storage/ThreadPools.h"

namespace milvus::segcore {
namespace {

using Field = proto::schema::FieldSchema;
using Usage = SegmentResourceUsage;

uint64_t
Nonnegative(int64_t value) {
    AssertInfo(value >= 0, "negative field resource metadata: {}", value);
    return static_cast<uint64_t>(value);
}

int64_t
TextDocumentCount(const FieldMeta& field, int64_t rows) {
    if (!field.uses_element_text_domain()) {
        return rows;
    }
    const auto schema = field.ToProto();
    const auto param =
        GetStringFromRepeatedKVs(schema.type_params(), "max_capacity");
    if (!param || param->empty()) {
        return rows;
    }
    std::string_view value = *param;
    if (value.starts_with('+')) {
        value.remove_prefix(1);
    }
    int64_t capacity = 0;
    const auto* end = value.data() + value.size();
    const auto [ptr, ec] = std::from_chars(value.data(), end, capacity);
    if (ec != std::errc{} || ptr != end || capacity <= 0) {
        return rows;
    }
    return rows > std::numeric_limits<int64_t>::max() / capacity
               ? std::numeric_limits<int64_t>::max()
               : rows * capacity;
}

uint64_t
ExpandBytes(uint64_t bytes, double expansion) {
    if (!std::isfinite(expansion) || expansion <= 0 || expansion == 1) {
        return bytes;
    }
    const auto scaled = std::ceil(static_cast<long double>(bytes) * expansion);
    return scaled >= std::numeric_limits<uint64_t>::max()
               ? std::numeric_limits<uint64_t>::max()
               : static_cast<uint64_t>(scaled);
}

void
AddIndexCosts(LoadDiffResourceEstimate& estimate,
              const LoadResourceRequest& cost) {
    // Never reserve less than the new allocation if a loader reports a lower peak.
    const auto memory = std::max(cost.max_memory_cost, cost.final_memory_cost);
    const auto disk = std::max(cost.max_disk_cost, cost.final_disk_cost);
    auto& added = estimate.profile.added_usage;
    auto& overhead = estimate.profile.private_overhead;
    added.memory_bytes =
        SaturatingAdd(added.memory_bytes, cost.final_memory_cost);
    added.disk_bytes = SaturatingAdd(added.disk_bytes, cost.final_disk_cost);
    overhead.memory_bytes =
        SaturatingAdd(overhead.memory_bytes, memory - cost.final_memory_cost);
    overhead.disk_bytes =
        SaturatingAdd(overhead.disk_bytes, disk - cost.final_disk_cost);
}

// Preserve the JSON expansion policy using metadata captured with the plan.
uint64_t
ArtifactBytes(int64_t memory, int64_t encoded, double expansion, bool mmap) {
    const auto disk = Nonnegative(encoded);
    const auto bytes =
        ExpandBytes(memory ? Nonnegative(memory) : disk, expansion);
    return mmap ? std::max(bytes, disk) : bytes;
}

void
EstimateJsonStatsActions(const SegmentLoadInfo& target,
                         const LoadDiff& diff,
                         double expansion,
                         LoadDiffResourceEstimate& estimate) {
    for (const auto* actions :
         {&diff.json_stats_to_load, &diff.json_stats_to_replace}) {
        for (const auto& [id, load] : *actions) {
            const auto& stats = target.GetJsonKeyStatsLogs().at(id.get());
            const auto bytes = ArtifactBytes(stats.memory_size(),
                                             load->stats_size(),
                                             expansion,
                                             load->enable_mmap());
            LoadResourceRequest cost{};
            if (load->enable_mmap()) {
                cost.final_disk_cost = cost.max_disk_cost = bytes;
            } else {
                cost.final_memory_cost = cost.max_memory_cost = bytes;
            }
            AddIndexCosts(estimate, cost);
        }
    }
}

uint64_t
FallbackFieldWidth(const FieldMeta& field) {
    const auto type = field.get_data_type();
    if (IsSparseFloatVectorDataType(type)) {
        return sizeof(std::string_view);
    }
    const auto width = field.get_sizeof();
    // Inline TEXT can vary. Use the stored reference width when size is unknown.
    return type == DataType::TEXT && !width
               ? milvus_storage::lob_column::LOB_REFERENCE_SIZE
               : width;
}

void
EstimateTextIndexActions(
    const google::protobuf::RepeatedPtrField<proto::segcore::FieldBinlog>&
        sources_by_group,
    const std::unordered_map<FieldId, bool>& planned_raw_heap,
    const SegmentLoadInfo& target,
    const LoadDiff& diff,
    const SealedFieldLayout& fields,
    double expansion,
    LoadDiffResourceEstimate& estimate) {
    if (diff.text_indexes_to_load.empty() &&
        diff.text_indexes_to_create.empty()) {
        return;
    }
    const auto rows = target.GetNumOfRows();
    Nonnegative(rows);
    const std::map<std::string, std::string> legacy_params{
        {index::INDEX_TYPE, index::INVERTED_INDEX_TYPE}};
    const std::map<std::string, std::string> packed_params{
        {index::INDEX_TYPE, index::INVERTED_INDEX_TYPE},
        {index::SCALAR_INDEX_ENGINE_VERSION, "3"}};
    for (const auto& [id, action] : diff.text_indexes_to_load) {
        if (action.lazy) {
            continue;
        }
        const auto& info = action.info;
        const auto* stats = target.GetTextStatsLog(id.get());
        const bool packed =
            info->files_size() == 1 && info->files(0).ends_with(".v3");
        const auto cost = index::ScalarIndexLoadResource(
            DataType::VARCHAR,
            IndexVersion(0),
            ArtifactBytes(info->index_size(),
                          stats ? stats->log_size() : 0,
                          expansion,
                          info->enable_mmap()),
            packed ? packed_params : legacy_params,
            info->enable_mmap(),
            TextDocumentCount(fields[id], rows));
        AddIndexCosts(estimate, cost);
    }
    if (diff.text_indexes_to_create.empty()) {
        return;
    }

    // Reopen can build from a retained column. Use the supplied field or
    // group metadata even if this plan has no raw-data load for that field.
    std::unordered_map<
        FieldId,
        std::vector<std::pair<const proto::segcore::FieldBinlog*, uint64_t>>>
        sources;
    sources.reserve(diff.text_indexes_to_create.size());
    for (const auto& group : sources_by_group) {
        uint64_t bytes = 0;
        for (const auto& log : group.binlogs()) {
            bytes = SaturatingAdd(
                bytes,
                Nonnegative(log.memory_size() != 0 ? log.memory_size()
                                                   : log.log_size()));
        }
        const auto add_source = [&](FieldId id) {
            if (diff.text_indexes_to_create.contains(id)) {
                sources[id].emplace_back(&group, bytes);
            }
        };
        if (group.child_fields().empty()) {
            add_source(FieldId(group.fieldid()));
        } else {
            for (const auto id : group.child_fields()) {
                add_source(FieldId(id));
            }
        }
    }

    // A new heap projection also pays for siblings sharing the descriptor.
    // A mapped projection covers its own field, not a retained heap sibling.
    std::unordered_set<const proto::segcore::FieldBinlog*> charged_sources;
    const auto on_heap = [&](int64_t id) {
        const auto it = planned_raw_heap.find(FieldId(id));
        return it != planned_raw_heap.end() && it->second;
    };
    for (const auto& group : sources_by_group) {
        if (group.child_fields().empty()
                ? on_heap(group.fieldid())
                : std::any_of(group.child_fields().begin(),
                              group.child_fields().end(),
                              on_heap)) {
            charged_sources.insert(&group);
        }
    }
    uint64_t retained_source_memory = 0;
    uint64_t writer_peak = 0;
    CLoadResourceUsage build_peak{};
    std::unordered_set<const proto::segcore::FieldBinlog*> charged[2];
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
        uint64_t payload = 0;
        uint64_t shared_payload = 0;
        bool has_source = false;
        if (!defaulted) {
            if (const auto source = sources.find(id); source != sources.end()) {
                for (const auto& [group, bytes] : source->second) {
                    has_source |= bytes > 0;
                    if (retained_source &&
                        charged_sources.insert(group).second) {
                        retained_source_memory =
                            SaturatingAdd(retained_source_memory, bytes);
                    }
                    // A group size covers all its fields, once per storage mode.
                    if (charged[file_backed].insert(group).second) {
                        payload = SaturatingAdd(payload, bytes);
                    } else {
                        shared_payload = SaturatingAdd(shared_payload, bytes);
                    }
                }
            }
        }
        if (defaulted) {
            payload =
                field.has_default_value()
                    ? SaturatingMultiply(
                          docs, field.default_value()->string_data().size())
                    : 0;
        } else if (!has_source) {
            payload = SaturatingMultiply(docs, FallbackFieldWidth(field));
            if (retained_source) {
                const auto offsets =
                    field.get_data_type() == DataType::TEXT
                        ? SaturatingMultiply(SaturatingAdd(docs, 1u),
                                             sizeof(uint32_t))
                        : 0;
                retained_source_memory = SaturatingAdd(
                    retained_source_memory, SaturatingAdd(payload, offsets));
            }
        }
        // Keep document and reader overhead per index, even for shared sources.
        const auto artifact_cost = [&](uint64_t bytes) {
            const auto artifact_bytes = ExpandBytes(
                SaturatingAdd(bytes,
                              SaturatingMultiply(docs, sizeof(uint32_t))),
                expansion);
            const auto bitmap_bytes = ((docs + 63) / 64) * sizeof(uint64_t);
            LoadResourceRequest cost{};
            cost.final_memory_cost = SaturatingAdd(
                bitmap_bytes, index::kScalarIndexFixedResidentBytes);
            if (file_backed) {
                cost.final_disk_cost = artifact_bytes;
            } else {
                cost.final_memory_cost =
                    SaturatingAdd(cost.final_memory_cost, artifact_bytes);
            }
            cost.max_disk_cost = cost.final_disk_cost;
            cost.max_memory_cost = cost.final_memory_cost;
            return cost;
        };
        const auto cost = artifact_cost(payload);
        AddIndexCosts(estimate, cost);

        // TODO(plan): Account for the decoded TEXT LOB batch alongside the
        // writer once metadata provides a byte bound, not just a row count.
        // Writers run one field at a time. Null offsets can coexist with the
        // writer and bitmap during finalization, before the cache owns the cell.
        const bool nullable = field.uses_element_text_domain()
                                  ? field.is_element_nullable()
                                  : field.is_nullable();
        const auto null_offsets =
            nullable ? SaturatingMultiply(docs, 2 * sizeof(size_t)) : 0;
        // Scalar Gather reuses one batch of strings, even for a large binlog.
        constexpr auto batch = kTextLobIndexBuildBatchSize;
        uint64_t gather_bytes = 0;
        if (gather) {
            constexpr auto slot_bytes = sizeof(int64_t) + sizeof(std::string) +
                                        sizeof(std::string_view) +
                                        sizeof(bool) + sizeof(uint8_t);
            gather_bytes = SaturatingAdd(
                batch * slot_bytes,
                SaturatingMultiply(std::min<uint64_t>(docs, batch),
                                   field.get_sizeof()));
        }
        const auto scratch =
            SaturatingAdd(tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES,
                          SaturatingAdd(null_offsets, gather_bytes));
        writer_peak = std::max(writer_peak, scratch);
        // Local builds finish one at a time before their output is owned by
        // a cache slot. Tiered admission must cover the active build's output.
        // Any one field may account for the whole shared group. Deduplicate
        // only the aggregate, never the output paired with this writer.
        const auto active =
            shared_payload
                ? artifact_cost(SaturatingAdd(payload, shared_payload))
                : cost;
        build_peak.memory_bytes =
            std::max(build_peak.memory_bytes,
                     SaturatingAdd(scratch, active.final_memory_cost));
        build_peak.disk_bytes =
            std::max(build_peak.disk_bytes, active.final_disk_cost);
    }

    auto& fixed = estimate.non_evictable;
    fixed.memory_bytes =
        SaturatingAdd(fixed.memory_bytes, build_peak.memory_bytes);
    fixed.disk_bytes = SaturatingAdd(fixed.disk_bytes, build_peak.disk_bytes);
    const auto scratch = SaturatingAdd(writer_peak, retained_source_memory);
    estimate.profile.private_overhead.memory_bytes =
        SaturatingAdd(estimate.profile.private_overhead.memory_bytes, scratch);
}

bool
IsVector(const Field& field) {
    return IsVectorDataType(static_cast<DataType>(field.data_type()));
}

bool
HasOffsets(const Field& field) {
    const auto type = static_cast<DataType>(field.data_type());
    return type == DataType::STRING || type == DataType::VARCHAR ||
           type == DataType::JSON || type == DataType::TEXT ||
           type == DataType::GEOMETRY;
}

// Pointer capacity is at most twice the number of physical vectors. With
// missing dimension/type metadata retain the one-byte-vector upper estimate.
uint64_t
VectorArrayElementWidth(const Field& field) {
    uint64_t width = 1;
    const auto dim = GetStringFromRepeatedKVs(field.type_params(), "dim");
    if (dim) {
        uint64_t value = 0;
        const auto parsed =
            std::from_chars(dim->data(), dim->data() + dim->size(), value);
        if (parsed.ec == std::errc{} &&
            parsed.ptr == dim->data() + dim->size() && value > 0) {
            switch (static_cast<DataType>(field.element_type())) {
                case DataType::VECTOR_BINARY:
                    width = SaturatingAdd(value, 7u) / 8;
                    break;
                case DataType::VECTOR_FLOAT:
                    width = SaturatingMultiply(value, 4u);
                    break;
                case DataType::VECTOR_FLOAT16:
                case DataType::VECTOR_BFLOAT16:
                    width = SaturatingMultiply(value, 2u);
                    break;
                case DataType::VECTOR_INT8:
                    width = value;
                    break;
                default:
                    break;
            }
        }
    }
    return width;
}

uint64_t
VectorArrayPointerBytes(uint64_t bytes, uint64_t width) {
    const auto numerator =
        static_cast<unsigned __int128>(bytes) * (2 * sizeof(const uint8_t*));
    const auto rounded = numerator / width + (numerator % width != 0);
    return static_cast<uint64_t>(std::min<unsigned __int128>(
        rounded, std::numeric_limits<uint64_t>::max()));
}

struct RuntimeLimits {
    uint64_t workers;
    uint64_t writer_buffer;
    bool async_load;
    uint64_t sync_workers;
    uint64_t async_writer_workers;
    uint64_t chunk_workers;
};

constexpr uint64_t kArrayReadOverheadFactor = 2;

struct SegmentEstimate {
    Usage usage;
    uint64_t max_memory_bytes{0};
    uint64_t max_disk_bytes{0};
    uint64_t read_scratch{0};
    uint64_t offset_bytes{0};
    uint64_t largest_offset_task{0};
    uint64_t sync_mmap_writer_tasks{0};
    uint64_t async_mmap_writer_tasks{0};

    uint64_t
    PrivateMemory(const RuntimeLimits& limits) const {
        auto bytes = max_memory_bytes;
        // Admission charges Arrow/ARRAY overhead, not the complete chunk
        // writer scratch. These buffers live only during synchronous
        // finalization, so bound them by executor workers as well as slots.
        const auto workers = std::min(limits.workers, limits.chunk_workers);
        bytes = SaturatingAdd(
            bytes,
            std::min(offset_bytes,
                     SaturatingMultiply(workers, largest_offset_task)));
        const auto writers = std::min(
            limits.workers,
            SaturatingAdd(std::min(limits.sync_workers, sync_mmap_writer_tasks),
                          std::min(limits.async_writer_workers,
                                   async_mmap_writer_tasks)));
        bytes = SaturatingAdd(
            bytes, SaturatingMultiply(writers, limits.writer_buffer));
        return bytes;
    }
};

// Includes struct-array children without creating a second schema representation.
std::unordered_map<int64_t, const Field*>
FieldsById(const proto::schema::CollectionSchema& schema) {
    std::unordered_map<int64_t, const Field*> fields;
    size_t count = schema.fields_size();
    for (const auto& group : schema.struct_array_fields()) {
        count += group.fields_size();
    }
    fields.reserve(count);
    auto add = [&](const Field& field) {
        AssertInfo(fields.emplace(field.fieldid(), &field).second,
                   "duplicate field id in resource estimate: {}",
                   field.fieldid());
    };
    for (const auto& field : schema.fields()) {
        add(field);
    }
    for (const auto& group : schema.struct_array_fields()) {
        for (const auto& field : group.fields()) {
            add(field);
        }
    }
    return fields;
}

// Estimates from supplied metadata without opening index files.
LoadResourceRequest
EstimateIndexResourcesFromLoadInfo(const proto::cgo::LoadIndexInfo& info) {
    const auto field_type = static_cast<DataType>(info.field().data_type());
    const auto element_type =
        static_cast<DataType>(info.field().element_type());
    const auto field = FieldMeta::ParseFrom(info.field());
    const auto dim =
        IsVectorDataType(field_type) && !IsSparseFloatVectorDataType(field_type)
            ? field.get_dim()
            : 1;
    std::map<std::string, std::string> params;
    for (const auto& [key, value] : info.index_params()) {
        params.emplace(key, value);
    }
    if (info.current_scalar_index_version() > 0) {
        params[index::SCALAR_INDEX_ENGINE_VERSION] =
            std::to_string(info.current_scalar_index_version());
    }
    if (params.find(index::INDEX_TYPE) == params.end()) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "Can't find index type in index_params");
    }
    std::optional<bool> encrypted;
    if (info.encryption_state() == proto::index::INDEX_ENCRYPTION_PLAIN) {
        encrypted = false;
    } else if (info.encryption_state() ==
               proto::index::INDEX_ENCRYPTION_ENCRYPTED) {
        encrypted = true;
    }
    return index::IndexLoadResource(field_type,
                                    element_type,
                                    info.index_engine_version(),
                                    Nonnegative(info.index_file_size()),
                                    params,
                                    info.enable_mmap(),
                                    info.num_rows(),
                                    dim,
                                    encrypted);
}

// Borrow descriptor identities for this estimate only; each entry describes
// one physical projection, whose reader scratch must still be charged in full.
struct VortexFiles {
    uint64_t bytes = 0;
    uint64_t rows = 0;
    uint64_t unsized_rows = 0;

    uint64_t
    EstimateBytes(uint64_t fallback) const {
        if (rows == 0) {
            return std::max(bytes, fallback);
        }
        if (unsized_rows == 0) {
            return bytes;
        }
        // Only extrapolate the part of the projection with missing file sizes.
        const auto missing = ExpandBytes(fallback, double(unsized_rows) / rows);
        return std::max(fallback, SaturatingAdd(bytes, missing));
    }
};

// Opening Vortex footers and constructing planners precede payload warmup.
// External samples may understate the physical backing of warmed files.
std::optional<VortexFiles>
EstimateVortexFiles(const SegmentLoadInfo& target,
                    const LoadDiff& diff,
                    const ColumnGroupLoadAction& action,
                    uint64_t& proxy_bytes,
                    uint64_t& coverage_scratch) {
    std::optional<VortexFiles> result;
    const auto group_id = static_cast<size_t>(action.group_id);
    if (group_id < diff.column_group_formats.size() &&
        diff.column_group_formats[group_id] ==
            VortexColumnGroupLocalFormat::Vortex) {
        const auto field_count = action.field_ids.size();
        const auto file_tables =
            SaturatingMultiply(field_count, VortexColumn::FileStateSize());
        proxy_bytes = SaturatingAdd(
            proxy_bytes,
            SaturatingAdd(
                sizeof(VortexColumnGroup),
                SaturatingMultiply(field_count, sizeof(VortexColumn))));
        if (const auto& source = action.policy.reuse_vortex) {
            proxy_bytes = SaturatingAdd(
                proxy_bytes,
                SaturatingMultiply(source->file_count, file_tables));
            // Only the proxies are new. Keep the actual payload size for
            // derived work that must read through the existing slots.
            return VortexFiles{source->file_bytes,
                               Nonnegative(target.GetNumOfRows())};
        }
        auto& physical = result.emplace();
        const auto groups = target.GetCachedColumnGroups();
        if (groups && group_id < groups->size()) {
            const auto& files = groups->at(group_id)->files;
            // Each file owns a planner per distinct physical column. Variable
            // cell metadata is approximated by the serialized footer size.
            using Planner = milvus_storage::vortex::VortexPlanner;
            using Entry =
                decltype(VortexColumnGroup::FileState::field_plans)::value_type;
            // Slices contribute logical rows but share one file, footer and
            // set of planners per physical path within this projection.
            struct Source {
                uint64_t rows = 0;
                uint64_t size = 0;
                uint64_t footer = 0;
            };
            std::unordered_map<std::string_view, Source> sources;
            for (const auto& file : files) {
                auto [it, inserted] = sources.try_emplace(file.path);
                auto& source = it->second;
                // The first slice opens the file, even with a zero hint.
                if (inserted) {
                    source.footer = file.Get<uint64_t>(
                        milvus_storage::api::kPropertyFooterSize, 0);
                }
                const auto size = file.Get<uint64_t>(
                    milvus_storage::api::kPropertyFileSize, 0);
                source.size = std::max(source.size, size);
                const auto rows =
                    file.start_index >= 0 && file.end_index > file.start_index
                        ? static_cast<uint64_t>(file.end_index -
                                                file.start_index)
                        : 0;
                source.rows = SaturatingAdd(source.rows, rows);
            }
            proxy_bytes = SaturatingAdd(
                proxy_bytes,
                SaturatingMultiply(
                    files.size(),
                    sizeof(VortexColumnGroup::Slice) + sizeof(int64_t)));
            // A disjoint slice contributes two live row_deltas nodes until
            // the sweep. Allow three links and a padded color per tree node.
            constexpr auto endpoint_bytes =
                sizeof(std::pair<const uint64_t, int64_t>) + 4 * sizeof(void*);
            coverage_scratch = SaturatingAdd(
                coverage_scratch,
                SaturatingMultiply(files.size(), 2 * endpoint_bytes));
            const auto columns = groups->at(group_id)->columns.size();
            proxy_bytes = SaturatingAdd(
                proxy_bytes, SaturatingMultiply(sources.size(), file_tables));
            const auto planners = SaturatingMultiply(
                sources.size(), columns ? columns : field_count);
            proxy_bytes = SaturatingAdd(
                proxy_bytes,
                SaturatingMultiply(planners, sizeof(Planner) + sizeof(Entry)));
            for (const auto& [_, source] : sources) {
                auto [rows, size, footer] = source;
                physical.rows = SaturatingAdd(physical.rows, rows);
                if (!size) {
                    physical.unsized_rows =
                        SaturatingAdd(physical.unsized_rows, rows);
                }
                physical.bytes = SaturatingAdd(physical.bytes, size);
                if (!footer) {
                    // Mirror VortexFooterReader's initial tail read. Retries
                    // can grow it if the manifest omits a larger footer.
                    constexpr uint64_t initial_tail = 256 * 1024;
                    footer = size ? std::min(size, initial_tail) : initial_tail;
                }
                proxy_bytes = SaturatingAdd(
                    proxy_bytes,
                    SaturatingAdd(
                        sizeof(VortexColumnGroup::FileState) +
                            sizeof(milvus_storage::vortex::VortexFooterReader) +
                            sizeof(milvus_storage::vortex::VortexPlanner),
                        footer));
            }
        }
    }
    return result;
}

struct Projection {
    std::optional<VortexFiles> vortex_files;
    std::vector<const proto::segcore::FieldBinlog*> descriptors;
    // Reuse membership collected during field-keyed fallback for both charges.
    std::unordered_set<int64_t> fields;
};

using ProjectionSources =
    std::unordered_map<const proto::segcore::FieldBinlog*, Projection>;

struct DescriptorResidency {
    uint64_t bytes = 0;
    bool expanded = false;
    std::unordered_set<int64_t> members;
    std::array<std::unordered_set<int64_t>, 2> charged_fields;

    explicit DescriptorResidency(const proto::segcore::FieldBinlog& source) {
        for (const auto& log : source.binlogs()) {
            bytes = SaturatingAdd(
                bytes,
                Nonnegative(log.memory_size() != 0 ? log.memory_size()
                                                   : log.log_size()));
        }
        members.reserve(std::max(1, source.child_fields_size()));
        if (source.child_fields().empty()) {
            members.insert(source.fieldid());
        } else {
            members.insert(source.child_fields().begin(),
                           source.child_fields().end());
        }
    }

    uint64_t
    Charge(const proto::segcore::FieldBinlog& group,
           const Projection& projection,
           bool mmap,
           const std::unordered_set<int64_t>* selected_fields = nullptr) {
        auto& charged = charged_fields[mmap ? 1 : 0];
        const bool first = charged.empty();
        if (first) {
            charged.reserve(members.size());
        }
        bool overlaps = false;
        bool matched = false;
        const auto intersect = [&](const auto& ids, const auto& lookup) {
            for (auto id : ids) {
                if (lookup.contains(id) &&
                    (!selected_fields || selected_fields->contains(id))) {
                    matched = true;
                    overlaps |= !charged.insert(id).second;
                }
            }
        };
        if (members.size() < projection.fields.size()) {
            intersect(members, projection.fields);
        } else {
            intersect(group.child_fields(), members);
        }
        // A source used only by non-interim fields contributes no interim cost.
        if (selected_fields && !matched) {
            return 0;
        }
        // Disjoint columns share the descriptor's whole-group allowance.
        // Repeated fields may allocate again; do not discount those operations.
        return first || overlaps || !matched ? bytes : 0;
    }
};

bool
IsStringOrJSON(DataType type) {
    return type == DataType::STRING || type == DataType::VARCHAR ||
           type == DataType::JSON;
}

struct EstimateOptions {
    bool mmap_scalar;
    bool mmap_vector;
    bool prefer_field_data;
    double string_json_memory_factor;
    double external_raw_data_factor{1};
    bool external_heap{false};
    bool external_mmap{false};
    bool defer_external_payload{false};
    CLoadResourceUsage external_vortex_floor{};
    uint64_t projection_rows{0};
    std::unordered_map<FieldId, bool> retained_source_mmap{};
};

struct DefaultBuffers {
    uint64_t cell;
    uint64_t retained;
    int field_index{-1};
};

// Each default string element is null. ColumnarArrayChunk stores parent and
// string offsets plus aligned validity bitmaps, with one sentinel per cell.
DefaultBuffers
StructTextDefaultBuffers(const FieldMeta& field,
                         uint64_t rows,
                         uint64_t elements) {
    constexpr auto per_cell =
        storagev1translator::DefaultValueChunkTranslator::kTargetCellBytes /
        sizeof(Array);
    const auto cells = rows / per_cell + (rows % per_cell != 0);
    const auto buffers =
        [&](uint64_t parents, uint64_t strings, uint64_t count) {
            const auto offsets = SaturatingAdd(
                SaturatingMultiply(parents + count, sizeof(ArrayOffset)),
                SaturatingMultiply(strings + count, sizeof(uint32_t)));
            const auto validity = [&](uint64_t n) {
                // Rounding each bitmap separately can cost another word per cell.
                return SaturatingMultiply(n / 64 + count, sizeof(uint64_t));
            };
            const auto bits = SaturatingAdd(
                field.is_nullable() ? validity(parents) : 0, validity(strings));
            return SaturatingAdd(SaturatingAdd(offsets, bits),
                                 SaturatingMultiply(count, MMAP_ARRAY_PADDING));
        };
    const auto cell_rows = std::min<uint64_t>(rows, per_cell);
    const auto cell_elements =
        std::min<uint64_t>(elements, TextDocumentCount(field, cell_rows));
    // The Arrow list and its encoded representation coexist during conversion.
    return {SaturatingMultiply(buffers(cell_rows, cell_elements, 1), 2u),
            buffers(rows, elements, cells)};
}

Usage
EstimateSegment(const proto::cgo::SegmentLoadResources& input,
                const EstimateOptions& options,
                const RuntimeLimits& limits = {},
                LoadDiffResourceEstimate* estimate = nullptr,
                const ProjectionSources* projection_sources = nullptr,
                std::span<const DefaultBuffers> defaults = {},
                std::unordered_map<FieldId, bool>* planned_raw_heap = nullptr) {
    auto* profile = estimate ? &estimate->profile : nullptr;
    AssertInfo(input.has_schema(), "resource estimate schema is missing");
    const auto fields = FieldsById(input.schema());
    const auto collection_mmap =
        GetBoolFromRepeatedKVs(input.schema().properties(), "mmap.enabled");
    std::unordered_map<int, const DefaultBuffers*> defaults_by_field_index;
    defaults_by_field_index.reserve(defaults.size());
    const int fallback_reader_count =
        input.fields_size() - static_cast<int>(defaults.size());
    for (size_t k = 0; k < defaults.size(); ++k) {
        const int idx = defaults[k].field_index >= 0
                            ? defaults[k].field_index
                            : fallback_reader_count + static_cast<int>(k);
        defaults_by_field_index.emplace(idx, &defaults[k]);
    }
    std::unordered_set<int64_t> skip_fields;
    std::unordered_set<int64_t> bm25_outputs;
    std::unordered_map<int64_t, size_t> field_index_counts;
    std::unordered_set<std::string> structs_with_non_vector_column;
    if (!options.prefer_field_data) {
        skip_fields.reserve(input.indexes_size());
        field_index_counts.reserve(input.indexes_size());
        for (const auto& info : input.indexes()) {
            const auto field_id = info.field().fieldid();
            if (fields.find(field_id) != fields.end()) {
                ++field_index_counts[field_id];
            }
        }
        std::unordered_set<std::string_view> bm25_output_names;
        for (const auto& function : input.schema().functions()) {
            if (function.type() == proto::schema::BM25) {
                bm25_outputs.insert(function.output_field_ids().begin(),
                                    function.output_field_ids().end());
                bm25_output_names.insert(function.output_field_names().begin(),
                                         function.output_field_names().end());
            }
        }
        for (const auto& [id, field] : fields) {
            if (field->is_function_output() &&
                bm25_output_names.contains(field->name())) {
                bm25_outputs.insert(id);
            }
        }
        auto record_struct_source = [&](int64_t fid) {
            const auto it = fields.find(fid);
            if (it == fields.end()) {
                return;
            }
            const auto type = static_cast<DataType>(it->second->data_type());
            if (type != DataType::ARRAY) {
                return;
            }
            if (auto parsed = ParseStructSubFieldPath(it->second->name());
                parsed.has_value()) {
                structs_with_non_vector_column.insert(std::move(parsed->first));
            }
        };
        for (int i = 0; i < input.fields_size(); ++i) {
            if (defaults_by_field_index.contains(i)) {
                continue;
            }
            const auto& group = input.fields(i);
            if (group.binlogs().empty()) {
                continue;
            }
            if (group.child_fields().empty()) {
                record_struct_source(group.fieldid());
            } else {
                for (const auto fid : group.child_fields()) {
                    record_struct_source(fid);
                }
            }
        }
    }
    SegmentEstimate result;
    auto& usage = result.usage;

    for (const auto& info : input.indexes()) {
        // The request includes only artifacts; manifest-backed indexes may omit paths.
        if (fields.find(info.field().fieldid()) == fields.end()) {
            continue;
        }
        const auto resource = EstimateIndexResourcesFromLoadInfo(info);
        usage.final_memory_bytes =
            SaturatingAdd(usage.final_memory_bytes, resource.final_memory_cost);
        usage.final_disk_bytes =
            SaturatingAdd(usage.final_disk_bytes, resource.final_disk_cost);
        if (profile) {
            result.max_memory_bytes = SaturatingAdd(
                result.max_memory_bytes,
                std::max(resource.max_memory_cost, resource.final_memory_cost));
            result.max_disk_bytes = SaturatingAdd(
                result.max_disk_bytes,
                std::max(resource.max_disk_cost, resource.final_disk_cost));
        }
        const auto field_id = info.field().fieldid();
        const auto* field = fields.at(field_id);
        // Primary keys always retain their raw column, and a field with two or
        // more indexes retains its raw column (matching SegmentLoadInfo and
        // NormalizePublishedState).
        bool can_skip_raw =
            resource.has_raw_data && !options.prefer_field_data &&
            !field->is_primary_key() && field_index_counts[field_id] == 1 &&
            (IsVector(info.field()) || !input.has_manifest());
        if (can_skip_raw) {
            const auto data_type = static_cast<DataType>(field->data_type());
            const auto parsed = ParseStructSubFieldPath(field->name());
            const std::optional<std::string> struct_name =
                parsed.has_value() ? std::optional<std::string>(parsed->first)
                                   : std::nullopt;
            can_skip_raw =
                !(input.external_collection() &&
                  data_type == DataType::VECTOR_ARRAY) &&
                CanIndexSkipRawFieldDataPolicy(
                    data_type,
                    field->element_nullable(),
                    struct_name,
                    [&](const std::string& name) {
                        return structs_with_non_vector_column.contains(name);
                    });
        }
        if (can_skip_raw) {
            skip_fields.insert(field_id);
        } else if (!options.prefer_field_data && field->is_function_output() &&
                   IsVector(info.field()) && bm25_outputs.contains(field_id)) {
            skip_fields.insert(field_id);
        }
    }

    struct FieldInspection {
        bool any_field_mmap = false;
        bool has_live_field = false;
        bool all_skipped = true;
        bool has_mmap_setting = false;
        bool mmap_enabled = false;
        bool has_vector = false;
        bool has_timestamp = false;
        bool has_array = false;
        uint64_t offset_bytes_per_row = 0;
        bool has_sparse = false;
        uint64_t vector_array_fields = 0;
        uint64_t vector_array_min_width = std::numeric_limits<uint64_t>::max();
        bool vector_array_nullable = false;
        bool has_string_or_json = false;
    };
    std::optional<FieldInspection> unknown_inspection;
    std::unordered_map<const proto::segcore::FieldBinlog*, DescriptorResidency>
        residency;
    if (projection_sources) {
        residency.reserve(projection_sources->size());
    }
    uint64_t default_scratch = 0;
    uint64_t eager_scratch = 0;
    uint64_t external_bytes = 0;
    CLoadResourceUsage external_resident{};
    for (int i = 0; i < input.fields_size(); ++i) {
        const auto default_it = defaults_by_field_index.find(i);
        const bool is_default = default_it != defaults_by_field_index.end();
        const auto& group = input.fields(i);
        uint64_t bytes = 0;
        uint64_t rows = 0;
        uint64_t max_file_bytes = 0;
        uint64_t max_file_rows = 0;
        for (const auto& log : group.binlogs()) {
            const auto memory = Nonnegative(log.memory_size());
            const auto size =
                memory != 0 ? memory : Nonnegative(log.log_size());
            const auto file_rows = Nonnegative(log.entries_num());
            bytes = SaturatingAdd(bytes, size);
            rows = SaturatingAdd(rows, file_rows);
            if (profile) {
                max_file_bytes = std::max(max_file_bytes, size);
                max_file_rows = std::max(max_file_rows, file_rows);
            }
        }
        // V3 descriptors can describe different columns of the same rows.
        if (options.projection_rows && !is_default) {
            rows = options.projection_rows;
        }
        const bool unknown_group_fields = input.storage_version() == 2 &&
                                          group.child_fields().empty() &&
                                          group.fieldid() < START_USER_FIELDID;
        FieldInspection inspection;
        auto& [any_field_mmap,
               has_live_field,
               all_skipped,
               has_mmap_setting,
               mmap_enabled,
               has_vector,
               has_timestamp,
               has_array,
               offset_bytes_per_row,
               has_sparse,
               vector_array_fields,
               vector_array_min_width,
               vector_array_nullable,
               has_string_or_json] = inspection;
        auto inspect = [&](int64_t field_id) {
            const auto it = fields.find(field_id);
            if (it == fields.end()) {
                return;
            }
            const auto& field = *it->second;
            has_live_field = true;
            all_skipped = all_skipped && skip_fields.count(field_id) != 0;
            auto field_mmap =
                GetBoolFromRepeatedKVs(field.type_params(), "mmap.enabled");
            if (const auto old =
                    options.retained_source_mmap.find(FieldId(field_id));
                old != options.retained_source_mmap.end()) {
                field_mmap = {true, old->second};
            } else if (!field_mmap.first) {
                field_mmap = collection_mmap;
            }
            any_field_mmap =
                any_field_mmap ||
                (field_mmap.first ? field_mmap.second
                                  : (IsVector(field) ? options.mmap_vector
                                                     : options.mmap_scalar));
            has_mmap_setting = has_mmap_setting || field_mmap.first;
            mmap_enabled = mmap_enabled || field_mmap.second;
            has_vector = has_vector || IsVector(field);
            has_timestamp = has_timestamp || field_id == 1;
            const auto type = static_cast<DataType>(field.data_type());
            has_string_or_json = has_string_or_json || IsStringOrJSON(type);
            if (!profile) {
                return;
            }
            has_array = has_array || type == DataType::ARRAY;
            const bool sparse = type == DataType::VECTOR_SPARSE_U32_F32;
            has_sparse = has_sparse || sparse;
            if (type == DataType::VECTOR_ARRAY) {
                ++vector_array_fields;
                vector_array_min_width = std::min(
                    vector_array_min_width, VectorArrayElementWidth(field));
                vector_array_nullable =
                    vector_array_nullable || field.element_nullable();
            }
            offset_bytes_per_row +=
                HasOffsets(field)
                    ? sizeof(uint32_t)
                    : (sparse ? sizeof(std::string_view) + sizeof(uint64_t)
                              : 0);
        };
        if (unknown_group_fields) {
            // shortcut: legacy V2 membership needs file I/O; reserve all possible
            // field scratch until resolved membership is supplied to admission.
            if (unknown_inspection) {
                inspection = *unknown_inspection;
            } else {
                for (const auto& [field_id, field] : fields) {
                    inspect(field_id);
                }
                has_live_field = true;
                all_skipped = false;
                has_timestamp = true;
                unknown_inspection = inspection;
            }
        } else if (group.child_fields().empty()) {
            inspect(group.fieldid());
        } else {
            for (const auto field_id : group.child_fields()) {
                inspect(field_id);
            }
        }
        if (!has_live_field || all_skipped) {
            continue;
        }
        if (has_timestamp) {
            usage.timestamp_memory_bytes = SaturatingAdd(
                usage.timestamp_memory_bytes, SaturatingMultiply(rows, 8u));
        }
        // Match the loader: one explicit true maps the whole column group.
        // With no explicit setting, any vector selects the vector default.
        const bool mmap =
            unknown_group_fields
                ? any_field_mmap
                : (has_mmap_setting ? mmap_enabled
                                    : (has_vector ? options.mmap_vector
                                                  : options.mmap_scalar));
        const bool external = input.external_collection() && !is_default;
        const auto factor = external ? 2.0 : options.string_json_memory_factor;
        const bool expand = !is_default && has_string_or_json && factor > 1 &&
                            std::isfinite(factor);
        uint64_t persistent_bytes = bytes;
        uint64_t resident = expand ? ExpandBytes(bytes, factor) : bytes;
        bool vortex = false;
        if (projection_sources && !external && !unknown_group_fields) {
            const auto found = projection_sources->find(&group);
            if (found != projection_sources->end() &&
                found->second.vortex_files) {
                vortex = true;
                persistent_bytes = resident =
                    found->second.vortex_files->EstimateBytes(bytes);
            } else if (found != projection_sources->end()) {
                persistent_bytes = resident = 0;
                for (const auto* source : found->second.descriptors) {
                    auto& descriptor =
                        residency.try_emplace(source, *source).first->second;
                    const auto charge =
                        descriptor.Charge(group, found->second, mmap);
                    persistent_bytes = SaturatingAdd(persistent_bytes, charge);
                    // The first string projection can follow an integer projection
                    // that already paid the shared descriptor's base cost.
                    if (!mmap && expand && (charge || !descriptor.expanded)) {
                        descriptor.expanded = true;
                        resident = SaturatingAdd(
                            resident,
                            ExpandBytes(descriptor.bytes, factor) -
                                descriptor.bytes);
                    }
                }
                resident = SaturatingAdd(resident, persistent_bytes);
            }
        }
        // A segment-wide sample cannot apportion bytes across heap and mmap
        // projections. Reserve both when both modes actually read data.
        const bool planned =
            external && (options.external_heap || options.external_mmap);
        const bool disk = planned ? options.external_mmap : mmap;
        const bool heap =
            planned ? options.external_heap : (!mmap || unknown_group_fields);
        if (disk) {
            usage.mmap_field_count = SaturatingAdd(usage.mmap_field_count, 1u);
        }
        // Stateless estimates include eventual residency. A prepared diff
        // must not count deferred external payload as a new allocation.
        const bool deferred = external && options.defer_external_payload;
        if (planned_raw_heap && !external && bytes && !is_default) {
            if (group.child_fields().empty()) {
                planned_raw_heap->emplace(FieldId(group.fieldid()), heap);
            } else {
                for (auto id : group.child_fields()) {
                    planned_raw_heap->emplace(FieldId(id), heap);
                }
            }
        }
        if (!deferred) {
            if (disk) {
                usage.final_disk_bytes =
                    SaturatingAdd(usage.final_disk_bytes, persistent_bytes);
            }
            // Unknown groups may also contain heap fields.
            if (heap) {
                usage.final_memory_bytes =
                    SaturatingAdd(usage.final_memory_bytes, resident);
            }
        }
        if (deferred || !profile) {
            continue;
        }
        if (disk) {
            result.max_disk_bytes =
                SaturatingAdd(result.max_disk_bytes, persistent_bytes);
        }
        if (heap) {
            result.max_memory_bytes =
                SaturatingAdd(result.max_memory_bytes, resident);
        }
        if (vortex) {
            // LoadVortexColumnGroup bypasses Arrow decoding and chunk writers.
            continue;
        }
        if (is_default) {
            // DefaultValueChunkTranslator builds one local Arrow cell at a
            // time. There is no binlog reader or parallel writer fan-out.
            const auto& [cell, retained, _] = *default_it->second;
            const auto scratch = SaturatingAdd(
                cell, mmap && cell != 0 ? limits.writer_buffer : 0);
            default_scratch = std::max(default_scratch, scratch);
            if (retained != 0) {
                auto& fixed = estimate->non_evictable;
                auto& retained_bytes =
                    mmap ? fixed.disk_bytes : fixed.memory_bytes;
                retained_bytes = SaturatingAdd(retained_bytes, retained);
                eager_scratch = std::max(eager_scratch, scratch);
            }
            continue;
        }
        if (external) {
            external_bytes = SaturatingAdd(external_bytes, bytes);
            if (heap) {
                external_resident.memory_bytes =
                    SaturatingAdd(external_resident.memory_bytes, resident);
            }
            if (disk) {
                external_resident.disk_bytes = SaturatingAdd(
                    external_resident.disk_bytes, persistent_bytes);
            }
            continue;
        }
        if (bytes == 0) {
            continue;
        }
        const auto version = input.storage_version();
        if (version != 2 && version != 3) {
            // V1 completed Arrow reads can queue outside the executor/budget.
            result.max_memory_bytes =
                SaturatingAdd(result.max_memory_bytes,
                              SaturatingMultiply(bytes, mmap ? 2u : 1u));
            continue;
        }
        const auto overhead_factor = has_array ? kArrayReadOverheadFactor : 1u;
        const auto max_cell_bytes = version == 2 ? max_file_bytes : bytes;
        // The Go pacer caps the sum across all admitted plans.
        result.read_scratch = SaturatingAdd(
            result.read_scratch, SaturatingMultiply(bytes, overhead_factor));
        uint64_t chunk_scratch_total = 0;
        uint64_t chunk_scratch_task = 0;
        if (offset_bytes_per_row != 0) {
            // Every cell adds a sentinel; without cell metadata, at most one
            // nonempty cell per row bounds the aggregate offset-vector bytes.
            const auto fallback =
                SaturatingMultiply(bytes, has_sparse ? 6u : 1u);
            const auto total_offsets =
                rows != 0 ? SaturatingMultiply(SaturatingMultiply(rows, 2u),
                                               offset_bytes_per_row)
                          : fallback;
            const auto max_cell_rows = version == 2 ? max_file_rows : rows;
            const auto max_offsets =
                max_cell_rows != 0
                    ? SaturatingMultiply(SaturatingAdd(max_cell_rows, 1u),
                                         offset_bytes_per_row)
                    : fallback;
            chunk_scratch_total = total_offsets;
            chunk_scratch_task = max_offsets;
        }
        if (vector_array_fields != 0) {
            // Pointer bytes follow vector width. Row offsets, logical lengths
            // and their capacities need at most 20 bytes per row including
            // per-cell sentinels. Nullable child offsets in Arrow account for
            // the extra validity scratch with another source-size reservation.
            const auto row_total =
                rows != 0 ? SaturatingMultiply(SaturatingMultiply(rows, 20u),
                                               vector_array_fields)
                          : SaturatingMultiply(bytes, 5u);
            const auto cell_rows = version == 2 ? max_file_rows : rows;
            const auto row_task =
                cell_rows != 0
                    ? SaturatingMultiply(
                          SaturatingAdd(SaturatingMultiply(cell_rows, 16u), 4u),
                          vector_array_fields)
                    : SaturatingMultiply(max_cell_bytes, 5u);
            chunk_scratch_total = SaturatingAdd(
                chunk_scratch_total,
                SaturatingAdd(
                    row_total,
                    SaturatingAdd(
                        VectorArrayPointerBytes(bytes, vector_array_min_width),
                        vector_array_nullable ? bytes : 0)));
            chunk_scratch_task = SaturatingAdd(
                chunk_scratch_task,
                SaturatingAdd(
                    row_task,
                    SaturatingAdd(VectorArrayPointerBytes(
                                      max_cell_bytes, vector_array_min_width),
                                  vector_array_nullable ? max_cell_bytes : 0)));
        }
        result.offset_bytes =
            SaturatingAdd(result.offset_bytes, chunk_scratch_total);
        result.largest_offset_task =
            std::max(result.largest_offset_task,
                     std::min(chunk_scratch_total, chunk_scratch_task));
        // Small per-Arrow-array descriptors and allocator overhead remain
        // approximate: metadata does not carry the Arrow array count. This is
        // admission accounting, not an exact upper bound on process RSS.
        if (mmap) {
            // Nonempty cells have positive rows and bytes; either bounds their count.
            auto& tasks = version == 3 && limits.async_load
                              ? result.async_mmap_writer_tasks
                              : result.sync_mmap_writer_tasks;
            tasks = SaturatingAdd(tasks, rows != 0 ? rows : bytes);
        }
    }
    if (!profile) {
        return usage;
    }
    // The sample covers the entire external payload. Only add the gap
    // for each backing, without offsetting it against indexes or defaults.
    const auto& floor = options.external_vortex_floor;
    auto apply_floor =
        [](uint64_t known, uint64_t sampled, uint64_t& added, uint64_t& peak) {
            if (known > sampled) {
                added = SaturatingAdd(added, known - sampled);
                peak = SaturatingAdd(peak, known - sampled);
            }
        };
    apply_floor(floor.memory_bytes,
                external_resident.memory_bytes,
                usage.final_memory_bytes,
                result.max_memory_bytes);
    apply_floor(floor.disk_bytes,
                external_resident.disk_bytes,
                usage.final_disk_bytes,
                result.max_disk_bytes);
    estimate->non_evictable.memory_bytes =
        SaturatingAdd(estimate->non_evictable.memory_bytes, eager_scratch);
    const auto private_memory =
        SaturatingAdd(result.PrivateMemory(limits), default_scratch);
    // Only streamed reads share an allowance across admissions.
    profile->added_usage = {usage.final_memory_bytes, usage.final_disk_bytes};
    profile->private_overhead = {
        private_memory - usage.final_memory_bytes,
        result.max_disk_bytes - usage.final_disk_bytes};
    // Keep the text-source fallback when no external sample was charged.
    if (planned_raw_heap && input.external_collection() && !external_bytes &&
        !floor.memory_bytes && !floor.disk_bytes) {
        planned_raw_heap->clear();
    }
    // The sample is the unexpanded payload, even for mmap and string groups.
    if (external_bytes && options.external_raw_data_factor > 1 &&
        std::isfinite(options.external_raw_data_factor)) {
        profile->private_overhead.memory_bytes = SaturatingAdd(
            profile->private_overhead.memory_bytes,
            ExpandBytes(external_bytes, options.external_raw_data_factor - 1));
    }
    profile->shared_overhead = {result.read_scratch, 0};
    return usage;
}

uint64_t
ReadWorkers(bool async_load, uint64_t sync_workers, uint64_t slots) {
    const auto workers =
        async_load ? std::numeric_limits<uint64_t>::max() : sync_workers;
    return slots == 0 ? workers : std::min(workers, slots);
}

RuntimeLimits
GetRuntimeLimits(int64_t storage_version) {
    auto& admission = cachinglayer::LoadAdmissionController::GetInstance();
    const bool async_load = storage::LoadAsyncReadEnabled();
    const auto slots = admission.CapacitySlots();
    // V2 still finalizes on synchronous load workers.
    const bool uses_sync_workers = !async_load || storage_version == 2;
    const auto sync_workers =
        uses_sync_workers ? static_cast<uint64_t>(std::max<int64_t>(
                                1, ThreadPools::GetLoadExecutorWorkers()))
                          : 0;
    const auto workers = ReadWorkers(async_load, sync_workers, slots);
    const auto async_workers =
        async_load
            ? static_cast<uint64_t>(storage::GetAsyncLoadThreadPoolSize())
            : 0;
    const auto local_workers =
        async_load ? storage::LocalFileIOPool::GetInstance().GetWorkerCount()
                   : 0;
    return {workers,
            storage::FileWriter::GetBufferSize(),
            async_load,
            sync_workers,
            local_workers != 0 ? local_workers : async_workers,
            SaturatingAdd(sync_workers,
                          SaturatingAdd(async_workers, local_workers))};
}

}  // namespace

CLoadResourceUsage
SharedLoadOverheadLimit() {
    auto& admission = cachinglayer::LoadAdmissionController::GetInstance();
    const bool async_load = storage::LoadAsyncReadEnabled();
    const auto sync_workers =
        async_load
            ? 0
            : std::max<int64_t>(1, ThreadPools::GetLoadExecutorWorkers());
    const auto workers =
        ReadWorkers(async_load, sync_workers, admission.CapacitySlots());
    // V2 still uses synchronous batches in async mode. V3 windows are
    // sized by payload, but ARRAY reads can charge twice that in memory.
    // An oversized cell can exceed either target.
    uint64_t per_worker = FieldDataLoadBatchTargetBytes();
    if (async_load) {
        const uint64_t window = storage::LoadFieldDataReadWindowSizeBytes();
        per_worker = std::max(
            per_worker, SaturatingMultiply(window, kArrayReadOverheadFactor));
    }
    const auto bytes = SaturatingMultiply(workers, per_worker);
    const uint64_t budget = admission.CapacityBytes();
    return {budget == 0 ? bytes : std::min(bytes, budget), 0};
}

std::vector<SegmentResourceUsage>
EstimateSegmentResources(const proto::cgo::BatchLoadResourceRequest& request,
                         double string_json_memory_factor) {
    std::vector<SegmentResourceUsage> result;
    const EstimateOptions options{
        request.mmap_scalar_field(),
        request.mmap_vector_field(),
        request.prefer_field_data_when_index_has_raw_data(),
        string_json_memory_factor};
    result.reserve(request.segments_size());
    for (const auto& input : request.segments()) {
        result.push_back(EstimateSegment(input, options));
    }
    return result;
}

std::vector<SegmentResourceUsage>
EstimateSegmentResourcesWithDefaultFieldIndicesForTesting(
    const proto::cgo::BatchLoadResourceRequest& request,
    std::span<const int> default_field_indices,
    double string_json_memory_factor) {
    std::vector<DefaultBuffers> defaults;
    defaults.reserve(default_field_indices.size());
    for (const int idx : default_field_indices) {
        defaults.push_back({0, 0, idx});
    }
    std::vector<SegmentResourceUsage> result;
    const EstimateOptions options{
        request.mmap_scalar_field(),
        request.mmap_vector_field(),
        request.prefer_field_data_when_index_has_raw_data(),
        string_json_memory_factor};
    result.reserve(request.segments_size());
    for (const auto& input : request.segments()) {
        result.push_back(
            EstimateSegment(input, options, {}, nullptr, nullptr, defaults));
    }
    return result;
}

// EstimateSegmentResources reports eventual residency for QC autoscaling.
// QN admission instead charges the work selected for one prepared LoadDiff.
//
// - added_usage covers new raw fields, defaults, indexes (including text
//   and JSON stats), and struct offsets. Replaced resources may still be live.
// - private_overhead covers per-plan scratch, including external reads and
//   local index builds. shared_overhead records uncapped streaming demand.
// - non_evictable identifies the subset of these costs that
//   survives tiered filtering. Never add it again to the full estimate.
// - Timestamps and interim index inputs are separate so Go can apply the
//   admission policy. Go also reserves stats and delta logs outside the plan.
LoadDiffResourceEstimate
EstimateLoadDiffResources(const SegmentLoadInfo& target,
                          const LoadDiff& diff,
                          const SealedFieldLayoutPtr& fields,
                          CSegmentLoadEstimateOptions options) {
    if (!diff.HasChanges()) {
        return {};
    }
    std::unordered_map<FieldId, bool> planned_raw_heap;
    const bool builds_text = !diff.text_indexes_to_create.empty();
    const auto [scalar_mmap, vector_mmap] = diff.field_mmap_defaults;
    const auto& metadata = target.GetProto();
    const auto& supplied = metadata.binlog_paths().empty()
                               ? metadata.estimate_column_groups()
                               : metadata.binlog_paths();
    proto::cgo::SegmentLoadResources input;
    input.set_storage_version(target.GetStorageVersion());
    input.set_external_collection(fields->is_external_collection());
    input.set_has_manifest(target.HasManifestPath());
    // External size samples describe the whole segment. Charge them unless
    // every physical projection can defer reading its payload.
    EstimateOptions estimate_options{scalar_mmap,
                                     vector_mmap,
                                     /*prefer_field_data=*/true,
                                     options.string_json_memory_factor,
                                     options.external_raw_data_factor};
    for (const auto& [name, build] : diff.struct_offsets_to_build) {
        if (build.source && build.retained_source_mmap.has_value()) {
            estimate_options.retained_source_mmap.emplace(
                *build.source, *build.retained_source_mmap);
        }
    }
    for (const auto& [id, build] : diff.text_indexes_to_create) {
        if (build.retained_source_mmap &&
            !diff.default_field_policies.contains(id)) {
            estimate_options.retained_source_mmap.emplace(
                id, *build.retained_source_mmap);
        }
    }
    if (diff.load_external_manifest) {
        bool reads = false;
        for (const auto& [id, mmap] : estimate_options.retained_source_mmap) {
            reads = true;
            estimate_options.external_heap |= !mmap;
            estimate_options.external_mmap |= mmap;
        }
        diff.ForEachColumnGroup([&](const auto& action) {
            if (action.defer_payload) {
                return;
            }
            reads = true;
            if (builds_text) {
                for (auto id : action.field_ids) {
                    planned_raw_heap.emplace(id,
                                             !action.policy.fields.enable_mmap);
                }
            }
            estimate_options.external_heap |= !action.policy.fields.enable_mmap;
            estimate_options.external_mmap |= action.policy.fields.enable_mmap;
        });
        estimate_options.defer_external_payload = !reads;
    }
    // Use the captured layout, not a later Go collection schema snapshot.
    auto* schema = input.mutable_schema();
    schema->mutable_fields()->Reserve(fields->get_field_ids().size());
    for (const auto id : fields->get_field_ids()) {
        auto* field = schema->add_fields();
        *field = (*fields)[id].ToProto();
        field->set_is_function_output(fields->is_function_output(id));
        const auto [has_mmap, mmap] = fields->MmapEnabled(id);
        if (has_mmap) {
            auto* setting = field->add_type_params();
            setting->set_key("mmap.enabled");
            setting->set_value(mmap ? "true" : "false");
        }
    }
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
                auto* info = input.add_indexes();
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
            }
        }
    };
    // TODO(plan): Capture whether a retained scalar slot used for text
    // construction still needs materialization. It has no load action here.
    add_indexes(diff.indexes_to_load);
    add_indexes(diff.indexes_to_replace);
    // A descriptor may serve several projections. Leave paths and other file
    // metadata in the plan and copy only the numbers used by EstimateSegment.
    using Binlog = proto::segcore::FieldBinlog;
    auto append_sizes = [](Binlog& dst, const Binlog& src) {
        if (dst.binlogs().empty()) {
            dst.mutable_binlogs()->Reserve(src.binlogs_size());
        }
        for (const auto& log : src.binlogs()) {
            auto* size = dst.add_binlogs();
            size->set_entries_num(log.entries_num());
            size->set_memory_size(log.memory_size());
            size->set_log_size(log.log_size());
        }
    };
    ProjectionSources projection_sources;
    const auto pk = fields->get_primary_field_id();
    const bool builds_pk =
        !diff.pk_index_warmup.empty() &&
        (input.storage_version() < 2 || diff.pk_index_warmup == "sync");
    auto add_binlog = [&](const auto& entry) {
        const auto& [ids, binlog] = entry;
        auto* group = input.add_fields();
        group->set_fieldid(binlog.fieldid());
        append_sizes(*group, binlog);
        for (const auto id : ids) {
            group->add_child_fields(id.get());
        }
        return group;
    };
    // A V2 descriptor may be split between new and replaced children.
    // Match the original descriptors before charging disjoint projections.
    std::unordered_map<int64_t, std::pair<const Binlog*, const Binlog*>> loads;
    const bool split =
        input.storage_version() == 2 && !diff.binlogs_to_replace.empty();
    if (split) {
        loads.reserve(diff.binlogs_to_load.size());
    }
    for (const auto& entry : diff.binlogs_to_load) {
        auto* group = add_binlog(entry);
        if (split && entry.second.child_fields_size() > 1) {
            loads.try_emplace(group->fieldid(), &entry.second, group);
        }
    }
    for (const auto& entry : diff.binlogs_to_replace) {
        auto* group = add_binlog(entry);
        const auto it = loads.find(group->fieldid());
        if (it == loads.end()) {
            continue;
        }
        const auto& [source, loaded] = it->second;
        if (google::protobuf::util::MessageDifferencer::Equals(*source,
                                                               entry.second)) {
            projection_sources[loaded].descriptors = {source};
            projection_sources[group].descriptors = {source};
        }
    }

    // Keep whole-group sizes for each reader. Track descriptor identities so
    // disjoint projections can share their persistent allowance.
    std::unordered_map<int64_t, const proto::segcore::FieldBinlog*>
        groups_by_id;
    if (!diff.load_external_manifest && diff.HasColumnGroupActions()) {
        groups_by_id.reserve(supplied.size());
        for (const auto& group : supplied) {
            // Preserve the first matching descriptor for duplicate IDs.
            groups_by_id.try_emplace(group.fieldid(), &group);
        }
    }
    std::unordered_map<int64_t, std::unordered_set<int64_t>> members_by_group;
    // Resolve membership when an ID lookup misses or names a different projection.
    std::optional<std::unordered_map<int64_t, std::vector<int>>>
        groups_by_field;
    std::vector<int> matched_groups;
    // Building an index can read through a proxy without removing it.
    uint64_t proxy_bytes = 0;
    uint64_t coverage_scratch = 0;
    diff.ForEachColumnGroup([&](const auto& action) {
        if (diff.load_external_manifest) {
            // PrepareExternalColumnGroups emits one action per physical
            // Vortex group, even for mixed warmup policies.
            const auto files = EstimateVortexFiles(
                target, diff, action, proxy_bytes, coverage_scratch);
            if (files && !action.defer_payload) {
                auto& floor = estimate_options.external_vortex_floor;
                auto& bytes = action.policy.fields.enable_mmap
                                  ? floor.disk_bytes
                                  : floor.memory_bytes;
                bytes = SaturatingAdd(bytes, files->bytes);
            }
        }
        if (action.policy.lazy_materialization) {
            // shortcut: refine the per-projection allowance with measured allocations.
            proxy_bytes = SaturatingAdd(
                proxy_bytes,
                SaturatingAdd(4096 + sizeof(ChunkedColumnGroup),
                              SaturatingMultiply(action.field_ids.size(),
                                                 sizeof(ProxyChunkColumn) +
                                                     2 * sizeof(FieldMeta))));
        }
    });
    std::vector<FieldId> unknown_group_fields;
    bool unknown_heap = false;
    uint64_t unknown_mmap_count = 0;
    uint64_t unknown_bytes = 0;
    bool unknown_has_mmap_setting = false;
    bool unknown_explicit_mmap = false;
    bool unknown_vector = false;
    const auto projection_rows = Nonnegative(target.GetNumOfRows());
    auto field_bytes = [&](FieldId id) -> uint64_t {
        if (!fields->has_field(id)) {
            return 0;
        }
        const auto& field = (*fields)[id];
        return SaturatingMultiply(projection_rows, FallbackFieldWidth(field));
    };
    auto set_projection_size = [&](Binlog& group, uint64_t bytes) {
        auto* log = group.add_binlogs();
        log->set_entries_num(projection_rows);
        log->set_memory_size(
            std::min<uint64_t>(bytes, std::numeric_limits<int64_t>::max()));
    };
    // V3 readers use the descriptor total. Keep a single stable source per
    // descriptor so disjoint projections share residency without copying files.
    std::unordered_map<const Binlog*, Binlog> summaries;
    std::unordered_map<FieldId, Binlog> missing_fields;
    auto sized_descriptor = [&](const Binlog& src) -> const Binlog& {
        if (const auto it = summaries.find(&src); it != summaries.end()) {
            return it->second;
        }
        bool missing = src.binlogs().empty();
        uint64_t known = 0;
        uint64_t rows = 0;
        for (const auto& log : src.binlogs()) {
            const auto size =
                log.memory_size() != 0 ? log.memory_size() : log.log_size();
            missing |= size <= 0;
            known = SaturatingAdd(known, Nonnegative(size));
            rows = SaturatingAdd(rows, Nonnegative(log.entries_num()));
        }
        // V2 needs per-file maxima. Keep the original if a signed proto
        // counter cannot represent the sum losslessly.
        if (!missing &&
            (input.storage_version() != 3 || src.binlogs_size() == 1 ||
             known > std::numeric_limits<int64_t>::max() ||
             rows > std::numeric_limits<int64_t>::max())) {
            return src;
        }
        auto& dst = summaries.try_emplace(&src).first->second;
        dst.set_fieldid(src.fieldid());
        if (!missing) {
            *dst.mutable_child_fields() = src.child_fields();
            auto* log = dst.add_binlogs();
            log->set_entries_num(rows);
            log->set_memory_size(known);
            return dst;
        }
        uint64_t bytes = 0;
        if (src.child_fields().empty()) {
            bytes = field_bytes(FieldId(src.fieldid()));
        } else {
            std::unordered_set<int64_t> seen;
            for (auto id : src.child_fields()) {
                if (seen.insert(id).second) {
                    dst.add_child_fields(id);
                    bytes = SaturatingAdd(bytes, field_bytes(FieldId(id)));
                }
            }
        }
        set_projection_size(dst, std::max(known, bytes));
        return dst;
    };
    if (input.storage_version() == 3 && !diff.load_external_manifest) {
        estimate_options.projection_rows = projection_rows;
    }
    auto add_projection = [&](std::optional<int> group_id,
                              std::span<const FieldId> ids,
                              std::optional<VortexFiles> vortex_files =
                                  std::nullopt) {
        const auto found =
            group_id ? groups_by_id.find(*group_id) : groups_by_id.end();
        const proto::segcore::FieldBinlog* source =
            found == groups_by_id.end() ? nullptr : found->second;
        // Diff keys are manifest positions, whereas descriptor IDs may be
        // persistent group or field IDs. Numeric equality is insufficient.
        if (source) {
            const auto& members = source->child_fields();
            const std::unordered_set<int64_t>* indexed_members = nullptr;
            if (!members.empty()) {
                if (members_by_group.empty()) {
                    members_by_group.reserve(groups_by_id.size());
                }
                auto [it, inserted] = members_by_group.try_emplace(*group_id);
                if (inserted) {
                    it->second.reserve(members.size());
                    it->second.insert(members.begin(), members.end());
                }
                indexed_members = &it->second;
            }
            if (!std::all_of(ids.begin(), ids.end(), [&](FieldId id) {
                    return indexed_members ? indexed_members->contains(id.get())
                                           : source->fieldid() == id.get();
                })) {
                source = nullptr;
            }
        }
        Projection projection;
        projection.vortex_files = vortex_files;
        auto& descriptors = projection.descriptors;
        if (source) {
            source = &sized_descriptor(*source);
            descriptors.push_back(source);
        }
        proto::segcore::FieldBinlog fallback;
        if (!source) {
            // Legacy metadata can be keyed by field rather than group.
            if (!groups_by_field) {
                groups_by_field.emplace();
                groups_by_field->reserve(fields->get_field_ids().size());
                for (int i = 0; i < supplied.size(); ++i) {
                    const auto& candidate = supplied.Get(i);
                    if (candidate.child_fields().empty()) {
                        (*groups_by_field)[candidate.fieldid()].push_back(i);
                    } else {
                        for (const auto id : candidate.child_fields()) {
                            (*groups_by_field)[id].push_back(i);
                        }
                    }
                }
            }
            auto& covered = projection.fields;
            covered.reserve(ids.size());
            matched_groups.clear();
            for (const auto id : ids) {
                const auto found = groups_by_field->find(id.get());
                if (found != groups_by_field->end()) {
                    covered.insert(id.get());
                    matched_groups.insert(matched_groups.end(),
                                          found->second.begin(),
                                          found->second.end());
                }
            }
            // Preserve descriptor order and count each descriptor once,
            // even if several projected fields belong to it.
            std::sort(matched_groups.begin(), matched_groups.end());
            matched_groups.erase(
                std::unique(matched_groups.begin(), matched_groups.end()),
                matched_groups.end());
            descriptors.reserve(matched_groups.size());
            for (const auto i : matched_groups) {
                descriptors.push_back(&sized_descriptor(supplied.Get(i)));
                append_sizes(fallback, *descriptors.back());
            }
            if (!covered.empty() && covered.size() != ids.size()) {
                // Preserve known sizes and fill only gaps in this projection.
                for (const auto id : ids) {
                    if (!covered.insert(id.get()).second) {
                        continue;
                    }
                    auto [it, inserted] = missing_fields.try_emplace(id);
                    if (inserted) {
                        it->second.set_fieldid(id.get());
                        set_projection_size(it->second, field_bytes(id));
                    }
                    descriptors.push_back(&it->second);
                    append_sizes(fallback, it->second);
                }
            } else if (covered.empty() && !supplied.empty() &&
                       !projection.vortex_files) {
                unknown_group_fields.insert(
                    unknown_group_fields.end(), ids.begin(), ids.end());
                bool has_setting = false;
                bool enabled = false;
                bool vector = false;
                for (const auto id : ids) {
                    const auto old =
                        estimate_options.retained_source_mmap.find(id);
                    const auto [has_mmap, mmap] =
                        old == estimate_options.retained_source_mmap.end()
                            ? fields->MmapEnabled(id)
                            : std::pair{true, old->second};
                    has_setting = has_setting || has_mmap;
                    enabled = enabled || mmap;
                    vector = vector ||
                             IsVectorDataType((*fields)[id].get_data_type());
                }
                const bool mmap = has_setting
                                      ? enabled
                                      : (vector ? vector_mmap : scalar_mmap);
                unknown_mmap_count += mmap;
                unknown_heap = unknown_heap || !mmap;
                unknown_has_mmap_setting =
                    unknown_has_mmap_setting || has_setting;
                unknown_explicit_mmap = unknown_explicit_mmap || enabled;
                unknown_vector = unknown_vector || vector;
                return;
            }
            if (fallback.binlogs().empty()) {
                uint64_t bytes = 0;
                for (const auto id : ids) {
                    bytes = SaturatingAdd(bytes, field_bytes(id));
                }
                set_projection_size(fallback, bytes);
            }
        }
        auto* group = input.add_fields();
        if (source) {
            append_sizes(*group, *source);
        } else {
            group->Swap(&fallback);
        }
        if (!descriptors.empty() || projection.vortex_files) {
            projection_sources.emplace(group, std::move(projection));
        }
        group->set_fieldid(group_id ? *group_id : ids.front().get());
        for (const auto id : ids) {
            group->add_child_fields(id.get());
        }
    };
    auto add_groups = [&](const auto& entries) {
        for (const auto& entry : entries) {
            const auto files = EstimateVortexFiles(
                target, diff, entry, proxy_bytes, coverage_scratch);
            if (!entry.defer_payload) {
                add_projection(entry.group_id, entry.field_ids, files);
            }
        }
    };
    if (!diff.load_external_manifest) {
        add_groups(diff.column_groups_to_load);
        add_groups(diff.column_groups_to_replace);
        // Only preparation can guarantee that payload reads are deferred.
        add_groups(diff.column_groups_to_lazyload);
        add_groups(diff.column_groups_to_lazyreplace);
        // Offset and text builds can scan a cold proxy without a load action.
        for (const auto& [id, mmap] : estimate_options.retained_source_mmap) {
            add_projection(std::nullopt, std::span(&id, 1));
        }
    }
    if (!unknown_group_fields.empty()) {
        // Unknown group membership shares one conservative whole-input fallback,
        // rather than charging every supplied binlog for every missing group.
        auto* group = input.add_fields();
        for (const auto& descriptor : supplied) {
            const auto& candidate = sized_descriptor(descriptor);
            append_sizes(*group, candidate);
            for (const auto& log : candidate.binlogs()) {
                unknown_bytes = SaturatingAdd(
                    unknown_bytes,
                    Nonnegative(log.memory_size() != 0 ? log.memory_size()
                                                       : log.log_size()));
            }
        }
        std::sort(unknown_group_fields.begin(), unknown_group_fields.end());
        unknown_group_fields.erase(std::unique(unknown_group_fields.begin(),
                                               unknown_group_fields.end()),
                                   unknown_group_fields.end());
        uint64_t projected = 0;
        for (const auto id : unknown_group_fields) {
            group->add_child_fields(id.get());
            projected = SaturatingAdd(projected, field_bytes(id));
        }
        // The supplied descriptors may cover only unrelated fields.
        if (projected > unknown_bytes) {
            unknown_bytes = projected;
            group->clear_binlogs();
            set_projection_size(*group, unknown_bytes);
        }
    }
    if (diff.load_external_manifest) {
        projection_sources.clear();
        input.clear_fields();
        // Compacted external metadata can retain just the sampled row width.
        auto add_external_projection = [&](auto* group) {
            for (const auto& [id, mmap] :
                 estimate_options.retained_source_mmap) {
                group->add_child_fields(id.get());
            }
            diff.ForEachColumnGroup([&](const auto& action) {
                if (!action.defer_payload) {
                    for (auto id : action.field_ids) {
                        group->add_child_fields(id.get());
                    }
                }
            });
        };
        if (supplied.empty() && !estimate_options.defer_external_payload &&
            target.GetEstimatedBytesPerRow() > 0) {
            auto* group = input.add_fields();
            add_external_projection(group);
            auto* log = group->add_binlogs();
            log->set_entries_num(target.GetNumOfRows());
            const auto bytes = SaturatingMultiply(
                Nonnegative(target.GetNumOfRows()),
                Nonnegative(target.GetEstimatedBytesPerRow()));
            log->set_memory_size(
                std::min<uint64_t>(bytes, std::numeric_limits<int64_t>::max()));
        }
        input.mutable_fields()->Reserve(supplied.size());
        for (const auto& source : supplied) {
            auto* group = input.add_fields();
            group->set_fieldid(source.fieldid());
            *group->mutable_child_fields() = source.child_fields();
            if (source.child_fields().empty() &&
                !fields->has_field(FieldId(source.fieldid()))) {
                add_external_projection(group);
            }
            append_sizes(*group, source);
        }
    }
    uint64_t default_metadata = 0;
    std::vector<DefaultBuffers> defaults;
    defaults.reserve(diff.fields_to_fill_default.size());
    for (const auto id : diff.fields_to_fill_default) {
        const auto& field = (*fields)[id];
        const int field_index = input.fields_size();
        auto* group = input.add_fields();
        group->set_fieldid(id.get());
        auto* log = group->add_binlogs();
        log->set_entries_num(target.GetNumOfRows());
        // Sparse defaults are empty; include a descriptor per row.
        const auto width = IsSparseFloatVectorDataType(field.get_data_type())
                               ? sizeof(std::string_view)
                               : field.get_sizeof();
        const auto rows = Nonnegative(target.GetNumOfRows());
        auto bytes = SaturatingMultiply(rows, width);
        const bool struct_child =
            field.is_element_nullable() && GetStructNameForArrayField(field);
        if (field.get_data_type() == DataType::VECTOR_ARRAY &&
            field.is_nullable() && !field.has_default_value() &&
            !struct_child) {
            // Null arrays use one cell with row offsets/lengths and no vectors.
            // Match VectorArrayChunkWriter, including its terminal offset.
            const uint64_t words_per_row = field.is_element_nullable() ? 3 : 2;
            bytes = SaturatingAdd(
                SaturatingMultiply(
                    SaturatingAdd(SaturatingMultiply(rows, words_per_row), 1u),
                    sizeof(uint32_t)),
                SaturatingAdd((rows + 7) / 8, MMAP_ARRAY_PADDING));
        }
        constexpr uint64_t cell_target =
            storagev1translator::DefaultValueChunkTranslator::kTargetCellBytes;
        // Vector defaults use a single cell. Scalar cells target 64 KiB.
        uint64_t cell_bytes = IsVectorDataType(field.get_data_type())
                                  ? bytes
                                  : std::min(bytes, cell_target);
        // The translator reuses its primary buffer across cells. Only a
        // different-sized tail with its own layout needs another buffer.
        uint64_t retained = cell_bytes;
        const bool geometry = field.get_data_type() == DataType::GEOMETRY;
        if (IsOrdinaryVectorDataType(field.get_data_type()) &&
            !IsSparseFloatVectorDataType(field.get_data_type()) &&
            field.is_nullable() && !field.has_default_value()) {
            // NullableVectorChunkWriter keeps only valid payloads. Arrow's
            // temporary BinaryArray still needs offsets and a validity bitmap.
            retained = (rows + 7) / 8;
            cell_bytes = SaturatingAdd(
                retained, SaturatingMultiply(rows + 1, sizeof(int32_t)));
        } else if (field.is_string() || geometry) {
            uint64_t value_bytes = 0;
            if (field.has_default_value()) {
                const auto& value = *field.default_value();
                value_bytes = geometry ? value.bytes_data().size()
                                       : value.string_data().size();
            }
            const auto padding =
                geometry ? MMAP_GEOMETRY_PADDING : MMAP_STRING_PADDING;
            const auto rows_per_cell = std::max<uint64_t>(
                1, cell_target / SaturatingAdd(value_bytes, 1u));
            const auto buffer_bytes = [&](uint64_t n) -> uint64_t {
                if (!n) {
                    return 0;
                }
                return SaturatingAdd(
                    SaturatingMultiply(n, value_bytes),
                    (n + 1) * sizeof(uint32_t) + padding +
                        (field.is_nullable() ? (n + 7) / 8 : 0));
            };
            const auto full_cells = rows / rows_per_cell;
            const auto tail = buffer_bytes(rows % rows_per_cell);
            const auto primary = full_cells ? buffer_bytes(rows_per_cell) : 0;
            // Long defaults can create one cell per row. The translator keeps
            // row boundaries and a virtual-to-physical map even with mmap.
            if (rows > rows_per_cell) {
                const auto cells = full_cells + (tail != 0);
                const auto virtual_rows = std::bit_floor(rows / cells);
                const auto virtual_cells = 1 + (rows - 1) / virtual_rows;
                default_metadata = SaturatingAdd(
                    default_metadata,
                    SaturatingMultiply(
                        SaturatingAdd(full_cells + 2, virtual_cells),
                        sizeof(int64_t)));
            }
            retained = SaturatingAdd(primary, tail);
            cell_bytes = std::max(primary, tail);
        } else if (struct_child) {
            // Only a local text build scans the deferred child during load.
            cell_bytes = retained = 0;
            if (const auto it = diff.text_indexes_to_create.find(id);
                it != diff.text_indexes_to_create.end()) {
                const auto& count = it->second.element_count;
                const auto elements =
                    count ? *count : TextDocumentCount(field, rows);
                const auto buffers =
                    StructTextDefaultBuffers(field, rows, elements);
                cell_bytes = buffers.cell;
                retained = buffers.retained;
            }
        } else if (!IsVectorDataType(field.get_data_type())) {
            if (IsVariableDataType(field.get_data_type())) {
                // shortcut: bound variable primary and tail until their exact
                // encoded layouts are available during preparation.
                retained = std::min(bytes, 2 * cell_target);
            } else if (field.is_nullable() && width > 0) {
                const auto per_cell =
                    std::max<uint64_t>(1, cell_target / width);
                const auto primary_rows = std::min(rows, per_cell);
                const auto tail_rows = rows > per_cell ? rows % per_cell : 0;
                cell_bytes = primary_rows * width + (primary_rows + 7) / 8;
                retained = cell_bytes + tail_rows * width + (tail_rows + 7) / 8;
            }
        }
        // Text builds account for logical values separately. Repeated cells
        // here reference the same primary buffer in both admission modes.
        defaults.push_back({cell_bytes, retained, field_index});
        log->set_memory_size(
            std::min<uint64_t>(retained, std::numeric_limits<int64_t>::max()));
    }
    LoadDiffResourceEstimate profile;
    auto& result = profile.resources;
    // The diff already selected raw projections, including raw-capable indexes.
    result = EstimateSegment(input,
                             estimate_options,
                             GetRuntimeLimits(input.storage_version()),
                             &profile,
                             &projection_sources,
                             defaults,
                             builds_text ? &planned_raw_heap : nullptr);
    // Offset and text builds may scan siblings in the same sparse file.
    std::unordered_set<FieldId> charged_vortex_groups;
    auto charge_vortex = [&](const RetainedVortexSource& source) {
        if (charged_vortex_groups.insert(source.group_key).second) {
            auto& added = profile.profile.added_usage;
            auto& bytes = source.mmap ? added.disk_bytes : added.memory_bytes;
            bytes = SaturatingAdd(bytes, source.file_bytes);
        }
    };
    for (const auto& [name, build] : diff.struct_offsets_to_build) {
        if (build.retained_vortex) {
            charge_vortex(*build.retained_vortex);
        }
    }
    for (const auto& [id, build] : diff.text_indexes_to_create) {
        if (build.retained_vortex &&
            !diff.default_field_policies.contains(id)) {
            charge_vortex(*build.retained_vortex);
        }
    }
    if (builds_pk && pk) {
        // V1 pins explicitly. Grouped storage can build during synchronous warmup.
        const auto type = (*fields)[*pk].get_data_type();
        const auto rows = target.GetNumOfRows();
        LoadResourceRequest cost{};
        cost.final_memory_cost =
            storagev2translator::PkIndexTranslator::EstimateBytes(
                type, rows, diff.pk_index_sorted);
        cost.max_memory_cost = cost.final_memory_cost;
        if (type == DataType::INT64) {
            const auto scratch =
                SaturatingMultiply(Nonnegative(rows), sizeof(int64_t));
            cost.max_memory_cost = SaturatingAdd(cost.max_memory_cost, scratch);
            auto& fixed = profile.non_evictable.memory_bytes;
            fixed = SaturatingAdd(fixed, scratch);
        }
        AddIndexCosts(profile, cost);
    }
    // The plan already decided which interim indexes need construction.
    if (!diff.interim_indexes_to_build.empty()) {
        std::unordered_set<int64_t> interim_fields;
        for (const auto& ids : diff.interim_indexes_to_build) {
            for (const auto id : ids) {
                interim_fields.insert(id.get());
            }
        }
        uint64_t interim_bytes = 0;
        std::unordered_map<const proto::segcore::FieldBinlog*,
                           DescriptorResidency>
            interim_sources;
        interim_sources.reserve(projection_sources.size());
        for (const auto& group : input.fields()) {
            const bool builds_interim =
                group.child_fields().empty()
                    ? interim_fields.contains(group.fieldid())
                    : std::any_of(group.child_fields().begin(),
                                  group.child_fields().end(),
                                  [&](int64_t id) {
                                      return interim_fields.contains(id);
                                  });
            if (builds_interim) {
                if (const auto sources = projection_sources.find(&group);
                    sources != projection_sources.end()) {
                    for (const auto* source : sources->second.descriptors) {
                        auto [it, inserted] =
                            interim_sources.try_emplace(source, *source);
                        interim_bytes =
                            SaturatingAdd(interim_bytes,
                                          it->second.Charge(group,
                                                            sources->second,
                                                            false,
                                                            &interim_fields));
                    }
                    continue;
                }
                // Unshared binlogs and synthetic fallbacks pay their full size.
                for (const auto& log : group.binlogs()) {
                    interim_bytes = SaturatingAdd(
                        interim_bytes,
                        Nonnegative(log.memory_size() != 0 ? log.memory_size()
                                                           : log.log_size()));
                }
            }
        }
        result.interim_index_bytes = interim_bytes;
    }
    if (!unknown_group_fields.empty()) {
        const bool aggregated_mmap =
            unknown_has_mmap_setting
                ? unknown_explicit_mmap
                : (unknown_vector ? vector_mmap : scalar_mmap);
        result.mmap_field_count =
            SaturatingAdd(result.mmap_field_count,
                          unknown_mmap_count - (aggregated_mmap ? 1u : 0u));
        if (unknown_heap && unknown_mmap_count != 0 &&
            !estimate_options.defer_external_payload) {
            // The aggregated projection accounts for one storage mode; unknown
            // mixed projections need the same byte allowance in the other mode.
            if (aggregated_mmap) {
                if (options.string_json_memory_factor > 1 &&
                    std::any_of(unknown_group_fields.begin(),
                                unknown_group_fields.end(),
                                [&](auto id) {
                                    return IsStringOrJSON(
                                        (*fields)[id].get_data_type());
                                })) {
                    unknown_bytes = ExpandBytes(
                        unknown_bytes, options.string_json_memory_factor);
                }
                profile.profile.added_usage.memory_bytes = SaturatingAdd(
                    profile.profile.added_usage.memory_bytes, unknown_bytes);
            } else {
                profile.profile.added_usage.disk_bytes = SaturatingAdd(
                    profile.profile.added_usage.disk_bytes, unknown_bytes);
            }
        }
    }
    if (proxy_bytes != 0) {
        // Field names/type parameters are copied into lazy translator contexts.
        proxy_bytes = SaturatingAdd(
            proxy_bytes, SaturatingMultiply(schema->ByteSizeLong(), 2u));
    }
    const auto metadata_bytes = SaturatingAdd(proxy_bytes, default_metadata);
    profile.profile.added_usage.memory_bytes =
        SaturatingAdd(profile.profile.added_usage.memory_bytes, metadata_bytes);
    auto& private_memory = profile.profile.private_overhead.memory_bytes;
    private_memory = SaturatingAdd(private_memory, coverage_scratch);
    // Tiered admission uses non_evictable instead of added + private.
    profile.non_evictable.memory_bytes =
        SaturatingAdd(profile.non_evictable.memory_bytes,
                      SaturatingAdd(metadata_bytes, coverage_scratch));
    EstimateTextIndexActions(supplied,
                             planned_raw_heap,
                             target,
                             diff,
                             *fields,
                             options.text_index_expansion,
                             profile);
    EstimateJsonStatsActions(
        target, diff, options.json_stats_expansion, profile);
    if (!diff.struct_offsets_to_build.empty()) {
        const auto bytes =
            SaturatingMultiply(StructElementOffsetsSealed::EstimateBytes(
                                   Nonnegative(target.GetNumOfRows())),
                               diff.struct_offsets_to_build.size());
        auto& added = profile.profile.added_usage.memory_bytes;
        added = SaturatingAdd(added, bytes);
        profile.non_evictable.memory_bytes =
            SaturatingAdd(profile.non_evictable.memory_bytes, bytes);
    }
    return profile;
}

}  // namespace milvus::segcore
