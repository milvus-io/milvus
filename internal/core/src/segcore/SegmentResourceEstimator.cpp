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
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include <google/protobuf/util/message_differencer.h>

#include "common/Chunk.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "index/LoadResource.h"
#include "index/Meta.h"
#include "mmap/ChunkedColumnGroup.h"
#include "knowhere/index/index_factory.h"
#include "segcore/memory_planner.h"
#include "segcore/storagev1translator/DefaultValueChunkTranslator.h"
#include "storage/AsyncLoadExecutor.h"
#include "storage/EntryStreamUtils.h"
#include "storage/FileWriter.h"
#include "storage/LoadConfig.h"
#include "storage/LocalFileIOPool.h"
#include "storage/MmapManager.h"
#include "tantivy-wrapper.h"
#include "storage/ThreadPools.h"

namespace milvus::segcore {
namespace {

using Field = proto::schema::FieldSchema;
using Usage = SegmentResourceUsage;

// A Go lazy shortcut is valid only for the metadata and policies captured by
// this plan. On a mismatch retain the raw-data budget instead of guessing.
bool
ExternalLazyEstimateMatchesPlan(const proto::schema::CollectionSchema& proto,
                                const SealedFieldLayout& fields) {
    const auto schema = Schema::ParseFrom(proto);
    if (schema->get_external_source() != fields.get_external_source() ||
        schema->get_external_spec() != fields.get_external_spec() ||
        schema->get_fields().size() != fields.get_field_ids().size() ||
        schema->get_primary_field_id() != fields.get_primary_field_id()) {
        return false;
    }
    for (bool vector : {false, true}) {
        for (bool index : {false, true}) {
            if (schema->CollectionWarmupPolicy(vector, index) !=
                fields.CollectionWarmupPolicy(vector, index)) {
                return false;
            }
        }
    }
    for (const auto id : fields.get_field_ids()) {
        const auto it = schema->get_fields().find(id);
        if (it == schema->get_fields().end() ||
            schema->IsExternalDataField(id) != fields.IsExternalDataField(id) ||
            schema->is_function_output(id) != fields.is_function_output(id) ||
            !google::protobuf::util::MessageDifferencer::Equals(
                it->second.ToProto(), fields[id].ToProto())) {
            return false;
        }
        const bool vector = IsVectorDataType(fields[id].get_data_type());
        if (schema->WarmupPolicy(id, vector, false) !=
            fields.WarmupPolicy(id, vector, false)) {
            return false;
        }
    }
    return true;
}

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
ExpandIndexBytes(uint64_t bytes, double expansion) {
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
    auto& usage = estimate.resources;
    estimate.added_memory_bytes =
        SaturatingAdd(estimate.added_memory_bytes, cost.final_memory_cost);
    estimate.added_disk_bytes =
        SaturatingAdd(estimate.added_disk_bytes, cost.final_disk_cost);
    estimate.profile.memory_base =
        SaturatingAdd(estimate.profile.memory_base, cost.max_memory_cost);
    estimate.profile.disk_base =
        SaturatingAdd(estimate.profile.disk_base, cost.max_disk_cost);
    usage.max_memory_bytes =
        SaturatingAdd(usage.max_memory_bytes, cost.max_memory_cost);
    usage.max_disk_bytes =
        SaturatingAdd(usage.max_disk_bytes, cost.max_disk_cost);
}

// Preserve the JSON expansion policy using metadata captured with the plan.
void
EstimateJsonStatsActions(const SegmentLoadInfo& target,
                         const LoadDiff& diff,
                         double expansion,
                         LoadDiffResourceEstimate& estimate) {
    for (const auto* actions :
         {&diff.json_stats_to_load, &diff.json_stats_to_replace}) {
        for (const auto& [id, load] : *actions) {
            const auto& stats = target.GetJsonKeyStatsLogs().at(id.get());
            const auto bytes =
                ExpandIndexBytes(Nonnegative(stats.memory_size()), expansion);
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

void
EstimateTextIndexActions(const proto::cgo::SegmentLoadResources& input,
                         const proto::cgo::SegmentLoadResources& loading,
                         bool scalar_mmap,
                         bool vector_mmap,
                         int64_t rows,
                         const LoadDiff& diff,
                         const SealedFieldLayout& fields,
                         double expansion,
                         LoadDiffResourceEstimate& estimate) {
    if (diff.text_indexes_to_load.empty() &&
        diff.text_indexes_to_create.empty()) {
        return;
    }
    Nonnegative(rows);
    const std::map<std::string, std::string> legacy_params{
        {index::INDEX_TYPE, index::INVERTED_INDEX_TYPE}};
    const std::map<std::string, std::string> packed_params{
        {index::INDEX_TYPE, index::INVERTED_INDEX_TYPE},
        {index::SCALAR_INDEX_ENGINE_VERSION, "3"}};
    for (const auto& [id, action] : diff.text_indexes_to_load) {
        const auto& info = action.info;
        const bool packed =
            info->files_size() == 1 && info->files(0).ends_with(".v3");
        const auto cost = index::ScalarIndexLoadResource(
            DataType::VARCHAR,
            IndexVersion(0),
            ExpandIndexBytes(Nonnegative(info->index_size()), expansion),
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
    for (const auto& group : input.fields()) {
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

    // Raw-load estimates already cover the complete source descriptor.
    std::unordered_set<FieldId> loaded_heap_fields;
    for (const auto& group : loading.fields()) {
        if (loading.external_lazy_load()) {
            continue;
        }
        bool has_setting = false;
        bool enabled = false;
        bool vector = false;
        const auto inspect = [&](FieldId id) {
            const auto [has, mmap] = fields.MmapEnabled(id);
            has_setting |= has;
            enabled |= mmap;
            vector |= fields.has_field(id) &&
                      IsVectorDataType(fields[id].get_data_type());
        };
        if (group.child_fields().empty()) {
            inspect(FieldId(group.fieldid()));
        } else {
            for (const auto id : group.child_fields()) {
                inspect(FieldId(id));
            }
        }
        if (has_setting ? enabled : (vector ? vector_mmap : scalar_mmap)) {
            continue;
        }
        if (group.child_fields().empty()) {
            loaded_heap_fields.insert(FieldId(group.fieldid()));
        } else {
            for (const auto id : group.child_fields()) {
                loaded_heap_fields.insert(FieldId(id));
            }
        }
    }
    std::unordered_set<const proto::segcore::FieldBinlog*> charged_sources;
    for (const auto& group : input.fields()) {
        const bool covered =
            group.child_fields().empty()
                ? loaded_heap_fields.contains(FieldId(group.fieldid()))
                : std::any_of(
                      group.child_fields().begin(),
                      group.child_fields().end(),
                      [&](int64_t id) {
                          return loaded_heap_fields.contains(FieldId(id));
                      });
        if (covered) {
            charged_sources.insert(&group);
        }
    }
    uint64_t retained_source_memory = 0;
    std::unordered_set<const proto::segcore::FieldBinlog*> charged[2];
    for (const auto& [id, build] : diff.text_indexes_to_create) {
        const auto& field = fields[id];
        const auto docs = static_cast<uint64_t>(TextDocumentCount(field, rows));
        const bool defaulted =
            std::find(diff.fields_to_fill_default.begin(),
                      diff.fields_to_fill_default.end(),
                      id) != diff.fields_to_fill_default.end();
        const bool file_backed = build.enable_mmap;
        // The retained column may predate current mmap settings. Reserve its
        // materialization independently of the destination index's mmap mode.
        const bool retained_source =
            !defaulted && !loaded_heap_fields.contains(id);
        uint64_t payload = 0;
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
            payload = SaturatingMultiply(docs, field.get_sizeof());
            if (retained_source) {
                retained_source_memory =
                    SaturatingAdd(retained_source_memory, payload);
            }
        }
        // Keep document and reader overhead per index, even for shared sources.
        const auto artifact_bytes = ExpandIndexBytes(
            SaturatingAdd(payload, SaturatingMultiply(docs, sizeof(uint32_t))),
            expansion);
        const auto bitmap_bytes = ((docs + 63) / 64) * sizeof(uint64_t);
        LoadResourceRequest cost{};
        cost.final_memory_cost =
            SaturatingAdd(bitmap_bytes, index::kScalarIndexFixedResidentBytes);
        if (file_backed) {
            cost.final_disk_cost = artifact_bytes;
        } else {
            cost.final_memory_cost =
                SaturatingAdd(cost.final_memory_cost, artifact_bytes);
        }
        cost.max_disk_cost = cost.final_disk_cost;
        cost.max_memory_cost = cost.final_memory_cost;
        AddIndexCosts(estimate, cost);

        // Writers run one field at a time. Null offsets can coexist with the
        // writer and bitmap during finalization, before the cache owns the cell.
        const bool nullable = field.uses_element_text_domain()
                                  ? field.is_element_nullable()
                                  : field.is_nullable();
        const auto null_offsets =
            nullable ? SaturatingMultiply(docs, 2 * sizeof(size_t)) : 0;
        estimate.local_text_build_memory_bytes = std::max(
            estimate.local_text_build_memory_bytes,
            SaturatingAdd(tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES,
                          null_offsets));
    }

    const auto scratch = SaturatingAdd(estimate.local_text_build_memory_bytes,
                                       retained_source_memory);
    estimate.profile.memory_base =
        SaturatingAdd(estimate.profile.memory_base, scratch);
    auto& usage = estimate.resources;
    usage.max_memory_bytes = SaturatingAdd(usage.max_memory_bytes, scratch);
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

bool
SupportsInterimIndex(const Field& field) {
    const auto type = static_cast<DataType>(field.data_type());
    return type == DataType::VECTOR_FLOAT ||
           type == DataType::VECTOR_SPARSE_U32_F32 ||
           type == DataType::VECTOR_FLOAT16 ||
           type == DataType::VECTOR_BFLOAT16;
}

bool
IndexRequiresGpu(const std::string& type, std::string_view adapt_for_cpu) {
    if (type == "GPU_CAGRA" || type == "GPU_CUVS_CAGRA") {
        if (!adapt_for_cpu.empty()) {
            std::string value(adapt_for_cpu);
            std::transform(
                value.begin(), value.end(), value.begin(), [](unsigned char c) {
                    return std::tolower(c);
                });
            if (value == "true" || value == "1" || value == "t") {
                return false;
            }
        }
        return true;
    }
    // Keep this feature-only Knowhere boundary non-throwing.
    static_assert(noexcept(knowhere::IndexFactory::Instance().FeatureCheck(
        type, knowhere::feature::GPU)));
    return knowhere::IndexFactory::Instance().FeatureCheck(
        type, knowhere::feature::GPU);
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

// A task may exceed the budget, but then runs alone to guarantee progress.
struct RuntimeLimits {
    uint64_t workers;
    uint64_t budget;
    uint64_t field_batch_target;
    uint64_t writer_buffer;
    bool async_load;
    uint64_t read_window;
    uint64_t sync_workers;
    uint64_t async_writer_workers;
    uint64_t chunk_workers;
};

struct SharedScratch {
    uint64_t total{0};
    uint64_t largest_task{0};

    void
    Include(uint64_t bytes, uint64_t task_bytes) {
        total = SaturatingAdd(total, bytes);
        largest_task = std::max(largest_task, std::min(bytes, task_bytes));
    }

    uint64_t
    Peak(const RuntimeLimits& limits, bool budgeted) const {
        auto peak =
            std::min(total, SaturatingMultiply(limits.workers, largest_task));
        if (budgeted && limits.budget != 0) {
            peak = std::min(peak, std::max(limits.budget, largest_task));
        }
        return peak;
    }
};

// Only worker-owned buffers go in the shared accumulators. V1 channels and
// index-family allocations survive worker completion and remain private.
struct SegmentEstimate {
    Usage usage;
    uint64_t added_memory_bytes{0};
    uint64_t added_disk_bytes{0};
    SharedScratch read_scratch;
    SharedScratch offset_scratch;
    uint64_t sync_mmap_writer_tasks{0};
    uint64_t async_mmap_writer_tasks{0};

    uint64_t
    LoadingMemory(const RuntimeLimits& limits) const {
        auto bytes = SaturatingAdd(usage.max_memory_bytes,
                                   read_scratch.Peak(limits, true));
        // Admission charges Arrow/ARRAY overhead, not the complete chunk
        // writer scratch. These buffers live only during synchronous
        // finalization, so bound them by executor workers as well as slots.
        auto chunk_limits = limits;
        chunk_limits.workers = std::min(limits.workers, limits.chunk_workers);
        bytes = SaturatingAdd(bytes, offset_scratch.Peak(chunk_limits, false));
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
using ProjectionSources =
    std::unordered_map<const proto::segcore::FieldBinlog*,
                       std::vector<const proto::segcore::FieldBinlog*>>;

struct DescriptorResidency {
    uint64_t bytes = 0;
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
    Charge(const proto::segcore::FieldBinlog& projection,
           bool mmap,
           const std::unordered_set<int64_t>* selected_fields = nullptr) {
        auto& charged = charged_fields[mmap ? 1 : 0];
        const bool first = charged.empty();
        if (first) {
            charged.reserve(members.size());
        }
        bool overlaps = false;
        bool matched = false;
        for (const auto id : projection.child_fields()) {
            if (members.contains(id) &&
                (!selected_fields || selected_fields->contains(id))) {
                matched = true;
                overlaps |= !charged.insert(id).second;
            }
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

SegmentEstimate
EstimateSegment(const proto::cgo::SegmentLoadResources& input,
                const proto::cgo::BatchLoadResourceRequest& request,
                const RuntimeLimits& limits,
                bool collect_gpu_resources,
                const ProjectionSources* projection_sources) {
    AssertInfo(input.has_schema(), "resource estimate schema is missing");
    const auto fields = FieldsById(input.schema());
    const auto collection_mmap =
        GetBoolFromRepeatedKVs(input.schema().properties(), "mmap.enabled");
    std::unordered_set<int64_t> indexed_fields;
    std::unordered_set<int64_t> skip_fields;
    indexed_fields.reserve(input.indexes_size());
    skip_fields.reserve(input.indexes_size());
    std::unordered_set<int64_t> bm25_outputs;
    if (!request.prefer_field_data_when_index_has_raw_data()) {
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
    }
    SegmentEstimate result;
    auto& usage = result.usage;

    for (const auto& info : input.indexes()) {
        // The request includes only artifacts; manifest-backed indexes may omit paths.
        if (fields.find(info.field().fieldid()) == fields.end()) {
            continue;
        }
        const auto resource = EstimateIndexResourcesFromLoadInfo(info);
        result.added_memory_bytes = SaturatingAdd(result.added_memory_bytes,
                                                  resource.final_memory_cost);
        result.added_disk_bytes =
            SaturatingAdd(result.added_disk_bytes, resource.final_disk_cost);
        usage.final_memory_bytes =
            SaturatingAdd(usage.final_memory_bytes, resource.final_memory_cost);
        usage.final_disk_bytes =
            SaturatingAdd(usage.final_disk_bytes, resource.final_disk_cost);
        usage.max_memory_bytes = SaturatingAdd(
            usage.max_memory_bytes,
            std::max(resource.max_memory_cost, resource.final_memory_cost));
        usage.max_disk_bytes = SaturatingAdd(
            usage.max_disk_bytes,
            std::max(resource.max_disk_cost, resource.final_disk_cost));
        const auto field_id = info.field().fieldid();
        indexed_fields.insert(field_id);
        if (collect_gpu_resources) {
            const std::string* index_type = nullptr;
            std::string_view adapt_for_cpu;
            // Protobuf map hashing may use different Abseil seeds across shared libraries.
            for (const auto& [key, value] : info.index_params()) {
                if (key == "index_type") {
                    index_type = &value;
                } else if (key == "adapt_for_cpu") {
                    adapt_for_cpu = value;
                }
            }
            AssertInfo(index_type != nullptr, "index type is missing");
            if (IsVector(info.field()) &&
                IndexRequiresGpu(*index_type, adapt_for_cpu)) {
                usage.field_gpu_memory_bytes.push_back(
                    resource.max_memory_cost);
            }
        }
        if (resource.has_raw_data &&
            !request.prefer_field_data_when_index_has_raw_data() &&
            (IsVector(info.field()) || !input.has_manifest())) {
            skip_fields.insert(field_id);
        } else if (!request.prefer_field_data_when_index_has_raw_data() &&
                   fields.at(field_id)->is_function_output() &&
                   IsVector(info.field()) && bm25_outputs.contains(field_id)) {
            skip_fields.insert(field_id);
        }
    }

    struct FieldInspection {
        bool any_field_mmap = false;
        bool has_live_field = false;
        bool all_skipped = true;
        bool all_indexed = true;
        bool has_mmap_setting = false;
        bool mmap_enabled = false;
        bool has_vector = false;
        bool has_timestamp = false;
        bool supports_interim = false;
        bool has_array = false;
        uint64_t offset_bytes_per_row = 0;
        bool has_sparse = false;
        uint64_t vector_array_fields = 0;
        uint64_t vector_array_min_width = std::numeric_limits<uint64_t>::max();
        bool vector_array_nullable = false;
        bool external_double_memory = false;
    };
    std::optional<FieldInspection> unknown_inspection;
    std::unordered_map<const proto::segcore::FieldBinlog*, DescriptorResidency>
        residency;
    if (projection_sources) {
        residency.reserve(projection_sources->size());
    }
    for (const auto& group : input.fields()) {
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
            max_file_bytes = std::max(max_file_bytes, size);
            max_file_rows = std::max(max_file_rows, file_rows);
        }
        const bool unknown_group_fields = input.storage_version() == 2 &&
                                          group.child_fields().empty() &&
                                          group.fieldid() < START_USER_FIELDID;
        FieldInspection inspection;
        auto& [any_field_mmap,
               has_live_field,
               all_skipped,
               all_indexed,
               has_mmap_setting,
               mmap_enabled,
               has_vector,
               has_timestamp,
               supports_interim,
               has_array,
               offset_bytes_per_row,
               has_sparse,
               vector_array_fields,
               vector_array_min_width,
               vector_array_nullable,
               external_double_memory] = inspection;
        auto inspect = [&](int64_t field_id) {
            const auto it = fields.find(field_id);
            if (it == fields.end()) {
                return;
            }
            const auto& field = *it->second;
            has_live_field = true;
            all_skipped = all_skipped && skip_fields.count(field_id) != 0;
            all_indexed = all_indexed && indexed_fields.count(field_id) != 0;
            auto field_mmap =
                GetBoolFromRepeatedKVs(field.type_params(), "mmap.enabled");
            if (!field_mmap.first) {
                field_mmap = collection_mmap;
            }
            any_field_mmap =
                any_field_mmap ||
                (field_mmap.first
                     ? field_mmap.second
                     : (IsVector(field) ? request.mmap_vector_field()
                                        : request.mmap_scalar_field()));
            has_mmap_setting = has_mmap_setting || field_mmap.first;
            mmap_enabled = mmap_enabled || field_mmap.second;
            has_vector = has_vector || IsVector(field);
            has_timestamp = has_timestamp || field_id == 1;
            supports_interim = supports_interim || SupportsInterimIndex(field);
            has_array = has_array || static_cast<DataType>(field.data_type()) ==
                                         DataType::ARRAY;
            const auto type = static_cast<DataType>(field.data_type());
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
            external_double_memory =
                external_double_memory || type == DataType::STRING ||
                type == DataType::VARCHAR || type == DataType::JSON;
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
                all_indexed = false;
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
        if (!all_indexed && supports_interim && !input.external_lazy_load()) {
            usage.interim_index_bytes =
                SaturatingAdd(usage.interim_index_bytes, bytes);
        }
        // Match the loader: one explicit true maps the whole column group.
        // With no explicit setting, any vector selects the vector default.
        const bool mmap =
            unknown_group_fields
                ? any_field_mmap
                : (has_mmap_setting
                       ? mmap_enabled
                       : (has_vector ? request.mmap_vector_field()
                                     : request.mmap_scalar_field()));
        const bool external = input.external_collection();
        uint64_t persistent_bytes = bytes;
        if (projection_sources && !external && !unknown_group_fields) {
            const auto found = projection_sources->find(&group);
            if (found != projection_sources->end()) {
                persistent_bytes = 0;
                for (const auto* source : found->second) {
                    auto [it, inserted] =
                        residency.try_emplace(source, *source);
                    persistent_bytes = SaturatingAdd(
                        persistent_bytes, it->second.Charge(group, mmap));
                }
            }
        }
        // External sampling retains the previous conservative string/JSON factor.
        const auto resident = SaturatingMultiply(
            persistent_bytes, external && external_double_memory ? 2u : 1u);
        if (mmap) {
            usage.final_disk_bytes =
                SaturatingAdd(usage.final_disk_bytes, persistent_bytes);
            usage.mmap_field_count = SaturatingAdd(usage.mmap_field_count, 1u);
        }
        // Unknown groups may contain heap fields even if another field uses mmap.
        if (!mmap || unknown_group_fields) {
            usage.final_memory_bytes =
                SaturatingAdd(usage.final_memory_bytes, resident);
        }
        if (external && input.external_lazy_load()) {
            continue;
        }
        if (mmap) {
            result.added_disk_bytes =
                SaturatingAdd(result.added_disk_bytes, persistent_bytes);
            usage.max_disk_bytes =
                SaturatingAdd(usage.max_disk_bytes, persistent_bytes);
        }
        if (!mmap || unknown_group_fields) {
            result.added_memory_bytes =
                SaturatingAdd(result.added_memory_bytes, resident);
            usage.max_memory_bytes =
                SaturatingAdd(usage.max_memory_bytes, resident);
        }
        if (external || bytes == 0) {
            continue;
        }
        const auto version = input.storage_version();
        if (version != 2 && version != 3) {
            // V1 completed Arrow reads can queue outside the executor/budget.
            usage.max_memory_bytes =
                SaturatingAdd(usage.max_memory_bytes,
                              SaturatingMultiply(bytes, mmap ? 2u : 1u));
            continue;
        }
        const auto overhead_factor = has_array ? 2u : 1u;
        const auto max_cell_bytes = version == 2 ? max_file_bytes : bytes;
        result.read_scratch.Include(
            SaturatingMultiply(bytes, overhead_factor),
            version == 3 && limits.async_load
                ? SaturatingMultiply(
                      std::max(limits.read_window, max_cell_bytes),
                      overhead_factor)
                : std::max(
                      limits.field_batch_target,
                      SaturatingMultiply(max_cell_bytes, overhead_factor)));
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
        result.offset_scratch.Include(chunk_scratch_total, chunk_scratch_task);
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
    return result;
}

void
Accumulate(const SegmentEstimate& source, SegmentEstimate& total) {
    const auto& usage = source.usage;
    auto& target = total.usage;
    // Go consumes only batch peaks; final usage and ancillary costs are
    // consumed per segment. Do not duplicate them (especially GPU arrays).
    target.max_memory_bytes =
        SaturatingAdd(target.max_memory_bytes, usage.max_memory_bytes);
    target.max_disk_bytes =
        SaturatingAdd(target.max_disk_bytes, usage.max_disk_bytes);
    total.read_scratch.Include(source.read_scratch.total,
                               source.read_scratch.largest_task);
    total.offset_scratch.Include(source.offset_scratch.total,
                                 source.offset_scratch.largest_task);
    total.sync_mmap_writer_tasks = SaturatingAdd(total.sync_mmap_writer_tasks,
                                                 source.sync_mmap_writer_tasks);
    total.async_mmap_writer_tasks = SaturatingAdd(
        total.async_mmap_writer_tasks, source.async_mmap_writer_tasks);
}

struct BatchResourceEstimate {
    std::vector<Usage> segments;
    Usage total;
};

// Optionally capture the execution profile for a single prepared segment.
BatchResourceEstimate
EstimateSegmentResourcesImpl(
    const proto::cgo::BatchLoadResourceRequest& request,
    LoadDiffResourceEstimate* profile = nullptr,
    const ProjectionSources* projection_sources = nullptr) {
    BatchResourceEstimate response;
    if (request.segments().empty()) {
        return response;
    }
    RuntimeLimits limits{};
    if (!request.final_only()) {
        auto& admission = storage::LoadAdmissionController::GetInstance();
        const bool async_load = storage::LoadAsyncReadEnabled();
        const auto slots = admission.CapacitySlots();
        // V2 still finalizes on synchronous load workers. Avoid initializing
        // those executors when the batch only uses asynchronous V3 loading.
        const bool uses_sync_workers =
            !async_load ||
            std::any_of(request.segments().begin(),
                        request.segments().end(),
                        [](const auto& segment) {
                            return segment.storage_version() == 2;
                        });
        const auto sync_workers =
            uses_sync_workers ? static_cast<uint64_t>(std::max<int64_t>(
                                    1, ThreadPools::GetLoadExecutorWorkers()))
                              : 0;
        auto workers =
            async_load ? std::numeric_limits<uint64_t>::max() : sync_workers;
        if (slots != 0) {
            workers = std::min<uint64_t>(workers, slots);
        }
        const auto async_workers =
            async_load
                ? static_cast<uint64_t>(storage::GetAsyncLoadThreadPoolSize())
                : 0;
        const auto local_workers =
            async_load
                ? storage::LocalFileIOPool::GetInstance().GetWorkerCount()
                : 0;
        limits = {
            workers,
            admission.CapacityBytes(),
            static_cast<uint64_t>(FieldDataLoadBatchTargetBytes()),
            storage::FileWriter::GetBufferSize(),
            async_load,
            static_cast<uint64_t>(storage::LoadFieldDataReadWindowSizeBytes()),
            sync_workers,
            local_workers != 0 ? local_workers : async_workers,
            SaturatingAdd(sync_workers,
                          SaturatingAdd(async_workers, local_workers))};
    }
    // Match synchronous loader splitting using the same admission snapshot.
    if (limits.budget != 0) {
        limits.field_batch_target =
            std::min(limits.field_batch_target, limits.budget);
    }
    response.segments.reserve(request.segments_size());
    SegmentEstimate total;
    for (const auto& input : request.segments()) {
        auto estimate = EstimateSegment(
            input, request, limits, profile == nullptr, projection_sources);
        Accumulate(estimate, total);
        if (profile != nullptr) {
            profile->added_memory_bytes = SaturatingAdd(
                profile->added_memory_bytes, estimate.added_memory_bytes);
            profile->added_disk_bytes = SaturatingAdd(
                profile->added_disk_bytes, estimate.added_disk_bytes);
            profile->profile = {estimate.usage.max_memory_bytes,
                                estimate.usage.max_disk_bytes,
                                estimate.read_scratch.total,
                                estimate.read_scratch.largest_task,
                                estimate.offset_scratch.total,
                                estimate.offset_scratch.largest_task,
                                estimate.sync_mmap_writer_tasks,
                                estimate.async_mmap_writer_tasks,
                                limits.workers,
                                limits.budget,
                                limits.chunk_workers,
                                limits.sync_workers,
                                limits.async_writer_workers,
                                limits.writer_buffer};
        }
        estimate.usage.max_memory_bytes = estimate.LoadingMemory(limits);
        response.segments.push_back(std::move(estimate.usage));
    }
    total.usage.max_memory_bytes = total.LoadingMemory(limits);
    response.total = std::move(total.usage);
    return response;
}

void
WriteResourceUsage(const Usage& source, proto::cgo::CoreResourceUsage& target) {
    target.set_max_memory_bytes(source.max_memory_bytes);
    target.set_max_disk_bytes(source.max_disk_bytes);
    target.set_final_memory_bytes(source.final_memory_bytes);
    target.set_final_disk_bytes(source.final_disk_bytes);
    target.set_timestamp_memory_bytes(source.timestamp_memory_bytes);
    target.set_interim_index_bytes(source.interim_index_bytes);
    target.set_mmap_field_count(source.mmap_field_count);
    target.mutable_field_gpu_memory_bytes()->Assign(
        source.field_gpu_memory_bytes.begin(),
        source.field_gpu_memory_bytes.end());
}

}  // namespace

proto::cgo::BatchLoadResourceResponse
EstimateSegmentResources(const proto::cgo::BatchLoadResourceRequest& request) {
    const auto estimate = EstimateSegmentResourcesImpl(request);
    proto::cgo::BatchLoadResourceResponse response;
    if (estimate.segments.empty()) {
        return response;
    }
    response.mutable_segments()->Reserve(estimate.segments.size());
    for (const auto& segment : estimate.segments) {
        WriteResourceUsage(segment, *response.add_segments());
    }
    WriteResourceUsage(estimate.total, *response.mutable_total());
    return response;
}

LoadDiffResourceEstimate
EstimateLoadDiffResources(const proto::cgo::BatchLoadResourceRequest& request,
                          const SegmentLoadInfo& target,
                          const LoadDiff& diff,
                          const SealedFieldLayoutPtr& fields,
                          double text_index_expansion,
                          double json_stats_expansion) {
    AssertInfo(request.segments_size() == 1,
               "load plan estimate requires exactly one segment");
    const bool scalar_mmap = diff.field_mmap_defaults
                                 ? diff.field_mmap_defaults->first
                                 : request.mmap_scalar_field();
    const bool vector_mmap = diff.field_mmap_defaults
                                 ? diff.field_mmap_defaults->second
                                 : request.mmap_vector_field();
    const auto& supplied_segment = request.segments(0);
    proto::cgo::BatchLoadResourceRequest loading;
    loading.set_mmap_vector_field(vector_mmap);
    loading.set_mmap_scalar_field(scalar_mmap);
    // The diff already selected raw projections; do not re-derive skip rules
    // from the subset of indexes that happens to be replaced in this load.
    loading.set_prefer_field_data_when_index_has_raw_data(true);
    auto* input = loading.add_segments();
    input->set_storage_version(supplied_segment.storage_version());
    input->set_external_collection(supplied_segment.external_collection());
    input->set_has_manifest(target.HasManifestPath());
    input->set_external_lazy_load(
        supplied_segment.external_lazy_load() &&
        (!diff.load_external_manifest || diff.column_groups_to_load.empty()) &&
        ExternalLazyEstimateMatchesPlan(supplied_segment.schema(), *fields));
    // Use the captured layout, not a later Go collection schema snapshot.
    auto* schema = input->mutable_schema();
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
                auto* info = input->add_indexes();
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
    add_indexes(diff.indexes_to_load);
    add_indexes(diff.indexes_to_replace);
    auto add_binlogs = [&](const auto& entries) {
        for (const auto& [ids, binlog] : entries) {
            auto* group = input->add_fields();
            *group = binlog;
            group->clear_child_fields();
            for (const auto id : ids) {
                group->add_child_fields(id.get());
            }
        }
    };
    add_binlogs(diff.binlogs_to_load);
    add_binlogs(diff.binlogs_to_replace);

    // Keep whole-group sizes for each reader. Track descriptor identities so
    // disjoint projections can share their persistent allowance.
    const auto& supplied = supplied_segment.fields();
    std::unordered_map<int64_t, const proto::segcore::FieldBinlog*>
        groups_by_id;
    if (!diff.column_groups_to_load.empty() ||
        !diff.column_groups_to_replace.empty() ||
        !diff.column_groups_to_lazyload.empty() ||
        !diff.column_groups_to_lazyreplace.empty()) {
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
    uint64_t deferred_metadata_bytes = 0;
    std::vector<FieldId> unknown_group_fields;
    bool unknown_heap = false;
    uint64_t unknown_mmap_count = 0;
    uint64_t unknown_bytes = 0;
    bool unknown_has_mmap_setting = false;
    bool unknown_explicit_mmap = false;
    bool unknown_vector = false;
    ProjectionSources projection_sources;
    auto add_groups = [&](const auto& entries) {
        for (const auto& entry : entries) {
            const auto& [group_id, ids] = entry;
            if (diff.deferred_column_groups.contains(entry)) {
                // shortcut: allocator/context overhead is a per-projection
                // allowance; refine with measured metadata allocations.
                deferred_metadata_bytes = SaturatingAdd(
                    deferred_metadata_bytes,
                    SaturatingAdd(
                        4096 + sizeof(ChunkedColumnGroup),
                        SaturatingMultiply(
                            ids.size(),
                            sizeof(ProxyChunkColumn) + 2 * sizeof(FieldMeta))));
                continue;
            }
            const auto found = groups_by_id.find(group_id);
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
                    auto [it, inserted] =
                        members_by_group.try_emplace(group_id);
                    if (inserted) {
                        it->second.reserve(members.size());
                        it->second.insert(members.begin(), members.end());
                    }
                    indexed_members = &it->second;
                }
                if (!std::all_of(ids.begin(), ids.end(), [&](FieldId id) {
                        return indexed_members
                                   ? indexed_members->contains(id.get())
                                   : source->fieldid() == id.get();
                    })) {
                    source = nullptr;
                }
            }
            std::vector<const proto::segcore::FieldBinlog*> descriptors;
            if (source) {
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
                            (*groups_by_field)[candidate.fieldid()].push_back(
                                i);
                        } else {
                            for (const auto id : candidate.child_fields()) {
                                (*groups_by_field)[id].push_back(i);
                            }
                        }
                    }
                }
                std::unordered_set<FieldId> covered;
                covered.reserve(ids.size());
                matched_groups.clear();
                for (const auto id : ids) {
                    const auto found = groups_by_field->find(id.get());
                    if (found != groups_by_field->end()) {
                        covered.insert(id);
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
                    descriptors.push_back(&supplied.Get(i));
                    for (const auto& log : supplied.Get(i).binlogs()) {
                        *fallback.add_binlogs() = log;
                    }
                }
                if (covered.size() != ids.size() && !supplied.empty()) {
                    unknown_group_fields.insert(
                        unknown_group_fields.end(), ids.begin(), ids.end());
                    bool has_setting = false;
                    bool enabled = false;
                    bool vector = false;
                    for (const auto id : ids) {
                        const auto [has_mmap, mmap] = fields->MmapEnabled(id);
                        has_setting = has_setting || has_mmap;
                        enabled = enabled || mmap;
                        vector = vector || IsVectorDataType(
                                               (*fields)[id].get_data_type());
                    }
                    const bool mmap =
                        has_setting ? enabled
                                    : (vector ? vector_mmap : scalar_mmap);
                    unknown_mmap_count += mmap;
                    unknown_heap = unknown_heap || !mmap;
                    unknown_has_mmap_setting =
                        unknown_has_mmap_setting || has_setting;
                    unknown_explicit_mmap = unknown_explicit_mmap || enabled;
                    unknown_vector = unknown_vector || vector;
                    continue;
                }
                if (fallback.binlogs().empty()) {
                    descriptors.clear();
                    uint64_t bytes = 0;
                    for (const auto id : ids) {
                        const auto& field = (*fields)[id];
                        const auto width =
                            IsSparseFloatVectorDataType(field.get_data_type())
                                ? sizeof(std::string_view)
                                : field.get_sizeof();
                        bytes = SaturatingAdd(
                            bytes,
                            SaturatingMultiply(
                                Nonnegative(target.GetNumOfRows()), width));
                    }
                    auto* log = fallback.add_binlogs();
                    log->set_entries_num(target.GetNumOfRows());
                    log->set_memory_size(std::min<uint64_t>(
                        bytes, std::numeric_limits<int64_t>::max()));
                }
                source = &fallback;
            }
            auto* group = input->add_fields();
            *group = *source;
            if (!descriptors.empty()) {
                projection_sources.emplace(group, std::move(descriptors));
            }
            group->set_fieldid(group_id);
            group->clear_child_fields();
            for (const auto id : ids) {
                group->add_child_fields(id.get());
            }
        }
    };
    if (!diff.load_external_manifest) {
        add_groups(diff.column_groups_to_load);
        add_groups(diff.column_groups_to_replace);
        // Only preparation can guarantee that payload reads are deferred.
        add_groups(diff.column_groups_to_lazyload);
        add_groups(diff.column_groups_to_lazyreplace);
    }
    if (!unknown_group_fields.empty()) {
        // Unknown group membership shares one conservative whole-input fallback,
        // rather than charging every supplied binlog for every missing group.
        auto* group = input->add_fields();
        for (const auto& candidate : supplied) {
            for (const auto& log : candidate.binlogs()) {
                *group->add_binlogs() = log;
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
        for (const auto id : unknown_group_fields) {
            group->add_child_fields(id.get());
        }
    }
    if (diff.load_external_manifest) {
        projection_sources.clear();
        *input->mutable_fields() = supplied;
    }
    for (const auto id : diff.fields_to_fill_default) {
        const auto& field = (*fields)[id];
        auto* group = input->add_fields();
        group->set_fieldid(id.get());
        auto* log = group->add_binlogs();
        log->set_entries_num(target.GetNumOfRows());
        // Sparse defaults are empty; include a descriptor per row.
        const auto width = IsSparseFloatVectorDataType(field.get_data_type())
                               ? sizeof(std::string_view)
                               : field.get_sizeof();
        const auto rows = Nonnegative(target.GetNumOfRows());
        auto bytes = SaturatingMultiply(rows, width);
        if (field.get_data_type() == DataType::VECTOR_ARRAY &&
            field.is_nullable() && !field.has_default_value() &&
            !(field.is_element_nullable() &&
              GetStructNameForArrayField(field))) {
            // Null arrays use one cell with row offsets/lengths and no vectors.
            // Match VectorArrayChunkWriter, including its terminal offset.
            const uint64_t words_per_row = field.is_element_nullable() ? 3 : 2;
            bytes = SaturatingAdd(
                SaturatingMultiply(
                    SaturatingAdd(SaturatingMultiply(rows, words_per_row), 1u),
                    sizeof(uint32_t)),
                SaturatingAdd((rows + 7) / 8, MMAP_ARRAY_PADDING));
        }
        // shortcut: struct sub-fields retain conservative sizing until planning
        // captures the existing struct element counts.
        if (IsStringDataType(field.get_data_type())) {
            const uint64_t value_bytes =
                field.has_default_value()
                    ? field.default_value()->string_data().size()
                    : 0;
            const auto rows_per_cell = std::max<uint64_t>(
                1,
                storagev1translator::DefaultValueChunkTranslator::
                        kTargetCellBytes /
                    SaturatingAdd(value_bytes, 1u));
            const auto full_cells = rows / rows_per_cell;
            const auto tail_rows = rows % rows_per_cell;
            const auto cells = full_cells + (tail_rows != 0);
            // shortcut: charge each logical cell despite shared default buffers;
            // refine when accounting for buffer ownership across cached cells.
            bytes = SaturatingAdd(
                SaturatingMultiply(rows, value_bytes),
                SaturatingAdd(SaturatingMultiply(SaturatingAdd(rows, cells),
                                                 sizeof(uint32_t)),
                              SaturatingMultiply(cells, MMAP_STRING_PADDING)));
            if (field.is_nullable()) {
                bytes = SaturatingAdd(
                    bytes,
                    SaturatingAdd(
                        SaturatingMultiply(full_cells, (rows_per_cell + 7) / 8),
                        (tail_rows + 7) / 8));
            }
        }
        log->set_memory_size(
            std::min<uint64_t>(bytes, std::numeric_limits<int64_t>::max()));
    }
    LoadDiffResourceEstimate profile;
    auto& result = profile.resources;
    result =
        EstimateSegmentResourcesImpl(loading, &profile, &projection_sources)
            .segments.front();
    // The plan already decided which interim indexes need construction.
    std::unordered_set<int64_t> interim_fields;
    for (const auto& ids : diff.interim_indexes_to_build) {
        for (const auto id : ids) {
            interim_fields.insert(id.get());
        }
    }
    uint64_t interim_bytes = 0;
    std::unordered_map<const proto::segcore::FieldBinlog*, DescriptorResidency>
        interim_sources;
    interim_sources.reserve(projection_sources.size());
    for (const auto& group : input->fields()) {
        const bool builds_interim =
            group.child_fields().empty()
                ? interim_fields.contains(group.fieldid())
                : std::any_of(
                      group.child_fields().begin(),
                      group.child_fields().end(),
                      [&](int64_t id) { return interim_fields.contains(id); });
        if (builds_interim) {
            if (const auto sources = projection_sources.find(&group);
                sources != projection_sources.end()) {
                for (const auto* source : sources->second) {
                    auto [it, inserted] =
                        interim_sources.try_emplace(source, *source);
                    interim_bytes = SaturatingAdd(
                        interim_bytes,
                        it->second.Charge(group, false, &interim_fields));
                }
                continue;
            }
            // Direct binlogs and synthetic fallbacks have no shared identity.
            for (const auto& log : group.binlogs()) {
                interim_bytes = SaturatingAdd(
                    interim_bytes,
                    Nonnegative(log.memory_size() != 0 ? log.memory_size()
                                                       : log.log_size()));
            }
        }
    }
    result.interim_index_bytes = interim_bytes;
    if (!unknown_group_fields.empty()) {
        const bool aggregated_mmap =
            unknown_has_mmap_setting
                ? unknown_explicit_mmap
                : (unknown_vector ? vector_mmap : scalar_mmap);
        result.mmap_field_count =
            SaturatingAdd(result.mmap_field_count,
                          unknown_mmap_count - (aggregated_mmap ? 1u : 0u));
        if (unknown_heap && unknown_mmap_count != 0) {
            // The aggregated projection accounts for one storage mode; unknown
            // mixed projections need the same byte allowance in the other mode.
            if (aggregated_mmap) {
                profile.added_memory_bytes =
                    SaturatingAdd(profile.added_memory_bytes, unknown_bytes);
                profile.profile.memory_base =
                    SaturatingAdd(profile.profile.memory_base, unknown_bytes);
                result.max_memory_bytes =
                    SaturatingAdd(result.max_memory_bytes, unknown_bytes);
            } else {
                profile.added_disk_bytes =
                    SaturatingAdd(profile.added_disk_bytes, unknown_bytes);
                profile.profile.disk_base =
                    SaturatingAdd(profile.profile.disk_base, unknown_bytes);
                result.max_disk_bytes =
                    SaturatingAdd(result.max_disk_bytes, unknown_bytes);
            }
        }
    }
    if (deferred_metadata_bytes != 0) {
        // Field names/type parameters are copied into lazy translator contexts.
        deferred_metadata_bytes = SaturatingAdd(
            deferred_metadata_bytes,
            SaturatingMultiply(supplied_segment.schema().ByteSizeLong(), 2u));
        profile.added_memory_bytes =
            SaturatingAdd(profile.added_memory_bytes, deferred_metadata_bytes);
        profile.profile.memory_base =
            SaturatingAdd(profile.profile.memory_base, deferred_metadata_bytes);
        result.max_memory_bytes =
            SaturatingAdd(result.max_memory_bytes, deferred_metadata_bytes);
    }
    EstimateTextIndexActions(supplied_segment,
                             *input,
                             scalar_mmap,
                             vector_mmap,
                             target.GetNumOfRows(),
                             diff,
                             *fields,
                             text_index_expansion,
                             profile);
    EstimateJsonStatsActions(target, diff, json_stats_expansion, profile);
    return profile;
}

}  // namespace milvus::segcore

CLoadResourcePeak
AggregateSegmentLoadResources(const CLoadResourceProfile* profiles,
                              uint64_t count) {
    using namespace milvus::segcore;
    using milvus::SaturatingAdd;
    SegmentEstimate total;
    RuntimeLimits limits{};
    bool unlimited_budget = false;
    uint64_t async_chunk_workers = 0;
    for (uint64_t i = 0; i < count; ++i) {
        const auto& p = profiles[i];
        total.usage.max_memory_bytes =
            SaturatingAdd(total.usage.max_memory_bytes, p.memory_base);
        total.usage.max_disk_bytes =
            SaturatingAdd(total.usage.max_disk_bytes, p.disk_base);
        total.read_scratch.Include(p.read_bytes, p.read_task_bytes);
        total.offset_scratch.Include(p.offset_bytes, p.offset_task_bytes);
        total.sync_mmap_writer_tasks =
            SaturatingAdd(total.sync_mmap_writer_tasks, p.sync_writer_tasks);
        total.async_mmap_writer_tasks =
            SaturatingAdd(total.async_mmap_writer_tasks, p.async_writer_tasks);
        // Retain the larger captured limits while old and new configurations
        // coexist; never shrink an active task's allowance on reconfiguration.
        limits.workers = std::max(limits.workers, p.workers);
        limits.budget = std::max(limits.budget, p.budget);
        unlimited_budget = unlimited_budget || p.budget == 0;
        limits.sync_workers = std::max(limits.sync_workers, p.sync_workers);
        limits.async_writer_workers =
            std::max(limits.async_writer_workers, p.async_writer_workers);
        async_chunk_workers = std::max(
            async_chunk_workers,
            p.chunk_workers - std::min(p.chunk_workers, p.sync_workers));
        limits.writer_buffer = std::max(limits.writer_buffer, p.writer_buffer);
    }
    if (unlimited_budget) {
        limits.budget = 0;
    }
    limits.chunk_workers =
        SaturatingAdd(limits.sync_workers, async_chunk_workers);
    return {total.LoadingMemory(limits), total.usage.max_disk_bytes};
}
