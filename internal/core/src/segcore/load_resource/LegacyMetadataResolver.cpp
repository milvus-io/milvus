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

#include "segcore/load_resource/LegacyMetadataResolver.h"

#include <algorithm>
#include <limits>
#include <string_view>
#include <utility>

#include <google/protobuf/util/message_differencer.h>

#include "common/Consts.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "milvus-storage/column_groups.h"

namespace milvus::segcore::load_resource {

namespace {

// Only sizes and membership enter the plan. Never copy file paths.
void
AppendSizes(Descriptor& dst, const Descriptor& src) {
    if (dst.binlogs().empty()) {
        dst.mutable_binlogs()->Reserve(src.binlogs_size());
    }
    for (const auto& log : src.binlogs()) {
        auto* size = dst.add_binlogs();
        size->set_entries_num(log.entries_num());
        size->set_memory_size(log.memory_size());
        size->set_log_size(log.log_size());
    }
}

// A split V2 read still opens the complete physical file.
template <typename SizeField>
uint64_t
SumProjection(const Descriptor& group, SizeField size_field) {
    if (group.child_fields().empty()) {
        return size_field(group.fieldid());
    }
    uint64_t bytes = 0;
    FieldSet seen;
    seen.reserve(group.child_fields_size());
    for (auto id : group.child_fields()) {
        if (seen.insert(id).second) {
            bytes = SaturatingAdd(bytes, size_field(id));
        }
    }
    return bytes;
}

// log_size bounds encoded storage, not the decoded field payload.
bool
MissingDecodedSize(const Descriptor& group) {
    return std::any_of(group.binlogs().begin(),
                       group.binlogs().end(),
                       [](const auto& log) { return log.memory_size() <= 0; });
}

uint64_t
SupplementMissingRows(const Descriptor& group,
                      const SealedFieldLayout& fields,
                      const PreparedResourcePlan& plan,
                      uint64_t known,
                      uint64_t missing_rows,
                      const FieldSet* selected = nullptr) {
    uint64_t fixed_width = 0;
    uint64_t hints = 0;
    const auto width = SumProjection(group, [&](int64_t id) -> uint64_t {
        const FieldId field(id);
        if ((selected && !selected->contains(id)) || !fields.has_field(field)) {
            return 0;
        }
        if (auto it = plan.field_sizes.find(id); it != plan.field_sizes.end()) {
            hints = SaturatingAdd(hints, it->second);
            return 0;
        }
        const auto bytes = FallbackFieldWidth(fields[field]);
        const auto type = fields[field].get_data_type();
        const bool dense = IsDenseFloatVectorDataType(type) ||
                           IsBinaryVectorDataType(type) ||
                           IsIntVectorDataType(type);
        if (dense ? !fields[field].is_nullable() : IsFixedSizeType(type)) {
            fixed_width = SaturatingAdd(fixed_width, bytes);
        }
        return bytes;
    });
    // Measured bytes can overlap the hints. Compare independent lower bounds
    // instead of adding a whole-field hint to a partly measured group.
    const auto measured =
        SaturatingAdd(known, SaturatingMultiply(missing_rows, width));
    // Encoded bytes alone cannot replace the decoded fixed-width floor.
    const auto encoded_only = [](const auto& log) {
        return !log.memory_size() && log.log_size() > 0;
    };
    if (!hints &&
        std::none_of(
            group.binlogs().begin(), group.binlogs().end(), encoded_only)) {
        return measured;
    }
    const auto rows = std::max(Nonnegative(plan.rows), missing_rows);
    const auto fixed = SaturatingMultiply(rows, fixed_width);
    const auto variable = SaturatingMultiply(missing_rows, width - fixed_width);
    return std::max(measured,
                    SaturatingAdd(hints, SaturatingAdd(fixed, variable)));
}

// Sum each physical file once per reader, independently of resident sharing.
// Return the rows still lacking a size for callers that resolve backing later.
uint64_t
AddSizes(ResolvedProjection& input,
         const Descriptor& group,
         const SealedFieldLayout* fallback = nullptr) {
    uint64_t unsized_rows = 0;
    std::optional<uint64_t> width;
    for (const auto& log : group.binlogs()) {
        const auto memory = Nonnegative(log.memory_size());
        auto size = memory != 0 ? memory : Nonnegative(log.log_size());
        const auto file_rows = Nonnegative(log.entries_num());
        if (!size && file_rows && fallback) {
            if (!width) {
                width = SumProjection(
                    group.child_fields().empty() ? input.group : group,
                    [&](int64_t id) {
                        const FieldId field(id);
                        return fallback->has_field(field)
                                   ? FallbackFieldWidth((*fallback)[field])
                                   : 0;
                    });
            }
            size = SaturatingMultiply(file_rows, *width);
        }
        if (!size) {
            unsized_rows = SaturatingAdd(unsized_rows, file_rows);
        }
        input.bytes = SaturatingAdd(input.bytes, size);
        input.rows = SaturatingAdd(input.rows, file_rows);
        input.max_file_bytes = std::max(input.max_file_bytes, size);
        input.max_file_rows = std::max(input.max_file_rows, file_rows);
    }
    return unsized_rows;
}

// Preserve the signed limit of synthesized metadata even for native sizes.
uint64_t
SignedSize(uint64_t bytes) {
    return std::min<uint64_t>(bytes, std::numeric_limits<int64_t>::max());
}

}  // namespace

LegacyMetadataResolver::LegacyMetadataResolver(
    PreparedResourcePlan& output,
    const SegmentLoadInfo& target_info,
    const LoadDiff& actions,
    const Groups& supplied_groups,
    const Backings& retained_backings,
    Backings& raw_heap)
    : plan(output),
      target(target_info),
      diff(actions),
      fields(plan.fields),
      supplied(supplied_groups),
      retained(retained_backings),
      planned_raw_heap(raw_heap),
      scalar_mmap(diff.field_mmap_defaults.first),
      vector_mmap(diff.field_mmap_defaults.second),
      projection_rows(Nonnegative(plan.rows)) {
    // Rebuild the schema from the captured layout so proxy byte sizing and
    // field inspection use the same fields and mmap settings as this load.
    captured_schema.mutable_fields()->Reserve(fields->get_field_ids().size());
    for (const auto id : fields->get_field_ids()) {
        auto* field = captured_schema.add_fields();
        *field = (*fields)[id].ToProto();
        const auto [has_mmap, mmap] = fields->MmapEnabled(id);
        if (has_mmap) {
            auto* setting = field->add_type_params();
            setting->set_key("mmap.enabled");
            setting->set_value(mmap ? "true" : "false");
        }
    }

    field_map = FieldsById(captured_schema);
}

// External samples replace all individual readers on manifest loads.
void
LegacyMetadataResolver::Resolve() {
    LoadExternalManifestOp external;
    if (diff.load_external_manifest) {
        bool reads = false;
        for (const auto& [id, mmap] : retained) {
            reads = true;
            external.heap |= !mmap;
            external.mmap_groups += mmap;
        }
        diff.ForEachColumnGroup([&](const auto& action) {
            if (action.defer_payload) {
                return;
            }
            reads = true;
            if (!diff.text_indexes_to_create.empty()) {
                for (auto id : action.field_ids) {
                    planned_raw_heap.emplace(id,
                                             !action.policy.fields.enable_mmap);
                }
            }
            external.heap |= !action.policy.fields.enable_mmap;
            external.mmap_groups += action.policy.fields.enable_mmap;
        });
        external.deferred = !reads;
    }

    diff.ForEachColumnGroup([&](const ColumnGroupLoadAction& action) {
        if (diff.load_external_manifest) {
            // PrepareExternalColumnGroups emits one action per physical
            // Vortex group, even for mixed warmup policies.
            const auto files = CaptureVortexFiles(action);
            if (files && !action.defer_payload) {
                external.vortex_floor.Add(MemoryDiskBytes::ForBacking(
                    files->file_bytes, action.policy.fields.enable_mmap));
            }
        }

        if (action.policy.lazy_materialization) {
            proxy.lazy_field_counts.push_back(action.field_ids.size());
        }
    });
    if (diff.load_external_manifest) {
        ResolveSamples(external);
    } else {
        ResolveBinlogs();
        ResolveGroups();
    }
    if (needs_proxy_schema || !proxy.lazy_field_counts.empty()) {
        proxy.schema_bytes = captured_schema.ByteSizeLong();
        plan.ops.emplace_back(std::move(proxy));
    }
    if (fields->is_external_collection() || diff.load_external_manifest) {
        external.samples.reserve(plan.projections.size());
        bool has_payload = false;
        for (const auto& input : plan.projections) {
            if (input.inspection.has_live_field) {
                external.samples.push_back(&input);
                has_payload |= !external.deferred && input.bytes != 0;
            }
        }
        if (!has_payload && !external.vortex_floor.memory_bytes &&
            !external.vortex_floor.disk_bytes) {
            planned_raw_heap.clear();
        }
        plan.ops.emplace_back(std::move(external));
    }
}

LegacyMetadataResolver::TextSources
LegacyMetadataResolver::ResolveTextSources(const LoadDiff& diff,
                                           const Groups& sources_by_group,
                                           const Backings& planned_raw_heap,
                                           const SealedFieldLayout& fields) {
    const auto on_heap = [&](int64_t id) {
        const auto it = planned_raw_heap.find(FieldId(id));
        return it != planned_raw_heap.end() && it->second;
    };
    const auto missing_bytes = [&](int64_t raw_id, uint64_t rows) -> uint64_t {
        const FieldId id(raw_id);
        if (!fields.has_field(id)) {
            return 0;
        }
        const auto& field = fields[id];
        const auto it = diff.text_indexes_to_create.find(id);
        // A text writer indexes flattened elements, not parent rows.
        if (it != diff.text_indexes_to_create.end() &&
            field.uses_element_text_domain()) {
            const auto& count = it->second.element_count;
            rows = count ? Nonnegative(*count)
                         : TextDocumentCount(field, SignedSize(rows));
        }
        return SaturatingMultiply(rows, FallbackFieldWidth(field));
    };
    // TODO: Have the binlog producer report per-field text bytes and flattened
    // element counts. A shared file size cannot isolate the indexed payload.
    TextSources sources;
    sources.reserve(diff.text_indexes_to_create.size());
    for (int i = 0; i < sources_by_group.size(); ++i) {
        const auto& group = sources_by_group.Get(i);
        std::optional<TextSource> source;
        const auto add_source = [&](FieldId id) {
            if (!diff.text_indexes_to_create.contains(id) ||
                diff.default_field_policies.contains(id)) {
                return;
            }
            if (!source) {
                ResolvedProjection input;
                const auto rows = AddSizes(input, group);
                if (rows) {
                    input.bytes = SaturatingAdd(
                        input.bytes, SumProjection(group, [&](int64_t field) {
                            return missing_bytes(field, rows);
                        }));
                }
                // A heap projection covers siblings sharing this descriptor.
                const bool covered =
                    group.child_fields().empty()
                        ? on_heap(group.fieldid())
                        : std::any_of(group.child_fields().begin(),
                                      group.child_fields().end(),
                                      on_heap);
                source =
                    TextSource{static_cast<uint64_t>(i), input.bytes, covered};
            }
            sources[id].push_back(*source);
        };
        if (group.child_fields().empty()) {
            add_source(FieldId(group.fieldid()));
        } else {
            for (const auto id : group.child_fields()) {
                add_source(FieldId(id));
            }
        }
    }
    return sources;
}

// Resolve backing once, including retained settings from the previous load.
void
LegacyMetadataResolver::Inspect(ResolvedProjection& input) {
    const auto& group = input.group;

    const bool unknown_group_fields = plan.storage_version == 2 &&
                                      group.child_fields().empty() &&
                                      group.fieldid() < START_USER_FIELDID;
    input.unknown_membership = unknown_group_fields;
    auto& inspection = input.inspection;
    auto inspect = [&](int64_t field_id) {
        const auto it = field_map.find(field_id);
        if (it == field_map.end()) {
            return;
        }
        const auto& field = *it->second;
        inspection.has_live_field = true;
        auto field_mmap =
            GetBoolFromRepeatedKVs(field.type_params(), "mmap.enabled");
        if (const auto old = retained.find(FieldId(field_id));
            old != retained.end()) {
            field_mmap = {true, old->second};
        }
        inspection.any_field_mmap =
            inspection.any_field_mmap ||
            (field_mmap.first ? field_mmap.second
                              : (IsVector(field) ? vector_mmap : scalar_mmap));
        inspection.has_mmap_setting =
            inspection.has_mmap_setting || field_mmap.first;
        inspection.mmap_enabled = inspection.mmap_enabled || field_mmap.second;
        inspection.has_vector = inspection.has_vector || IsVector(field);
        inspection.has_timestamp =
            inspection.has_timestamp || field_id == TimestampFieldID.get();
        const auto type = static_cast<DataType>(field.data_type());
        inspection.has_string_or_json =
            inspection.has_string_or_json || IsStringOrJSON(type);
        inspection.has_array = inspection.has_array || type == DataType::ARRAY;
        const bool sparse = type == DataType::VECTOR_SPARSE_U32_F32;
        inspection.has_sparse = inspection.has_sparse || sparse;
        if (type == DataType::VECTOR_ARRAY) {
            ++inspection.vector_array_fields;
            inspection.vector_array_min_width =
                std::min(inspection.vector_array_min_width,
                         VectorArrayElementWidth(field));
            inspection.vector_array_nullable =
                inspection.vector_array_nullable || field.element_nullable();
        }
        inspection.offset_bytes_per_row +=
            HasOffsets(field)
                ? sizeof(uint32_t)
                : (sparse ? sizeof(std::string_view) + sizeof(uint64_t) : 0);
    };
    if (unknown_group_fields) {
        // shortcut: legacy V2 membership needs file I/O; reserve all possible
        // field scratch until resolved membership is supplied to admission.
        if (unknown_inspection) {
            inspection = *unknown_inspection;
        } else {
            for (const auto& [field_id, field] : field_map) {
                inspect(field_id);
            }
            inspection.has_live_field = true;
            inspection.has_timestamp = true;
            unknown_inspection = inspection;
        }
    } else if (group.child_fields().empty()) {
        inspect(group.fieldid());
    } else {
        for (const auto field_id : group.child_fields()) {
            inspect(field_id);
        }
    }
    // Match the loader: one explicit true maps the whole column group.
    // With no explicit setting, any vector selects the vector default.
    input.mmap =
        unknown_group_fields
            ? inspection.any_field_mmap
            : (inspection.has_mmap_setting
                   ? inspection.mmap_enabled
                   : (inspection.has_vector ? vector_mmap : scalar_mmap));

    if (plan.storage_version == 3 && !diff.load_external_manifest &&
        projection_rows) {
        input.rows = projection_rows;
    }
    if (!diff.text_indexes_to_create.empty() &&
        !fields->is_external_collection() && inspection.has_live_field &&
        input.bytes) {
        const bool heap = !input.mmap || unknown_group_fields;
        if (group.child_fields().empty()) {
            planned_raw_heap.emplace(FieldId(group.fieldid()), heap);
        } else {
            for (auto id : group.child_fields()) {
                planned_raw_heap.emplace(FieldId(id), heap);
            }
        }
    }
}

// V2 load and replace actions may refer to disjoint children of one file.
void
LegacyMetadataResolver::ResolveBinlogs() {
    auto add_binlog = [&](const auto& entry) -> ResolvedProjection& {
        const auto& [ids, binlog] = entry;
        auto& input = plan.projections.emplace_back();
        input.group.set_fieldid(binlog.fieldid());
        for (auto id : ids) {
            input.group.add_child_fields(id.get());
        }
        const auto& group =
            binlog.child_fields().empty() ? input.group : binlog;
        if (HasSizeHint(group) && MissingDecodedSize(binlog)) {
            // A hint covers all files. Only the remainder can belong to an
            // unsized file, even when several files have missing metadata.
            const auto rows = AddSizes(input, binlog);
            const auto total =
                SupplementMissingRows(group, *fields, plan, input.bytes, rows);
            if (total > input.bytes) {
                uint64_t decoded = 0;
                for (const auto& log : binlog.binlogs()) {
                    decoded =
                        SaturatingAdd(decoded, Nonnegative(log.memory_size()));
                }
                input.max_file_bytes =
                    std::max(input.max_file_bytes, total - decoded);
                input.bytes = total;
            }
        } else {
            AddSizes(input, binlog, fields.get());
        }
        Inspect(input);
        if (!fields->is_external_collection()) {
            plan.ops.emplace_back(LoadBinlogOp{&input});
        }
        return input;
    };
    std::unordered_map<int64_t,
                       std::pair<const Descriptor*, ResolvedProjection*>>
        loads;
    const bool split =
        plan.storage_version == 2 && !diff.binlogs_to_replace.empty();
    if (split) {
        loads.reserve(diff.binlogs_to_load.size());
    }
    for (const auto& entry : diff.binlogs_to_load) {
        auto& input = add_binlog(entry);
        if (split && entry.second.child_fields_size() > 1) {
            loads.try_emplace(input.group.fieldid(), &entry.second, &input);
        }
    }
    for (const auto& entry : diff.binlogs_to_replace) {
        auto& input = add_binlog(entry);
        const auto it = loads.find(input.group.fieldid());
        if (it == loads.end()) {
            continue;
        }
        const auto& [source, loaded] = it->second;
        if (google::protobuf::util::MessageDifferencer::Equals(*source,
                                                               entry.second)) {
            if (loaded->descriptors.empty()) {
                auto& copy = plan.descriptors.emplace_back();
                copy.set_fieldid(source->fieldid());
                *copy.mutable_child_fields() = source->child_fields();
                // The ledger needs only the normalized whole-file total.
                // Keep per-file maxima on each reader for scratch accounting.
                SetProjectionSize(copy, loaded->bytes);
                loaded->descriptors.push_back(&copy);
            }
            input.descriptors = loaded->descriptors;
        }
    }
}

// Preserve the original load/replace order for shared projections.
void
LegacyMetadataResolver::ResolveGroups() {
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
    auto add_groups = [&](const auto& entries) {
        for (const auto& entry : entries) {
            const auto files = CaptureVortexFiles(entry);
            if (!entry.defer_payload) {
                AddProjection(entry.group_id, entry.field_ids, files);
            }
        }
    };
    add_groups(diff.column_groups_to_load);
    add_groups(diff.column_groups_to_replace);
    // Only preparation can guarantee that payload reads are deferred.
    add_groups(diff.column_groups_to_lazyload);
    add_groups(diff.column_groups_to_lazyreplace);
    // Offset and text builds can scan a cold proxy without a load action.
    for (const auto& [id, mmap] : retained) {
        AddProjection(std::nullopt, std::span(&id, 1));
    }

    ResolveUnknown();
}

// Account for planner metadata even when no payload is warmed.
std::optional<VortexLoadEstimate>
LegacyMetadataResolver::CaptureVortexFiles(
    const ColumnGroupLoadAction& action) {
    const auto id = static_cast<size_t>(action.group_id);
    if (id >= diff.column_group_formats.size() ||
        diff.column_group_formats[id] != VortexColumnGroupLocalFormat::Vortex) {
        return std::nullopt;
    }
    const auto& reused = action.policy.reuse_vortex;
    const auto groups = target.GetCachedColumnGroups();
    const auto* group =
        groups && id < groups->size() ? groups->at(id).get() : nullptr;
    auto files = VortexColumnGroup::EstimateLoadCost(
        group,
        action.field_ids.size(),
        reused ? std::optional<size_t>(reused->file_count) : std::nullopt);
    if (reused) {
        files.file_bytes = reused->file_bytes;
        files.rows = projection_rows;
    }
    needs_proxy_schema = true;
    proxy.vortex_metadata_bytes =
        SaturatingAdd(proxy.vortex_metadata_bytes, files.metadata_bytes);
    proxy.coverage_scratch =
        SaturatingAdd(proxy.coverage_scratch, files.coverage_scratch);
    return files;
}

bool
LegacyMetadataResolver::HasSizeHint(const Descriptor& group) const {
    if (plan.field_sizes.empty()) {
        return false;
    }
    if (group.child_fields().empty()) {
        return plan.field_sizes.contains(group.fieldid());
    }
    return std::any_of(group.child_fields().begin(),
                       group.child_fields().end(),
                       [&](auto id) { return plan.field_sizes.contains(id); });
}

// Missing fields from an older schema do not contribute payload.
uint64_t
LegacyMetadataResolver::FieldBytes(FieldId id) const {
    if (!fields->has_field(id)) {
        return 0;
    }
    if (auto it = plan.field_sizes.find(id.get());
        it != plan.field_sizes.end()) {
        return it->second;
    }
    return SaturatingMultiply(projection_rows,
                              FallbackFieldWidth((*fields)[id]));
}

void
LegacyMetadataResolver::SetProjectionSize(Descriptor& group,
                                          uint64_t bytes) const {
    // A uint64_t total needs at most three signed protobuf counters.
    // Record the projection's row count only once.
    auto rows = projection_rows;
    do {
        const auto part = SignedSize(bytes);
        auto* log = group.add_binlogs();
        log->set_entries_num(rows);
        log->set_memory_size(part);
        rows = 0;
        bytes -= part;
    } while (bytes);
}

// Keep one stable summary per source, preserving file maxima for V2.
const Descriptor&
LegacyMetadataResolver::SizedDescriptor(const Descriptor& src) {
    if (const auto it = summaries.find(&src); it != summaries.end()) {
        return *it->second;
    }
    bool missing = src.binlogs().empty();
    bool complete_rows = true;
    uint64_t missing_rows = 0;
    uint64_t known = 0;
    uint64_t rows = 0;
    for (const auto& log : src.binlogs()) {
        const auto size =
            log.memory_size() != 0 ? log.memory_size() : log.log_size();
        const auto count = Nonnegative(log.entries_num());
        complete_rows &= count > 0;
        rows = SaturatingAdd(rows, count);
        known = SaturatingAdd(known, Nonnegative(size));
        if (!size) {
            missing = true;
            missing_rows = SaturatingAdd(missing_rows, count);
        }
    }
    // V2 needs per-file maxima. Keep the original if a signed proto
    // counter cannot represent the sum losslessly.
    auto& dst = plan.descriptors.emplace_back();
    summaries.emplace(&src, &dst);
    dst.set_fieldid(src.fieldid());
    const bool supplement =
        !missing && HasSizeHint(src) && MissingDecodedSize(src);
    // Split projections share a summary, so use the union of actual readers.
    if ((missing || supplement) && src.child_fields_size() > 1 &&
        plan.storage_version == 3 && !payload_fields) {
        auto& active = payload_fields.emplace();
        for (const auto& [id, mmap] : retained) {
            active.insert(id.get());
        }
        diff.ForEachColumnGroup([&](const auto& action) {
            if (!action.defer_payload) {
                for (auto id : action.field_ids) {
                    active.insert(id.get());
                }
            }
        });
    }
    const auto* selected = payload_fields ? &*payload_fields : nullptr;
    // File counts must cover the projection before we replace the whole-field fallback.
    const bool partial = plan.storage_version == 3 && missing_rows &&
                         complete_rows && rows == projection_rows;
    if (supplement || partial) {
        const auto total = SupplementMissingRows(
            src, *fields, plan, known, missing_rows, selected);
        if (partial || total > known) {
            *dst.mutable_child_fields() = src.child_fields();
            SetProjectionSize(dst, total);
            return dst;
        }
    }
    if (!missing && (plan.storage_version != 3 || src.binlogs_size() == 1 ||
                     known > std::numeric_limits<int64_t>::max() ||
                     rows > std::numeric_limits<int64_t>::max())) {
        *dst.mutable_child_fields() = src.child_fields();
        AppendSizes(dst, src);
        return dst;
    }
    if (!missing) {
        *dst.mutable_child_fields() = src.child_fields();
        auto* log = dst.add_binlogs();
        log->set_entries_num(rows);
        log->set_memory_size(known);
        return dst;
    }
    *dst.mutable_child_fields() = src.child_fields();
    const auto bytes = SumProjection(src, [&](int64_t id) {
        return !selected || selected->contains(id) ? FieldBytes(FieldId(id))
                                                   : 0;
    });
    SetProjectionSize(dst, std::max(known, bytes));
    return dst;
}

// A numeric match must also cover the projected manifest fields.
const Descriptor*
LegacyMetadataResolver::FindGroup(std::optional<int> group_id,
                                  std::span<const FieldId> ids) {
    const auto found =
        group_id ? groups_by_id.find(*group_id) : groups_by_id.end();
    const Descriptor* source =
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

    return source;
}

// Fall back to field keys and synthesize only uncovered children.
void
LegacyMetadataResolver::AddProjection(
    std::optional<int> group_id,
    std::span<const FieldId> ids,
    std::optional<VortexLoadEstimate> vortex) {
    const auto* source = FindGroup(group_id, ids);
    auto& projection = plan.projections.emplace_back();
    auto& descriptors = projection.descriptors;
    if (source) {
        descriptors.push_back(&SizedDescriptor(*source));
    } else {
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
            descriptors.push_back(&SizedDescriptor(supplied.Get(i)));
        }
        if (!covered.empty() && covered.size() != ids.size()) {
            // Preserve known sizes and fill only gaps in this projection.
            for (const auto id : ids) {
                if (!covered.insert(id.get()).second) {
                    continue;
                }
                auto [it, inserted] = missing_fields.try_emplace(id);
                if (inserted) {
                    it->second = &plan.descriptors.emplace_back();
                    it->second->set_fieldid(id.get());
                    SetProjectionSize(*it->second, FieldBytes(id));
                }
                descriptors.push_back(it->second);
            }
        } else if (covered.empty() && !supplied.empty() && !vortex) {
            plan.projections.pop_back();
            RememberUnknown(ids);
            return;
        }
    }
    for (auto* descriptor : descriptors) {
        AddSizes(projection, *descriptor);
    }
    if (descriptors.empty()) {
        uint64_t bytes = 0;
        for (auto id : ids) {
            bytes = SaturatingAdd(bytes, FieldBytes(id));
        }
        projection.bytes = projection.max_file_bytes = SignedSize(bytes);
        projection.rows = projection.max_file_rows = projection_rows;
    }
    auto* group = &projection.group;
    group->set_fieldid(group_id ? *group_id : ids.front().get());
    for (const auto id : ids) {
        group->add_child_fields(id.get());
    }

    Inspect(projection);
    if (fields->is_external_collection()) {
        return;
    }
    if (group_id) {
        plan.ops.emplace_back(LoadColumnGroupOp{&projection, vortex});
    } else {
        plan.ops.emplace_back(LoadRetainedSourceOp{&projection});
    }
}

// Remember per-group writers even when the payload is charged only once.
void
LegacyMetadataResolver::RememberUnknown(std::span<const FieldId> ids) {
    unknown_group_fields.insert(
        unknown_group_fields.end(), ids.begin(), ids.end());
    bool has_setting = false;
    bool enabled = false;
    bool vector = false;
    for (const auto id : ids) {
        const auto old = retained.find(id);
        const auto [has_mmap, mmap] = old == retained.end()
                                          ? fields->MmapEnabled(id)
                                          : std::pair{true, old->second};
        has_setting = has_setting || has_mmap;
        enabled = enabled || mmap;
        vector = vector || IsVectorDataType((*fields)[id].get_data_type());
    }
    const bool mmap =
        has_setting ? enabled : (vector ? vector_mmap : scalar_mmap);
    if (mmap) {
        ++unknown_mmap_count;
    }
    unknown_heap = unknown_heap || !mmap;
}

// Share one conservative whole-input bound across missing groups.
void
LegacyMetadataResolver::ResolveUnknown() {
    if (unknown_group_fields.empty()) {
        return;
    }
    auto& input = plan.projections.emplace_back();
    auto* group = &input.group;
    for (const auto& descriptor : supplied) {
        // No field matched this descriptor. Keep measured bytes as a bound,
        // but synthesize sizes only for the unresolved fields below.
        AddSizes(input, descriptor);
    }
    uint64_t unknown_bytes = input.bytes;
    std::sort(unknown_group_fields.begin(), unknown_group_fields.end());
    unknown_group_fields.erase(
        std::unique(unknown_group_fields.begin(), unknown_group_fields.end()),
        unknown_group_fields.end());
    uint64_t projected = 0;
    for (const auto id : unknown_group_fields) {
        group->add_child_fields(id.get());
        projected = SaturatingAdd(projected, FieldBytes(id));
    }
    // The supplied descriptors may cover only unrelated fields.
    if (projected > unknown_bytes) {
        unknown_bytes = projected;

        input.bytes = input.max_file_bytes = SignedSize(projected);
        input.rows = input.max_file_rows = projection_rows;
    }
    Inspect(input);
    input.mmap_counted_by_fallback = true;
    plan.ops.emplace_back(
        UnknownGroupFallbackOp{&input,
                               unknown_mmap_count,
                               unknown_heap && unknown_mmap_count != 0,
                               unknown_bytes});
}

// Compacted manifests may supply only a sampled row width.
void
LegacyMetadataResolver::ResolveSamples(const LoadExternalManifestOp& external) {
    if (external.deferred) {
        return;
    }
    FieldSet selected, heap, mapped;
    const auto select = [&](FieldId id, bool mmap) {
        selected.insert(id.get());
        (mmap ? mapped : heap).insert(id.get());
    };
    for (const auto& [id, mmap] : retained) {
        select(id, mmap);
    }
    diff.ForEachColumnGroup([&](const auto& action) {
        if (!action.defer_payload) {
            for (auto id : action.field_ids) {
                select(id, action.policy.fields.enable_mmap);
            }
        }
    });
    const auto add_external_projection = [&](Descriptor* group) {
        for (auto id : selected) {
            group->add_child_fields(id);
        }
    };
    const auto inspect_sample = [&](ResolvedProjection& sample) {
        Inspect(sample);
        const auto& ids = sample.group.child_fields();
        const auto matches = [&](const FieldSet& backing) {
            return ids.empty()
                       ? backing.contains(sample.group.fieldid())
                       : std::any_of(ids.begin(), ids.end(), [&](auto id) {
                             return backing.contains(id);
                         });
        };
        sample.mmap = matches(mapped);
        sample.external_heap = matches(heap);
    };
    const auto first_sample = plan.projections.size();
    bool has_size = false;
    auto uncovered = plan.field_sizes;
    bool whole_segment = false;
    bool excluded_samples = false;
    std::vector<std::pair<ResolvedProjection*, uint64_t>> missing;
    for (const auto& source : supplied) {
        const auto& ids = source.child_fields();
        const bool anonymous =
            ids.empty() && !fields->has_field(FieldId(source.fieldid()));
        auto& sample = plan.projections.emplace_back();
        auto* group = &sample.group;
        group->set_fieldid(source.fieldid());
        *group->mutable_child_fields() = ids;
        if (anonymous) {
            add_external_projection(group);
        }
        inspect_sample(sample);
        if (!sample.external_heap && !sample.mmap) {
            excluded_samples = true;
            plan.projections.pop_back();
            continue;
        }
        if (!anonymous && !uncovered.empty()) {
            if (ids.empty()) {
                uncovered.erase(source.fieldid());
            }
            for (auto id : ids) {
                uncovered.erase(id);
            }
        }
        const auto unsized_rows = AddSizes(sample, source);
        if (sample.bytes) {
            has_size = true;
            whole_segment |= anonymous;
        }
        if (!anonymous &&
            (!sample.bytes || unsized_rows ||
             (HasSizeHint(source) && MissingDecodedSize(source)))) {
            missing.emplace_back(&sample,
                                 sample.bytes ? unsized_rows : projection_rows);
        }
    }
    // TODO: External refresh must report bytes and field coverage per projection.
    // An anonymous total cannot distinguish missing fields or split Raw and
    // Vortex costs across memory and disk.
    if (whole_segment) {
        return;
    }
    if (has_size) {
        // A named sample may omit another selected field entirely.
        for (const auto& [id, bytes] : uncovered) {
            if (selected.contains(id)) {
                auto& sample = plan.projections.emplace_back();
                sample.group.set_fieldid(id);
                sample.bytes = bytes;
                sample.rows = projection_rows;
                inspect_sample(sample);
            }
        }
        for (const auto& [sample, rows] : missing) {
            if (!sample->rows && !sample->bytes) {
                sample->rows = projection_rows;
            }
            sample->bytes = SupplementMissingRows(
                sample->group, *fields, plan, sample->bytes, rows, &selected);
        }
        return;
    }

    // Replace empty samples so their timestamp rows are counted only once.
    plan.projections.resize(first_sample);
    // Compaction can leave descriptors without sizes. Use the sampled row
    // width first, then the selected schema widths as for missing groups.
    auto& sample = plan.projections.emplace_back();
    add_external_projection(&sample.group);
    // The segment-wide hint includes skipped columns.
    const auto width =
        excluded_samples ? 0 : Nonnegative(target.GetEstimatedBytesPerRow());
    const bool hinted = HasSizeHint(sample.group);
    if (!width || hinted) {
        AddSizes(sample, SizedDescriptor(sample.group));
    }
    if (width &&
        (!hinted || std::any_of(selected.begin(), selected.end(), [&](auto id) {
            return !plan.field_sizes.contains(id);
        }))) {
        sample.rows = projection_rows;
        sample.bytes =
            std::max(sample.bytes,
                     SignedSize(SaturatingMultiply(projection_rows, width)));
    }
    inspect_sample(sample);
}

}  // namespace milvus::segcore::load_resource
