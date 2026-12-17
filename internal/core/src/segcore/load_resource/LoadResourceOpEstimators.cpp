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

#include "segcore/load_resource/LoadResourceOpEstimators.h"

#include <algorithm>
#include <cmath>
#include <map>
#include <string>
#include <string_view>
#include <variant>

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/StructElementOffsets.h"
#include "common/Utils.h"
#include "index/LoadResource.h"
#include "index/Meta.h"
#include "mmap/ChunkedColumnGroup.h"
#include "segcore/TextColumnCache.h"
#include "segcore/storagev2translator/SystemIndexTranslator.h"
#include "tantivy-wrapper.h"
namespace milvus::segcore::load_resource {

namespace {

constexpr double kExternalStringJsonFactor = 2.0;

// V1 can queue completed reads. V2 and V3 bound concurrent scratch by workers.
void
AddReaderScratch(const ResolvedProjection& input,
                 uint64_t mapped_groups,
                 int64_t version,
                 const RuntimeLimits& limits,
                 ResourceLedger& ledger) {
    const auto bytes = input.bytes;
    const auto rows = input.rows;
    const auto max_file_rows = input.max_file_rows;
    const auto max_file_bytes = input.max_file_bytes;
    const auto& layout = input.inspection;
    if (!bytes) {
        return;
    }
    if (version != 2 && version != 3) {
        // V1 completed Arrow reads can queue outside the executor/budget.
        ledger.AddPrivateOverhead(
            {SaturatingMultiply(bytes, mapped_groups ? 2u : 1u)});
        return;
    }
    const auto overhead_factor =
        layout.has_array ? kArrayReadOverheadFactor : 1u;
    const auto max_cell_bytes = version == 2 ? max_file_bytes : bytes;
    uint64_t chunk_scratch_total = 0;
    uint64_t chunk_scratch_task = 0;
    if (layout.offset_bytes_per_row != 0) {
        // Every cell adds a sentinel; without cell metadata, at most one
        // nonempty cell per row bounds the aggregate offset-vector bytes.
        const auto fallback =
            SaturatingMultiply(bytes, layout.has_sparse ? 6u : 1u);
        const auto total_offsets =
            rows != 0 ? SaturatingMultiply(SaturatingMultiply(rows, 2u),
                                           layout.offset_bytes_per_row)
                      : fallback;
        const auto max_cell_rows = version == 2 ? max_file_rows : rows;
        const auto max_offsets =
            max_cell_rows != 0
                ? SaturatingMultiply(SaturatingAdd(max_cell_rows, 1u),
                                     layout.offset_bytes_per_row)
                : fallback;
        chunk_scratch_total = total_offsets;
        chunk_scratch_task = max_offsets;
    }
    if (layout.vector_array_fields != 0) {
        // Pointer bytes follow vector width. Row offsets, logical lengths
        // and their capacities need at most 20 bytes per row including
        // per-cell sentinels. Nullable child offsets in Arrow account for
        // the extra validity scratch with another source-size reservation.
        const auto row_total =
            rows != 0 ? SaturatingMultiply(SaturatingMultiply(rows, 20u),
                                           layout.vector_array_fields)
                      : SaturatingMultiply(bytes, 5u);
        const auto cell_rows = version == 2 ? max_file_rows : rows;
        const auto row_task =
            cell_rows != 0
                ? SaturatingMultiply(
                      SaturatingAdd(SaturatingMultiply(cell_rows, 16u), 4u),
                      layout.vector_array_fields)
                : SaturatingMultiply(max_cell_bytes, 5u);
        chunk_scratch_total = SaturatingAdd(
            chunk_scratch_total,
            SaturatingAdd(
                row_total,
                SaturatingAdd(VectorArrayPointerBytes(
                                  bytes, layout.vector_array_min_width),
                              layout.vector_array_nullable ? bytes : 0)));
        chunk_scratch_task = SaturatingAdd(
            chunk_scratch_task,
            SaturatingAdd(
                row_task,
                SaturatingAdd(
                    VectorArrayPointerBytes(max_cell_bytes,
                                            layout.vector_array_min_width),
                    layout.vector_array_nullable ? max_cell_bytes : 0)));
    }
    // Each nonempty cell has positive rows and bytes. Either bounds
    // the number of writers when cell counts are unavailable.
    const auto tasks = SaturatingMultiply(mapped_groups, rows ? rows : bytes);
    ledger.AddStreamedReadWork(SaturatingMultiply(bytes, overhead_factor),
                               chunk_scratch_total,
                               chunk_scratch_task,
                               tasks,
                               version == 3 && limits.async_load);
}

// Count timestamps and mapped fields even when warmup defers payload reads.
void
AddReaderMetadata(const ResolvedProjection& input,
                  bool disk,
                  ResourceLedger& ledger) {
    if (input.inspection.has_timestamp) {
        ledger.AddTimestampBytes(SaturatingMultiply(input.rows, 8u));
    }
    if (disk) {
        ledger.AddMmapFieldCount();
    }
}

// Resident descriptors may be shared, while each reader needs its own scratch.
void
AddReader(const ResolvedProjection& input,
          const PreparedResourcePlan& plan,
          const RuntimeLimits& limits,
          ResourceLedger& ledger,
          const VortexLoadEstimate* vortex = nullptr,
          const UnknownGroupFallbackOp* fallback = nullptr) {
    if (!input.inspection.has_live_field) {
        return;
    }
    AddReaderMetadata(input, !fallback && input.mmap, ledger);
    const auto factor = plan.options.string_json_memory_factor;
    const bool expand = input.inspection.has_string_or_json && factor > 1 &&
                        std::isfinite(factor);
    if (vortex && !input.unknown_membership) {
        ledger.AddResident(
            MemoryDiskBytes::ForBacking(
                vortex->EstimatePayloadBytes(input.bytes), input.mmap),
            ResidentScope::SegmentInput);
        return;
    }
    if (!input.unknown_membership && !input.descriptors.empty()) {
        for (const auto* source : input.descriptors) {
            ledger.AddDescriptorResident(*source,
                                         input.group,
                                         input.fields,
                                         input.mmap,
                                         expand ? factor : 1);
        }
    } else {
        const auto resident =
            expand ? ExpandBytes(input.bytes, factor) : input.bytes;
        ledger.AddResident(
            {!input.mmap || input.unknown_membership ? resident : 0,
             input.mmap ? input.bytes : 0},
            ResidentScope::SegmentInput);
    }
    // A heap aggregate can still contain individual mapped readers.
    const auto mapped_groups =
        fallback ? fallback->mmap_groups : uint64_t{input.mmap};
    AddReaderScratch(
        input, mapped_groups, plan.storage_version, limits, ledger);
}

// A serial writer can coexist with its entire output until cache admission.
void
AddTextBuildPeak(const FieldMeta& field,
                 uint64_t docs,
                 bool gather,
                 const LoadResourceRequest& active,
                 ResourceLedger& ledger) {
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
    uint64_t batch_bytes = 0;
    if (gather) {
        constexpr auto slot_bytes = sizeof(int64_t) + sizeof(std::string) +
                                    sizeof(std::string_view) + sizeof(bool) +
                                    sizeof(uint8_t);
        batch_bytes =
            SaturatingAdd(batch * slot_bytes,
                          SaturatingMultiply(std::min<uint64_t>(docs, batch),
                                             field.get_sizeof()));
    } else if (field.uses_element_text_domain()) {
        // The cursor limits parents, while StructTextValues grows per element.
        // During doubling, old and new view and validity buffers can coexist.
        const auto elements =
            std::min<uint64_t>(docs, TextDocumentCount(field, batch, docs));
        const auto slot_bytes =
            sizeof(std::string_view) + (nullable ? sizeof(bool) : 0);
        batch_bytes = SaturatingMultiply(elements, 3 * slot_bytes);
    }
    const auto scratch =
        SaturatingAdd(tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES,
                      SaturatingAdd(null_offsets, batch_bytes));
    ledger.RecordSerialPeak(SerialPeakGroup::TextWriterScratch, {scratch});
    ledger.RecordSerialPeak(SerialPeakGroup::TextActiveBuildPeak,
                            {},
                            {SaturatingAdd(scratch, active.final_memory_cost),
                             active.final_disk_cost});
}

struct TextPayload {
    uint64_t exclusive_bytes;
    uint64_t shared_bytes;
};

// Separate the incremental charge from the full output of the active writer.
TextPayload
ClaimTextPayload(const BuildTextIndexOp& op,
                 const FieldMeta& field,
                 ResourceLedger& ledger) {
    uint64_t payload = 0;
    uint64_t shared_payload = 0;
    bool has_source = false;
    if (!op.defaulted) {
        for (const auto& [ordinal, bytes, covered] : op.sources) {
            has_source |= bytes > 0;
            if (op.retained_source && !covered &&
                ledger.ClaimBacking(
                    {BackingKind::RetainedTextSource, ordinal, false})) {
                ledger.AddPrivateOverhead({bytes});
            }
            // Count each descriptor once per index storage mode.
            if (ledger.ClaimBacking(
                    {BackingKind::TextArtifact, ordinal, op.file_backed})) {
                payload = SaturatingAdd(payload, bytes);
            } else {
                shared_payload = SaturatingAdd(shared_payload, bytes);
            }
        }
    }
    if (op.defaulted) {
        payload =
            field.has_default_value()
                ? SaturatingMultiply(
                      op.docs, field.default_value()->string_data().size())
                : 0;
    } else if (!has_source) {
        payload = SaturatingMultiply(op.docs, FallbackFieldWidth(field));
        if (op.retained_source) {
            const auto offsets =
                field.get_data_type() == DataType::TEXT
                    ? SaturatingMultiply(SaturatingAdd(op.docs, 1u),
                                         sizeof(uint32_t))
                    : 0;
            ledger.AddPrivateOverhead({SaturatingAdd(payload, offsets)});
        }
    }

    return {payload, shared_payload};
}

// Keep document and reader overhead per index, even for shared sources.
LoadResourceRequest
TextArtifactCost(uint64_t bytes,
                 uint64_t docs,
                 bool file_backed,
                 double expansion) {
    const auto artifact_bytes = ExpandBytes(
        SaturatingAdd(bytes, SaturatingMultiply(docs, sizeof(uint32_t))),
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
    return cost;
}

/// Exhaustive visitor. Each overload records one kind of work in this estimate.
struct EstimateOp {
    const PreparedResourcePlan& plan;
    const RuntimeLimits& limits;
    ResourceLedger& ledger;

    void
    operator()(const LoadIndexOp& op) const {
        ledger.AddIndexCost(EstimateIndexResourcesFromLoadInfo(op.info),
                            ResidentScope::SegmentInput);
    }

    void
    operator()(const LoadBinlogOp& op) const {
        AssertInfo(op.input != nullptr,
                   "LoadBinlogOp requires an input projection");
        AddReader(*op.input, plan, limits, ledger);
    }

    void
    operator()(const LoadColumnGroupOp& op) const {
        AssertInfo(op.input != nullptr,
                   "LoadColumnGroupOp requires an input projection");
        AddReader(
            *op.input, plan, limits, ledger, op.vortex ? &*op.vortex : nullptr);
    }

    void
    operator()(const LoadProxyMetadataOp& op) const {
        ledger.AddPinnedResident(
            {SaturatingAdd(SaturatingMultiply(op.schema_bytes, 2u),
                           op.vortex_metadata_bytes)});
        for (auto count : op.lazy_field_counts) {
            // shortcut: refine the per-projection allowance with measured allocations.
            ledger.AddPinnedResident({SaturatingAdd(
                4096 + sizeof(ChunkedColumnGroup),
                SaturatingMultiply(
                    count, sizeof(ProxyChunkColumn) + 2 * sizeof(FieldMeta)))});
        }
    }

    void
    operator()(const UnknownGroupFallbackOp& op) const {
        AssertInfo(op.input != nullptr,
                   "UnknownGroupFallbackOp requires an input projection");
        ledger.AddMmapFieldCount(op.mmap_groups);
        const bool external = plan.fields->is_external_collection();
        if (!external) {
            AddReader(*op.input, plan, limits, ledger, nullptr, &op);
        }
        if (op.mixed_backing) {
            const auto factor = external
                                    ? kExternalStringJsonFactor
                                    : plan.options.string_json_memory_factor;
            const auto bytes =
                op.input->mmap && op.input->inspection.has_string_or_json &&
                        factor > 1
                    ? ExpandBytes(op.whole_input_bytes, factor)
                    : op.whole_input_bytes;
            ledger.AddResident(
                MemoryDiskBytes::ForBacking(bytes, !op.input->mmap));
        }
    }

    // A segment-wide sample cannot apportion bytes across heap and mmap.
    // Reserve both when both modes read and apply the physical floor only once.
    void
    operator()(const LoadExternalManifestOp& op) const {
        MemoryDiskBytes resident{};
        uint64_t bytes = 0;
        // A compacted sample can cover several physical projections.
        const bool planned = op.heap || op.mmap_groups || op.deferred;
        ledger.AddMmapFieldCount(op.mmap_groups);
        for (const auto* input : op.samples) {
            const bool disk = input->mmap;
            const bool heap = planned
                                  ? input->external_heap
                                  : !input->mmap || input->unknown_membership;
            AddReaderMetadata(
                *input,
                !planned && disk && !input->mmap_counted_by_fallback,
                ledger);
            if (op.deferred) {
                continue;
            }
            const auto memory =
                input->inspection.has_string_or_json
                    ? ExpandBytes(input->bytes, kExternalStringJsonFactor)
                    : input->bytes;
            resident.Add({heap ? memory : 0, disk ? input->bytes : 0});
            bytes = SaturatingAdd(bytes, input->bytes);
        }
        ledger.ApplyExternalVortexFloor(resident, op.vortex_floor);
        const auto factor = plan.options.external_raw_data_factor;
        if (bytes && factor > 1 && std::isfinite(factor)) {
            ledger.AddPrivateOverhead({ExpandBytes(bytes, factor - 1)});
        }
    }

    void
    operator()(const LoadRetainedSourceOp& op) const {
        AssertInfo(op.input != nullptr,
                   "LoadRetainedSourceOp requires an input projection");
        AddReader(*op.input, plan, limits, ledger);
    }

    // Offset and text builds may scan siblings in the same sparse file.
    void
    operator()(const LoadRetainedVortexOp& op) const {
        const auto& source = op.source;
        ledger.AddDeduplicatedResident(
            {BackingKind::RetainedVortex,
             static_cast<uint64_t>(source.group_key.get()),
             source.mmap},
            MemoryDiskBytes::ForBacking(source.file_bytes, source.mmap));
    }

    void
    operator()(const FillDefaultFieldOp& op) const {
        const auto& [id, cost, mmap] = op;
        ledger.AddPinnedResident({cost.metadata_bytes});
        const auto bytes = op.ResidentBytes();
        ledger.AddResident(MemoryDiskBytes::ForBacking(bytes, mmap),
                           ResidentScope::SegmentInput);
        if (mmap) {
            ledger.AddMmapFieldCount();
        }
        if (id.get() == TimestampFieldID.get()) {
            ledger.AddTimestampBytes(
                SaturatingMultiply(Nonnegative(plan.rows), 8u));
        }
        // DefaultValueChunkTranslator builds one local Arrow cell at a
        // time. There is no binlog reader or parallel writer fan-out.
        const auto cell = cost.cell_bytes;
        const auto retained = cost.retained_bytes;
        const auto scratch =
            SaturatingAdd(cell, mmap && cell != 0 ? limits.writer_buffer : 0);
        ledger.RecordSerialPeak(SerialPeakGroup::DefaultCellScratch, {scratch});
        if (retained != 0) {
            ledger.AddNonEvictable(MemoryDiskBytes::ForBacking(retained, mmap));
            ledger.RecordSerialPeak(
                SerialPeakGroup::DefaultEagerScratch, {}, {scratch});
        }
    }

    void
    operator()(const BuildSystemPkOp& op) const {
        const auto type = op.type;
        const auto rows = plan.rows;
        const auto bytes =
            storagev2translator::PkIndexTranslator::EstimateBytes(
                type, rows, op.sorted);
        ledger.AddResident({Nonnegative(bytes)});
        if (type == DataType::INT64) {
            const auto scratch =
                SaturatingMultiply(Nonnegative(rows), sizeof(int64_t));
            ledger.AddPrivateOverhead({scratch});
            ledger.AddNonEvictable({scratch});
        }
    }

    void
    operator()(const BuildInterimIndexOp& op) const {
        uint64_t bytes = op.default_bytes;
        SharedDescriptorLedger sources;
        for (const auto* input : op.inputs) {
            if (input->descriptors.empty()) {
                bytes = SaturatingAdd(bytes, input->bytes);
                continue;
            }
            for (const auto* source : input->descriptors) {
                bytes = SaturatingAdd(bytes,
                                      sources.Charge(*source,
                                                     input->group,
                                                     input->fields,
                                                     false,
                                                     1,
                                                     &op.fields));
            }
        }
        ledger.SetInterimIndexBytes(bytes);
    }

    void
    operator()(const BuildStructOffsetsOp& op) const {
        ledger.AddPinnedResident({SaturatingMultiply(
            StructElementOffsetsSealed::EstimateBytes(Nonnegative(plan.rows)),
            op.count)});
    }

    void
    operator()(const LoadJsonStatsOp& op) const {
        const auto bytes = ArtifactBytes(op.memory_bytes,
                                         op.encoded_bytes,
                                         plan.options.json_stats_expansion,
                                         op.mmap);
        ledger.AddResident(MemoryDiskBytes::ForBacking(bytes, op.mmap));
    }

    void
    operator()(const LoadTextIndexOp& op) const {
        static const std::map<std::string, std::string> legacy_params{
            {index::INDEX_TYPE, index::INVERTED_INDEX_TYPE}};
        static const std::map<std::string, std::string> packed_params{
            {index::INDEX_TYPE, index::INVERTED_INDEX_TYPE},
            {index::SCALAR_INDEX_ENGINE_VERSION, "3"}};

        ledger.AddIndexCost(index::ScalarIndexLoadResource(
            DataType::VARCHAR,
            IndexVersion(0),
            ArtifactBytes(op.index_bytes,
                          op.log_bytes,
                          plan.options.text_index_expansion,
                          op.mmap),
            op.packed ? packed_params : legacy_params,
            op.mmap,
            TextDocumentCount((*plan.fields)[op.id], plan.rows)));
    }

    void
    operator()(const BuildTextIndexOp& op) const {
        const auto& field = (*plan.fields)[op.id];
        const auto [payload, shared_payload] =
            ClaimTextPayload(op, field, ledger);
        const auto artifact_cost = [&](uint64_t bytes) {
            return TextArtifactCost(bytes,
                                    op.docs,
                                    op.file_backed,
                                    plan.options.text_index_expansion);
        };
        const auto cost = artifact_cost(payload);
        ledger.AddIndexCost(cost);
        // Local builds finish one at a time before their output is owned by
        // a cache slot. Tiered admission must cover the active build's output.
        // Any one field may account for the whole shared group. Deduplicate
        // only the aggregate, never the output paired with this writer.
        const auto active =
            shared_payload
                ? artifact_cost(SaturatingAdd(payload, shared_payload))
                : cost;

        AddTextBuildPeak(field, op.docs, op.gather, active, ledger);
    }
};
}  // namespace

LoadDiffResourceEstimate
EstimatePreparedResourcePlan(const PreparedResourcePlan& plan,
                             const RuntimeLimits& limits) {
    ResourceLedger ledger;
    ledger.AddPinnedResident({plan.lob_path_bytes, 0});
    ledger.AddPrivateOverhead({plan.json_scratch, 0});
    ledger.AddNonEvictable({plan.json_scratch, 0});
    const EstimateOp estimate{plan, limits, ledger};
    for (const auto& op : plan.ops) {
        std::visit(estimate, op);
    }
    return ledger.Finalize(limits);
}

}  // namespace milvus::segcore::load_resource
