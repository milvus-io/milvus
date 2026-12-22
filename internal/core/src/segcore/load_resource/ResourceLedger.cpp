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

#include "segcore/load_resource/ResourceLedger.h"

#include <algorithm>

#include "common/Utils.h"

namespace milvus::segcore::load_resource {
namespace {

void
Accumulate(CLoadResourceUsage& total, MemoryDiskBytes bytes) {
    total.memory_bytes = SaturatingAdd(total.memory_bytes, bytes.memory_bytes);
    total.disk_bytes = SaturatingAdd(total.disk_bytes, bytes.disk_bytes);
}

MemoryDiskBytes
Maximum(MemoryDiskBytes a, MemoryDiskBytes b) {
    return {std::max(a.memory_bytes, b.memory_bytes),
            std::max(a.disk_bytes, b.disk_bytes)};
}

}  // namespace

void
MemoryDiskBytes::Add(MemoryDiskBytes bytes) {
    memory_bytes = SaturatingAdd(memory_bytes, bytes.memory_bytes);
    disk_bytes = SaturatingAdd(disk_bytes, bytes.disk_bytes);
}

DescriptorResidency::DescriptorResidency(const Descriptor& source) {
    for (const auto& log : source.binlogs()) {
        bytes =
            SaturatingAdd(bytes,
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
SharedDescriptorLedger::Charge(const Descriptor& source,
                               const Descriptor& group,
                               const FieldSet& projected_fields,
                               bool mmap,
                               double expansion,
                               const FieldSet* selected_fields) {
    auto& [bytes, heap_expanded, members, charged_fields] =
        descriptors_.try_emplace(&source, source).first->second;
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
    if (members.size() < projected_fields.size()) {
        intersect(members, projected_fields);
    } else {
        intersect(group.child_fields(), members);
    }
    // A source used only by non-interim fields contributes no interim cost.
    if (selected_fields && !matched) {
        return 0;
    }
    // Disjoint columns share the descriptor's whole-group allowance.
    // Repeated fields may allocate again; do not discount those operations.
    const bool full = first || overlaps || !matched;
    if (!mmap && expansion > 1 && (full || !heap_expanded)) {
        heap_expanded = true;
        const auto expanded = ExpandBytes(bytes, expansion);
        return full ? expanded : expanded - bytes;
    }
    return full ? bytes : 0;
}

void
ResourceLedger::AddResident(MemoryDiskBytes bytes, ResidentScope scope) {
    Accumulate(estimate_.profile.added_usage, bytes);
    if (scope == ResidentScope::SegmentInput) {
        auto& usage = estimate_.resources;
        usage.final_memory_bytes =
            SaturatingAdd(usage.final_memory_bytes, bytes.memory_bytes);
        usage.final_disk_bytes =
            SaturatingAdd(usage.final_disk_bytes, bytes.disk_bytes);
    }
}

void
ResourceLedger::AddPinnedResident(MemoryDiskBytes bytes) {
    AddResident(bytes);
    AddNonEvictable(bytes);
}

void
ResourceLedger::AddPrivateOverhead(MemoryDiskBytes bytes) {
    Accumulate(estimate_.profile.private_overhead, bytes);
}

void
ResourceLedger::AddNonEvictable(MemoryDiskBytes bytes) {
    Accumulate(estimate_.non_evictable, bytes);
}

void
ResourceLedger::AddIndexCost(const LoadResourceRequest& cost,
                             ResidentScope scope) {
    AddResident({cost.final_memory_cost, cost.final_disk_cost}, scope);
    // A reported peak below residency implies no additional scratch.
    const auto scratch = [](uint64_t peak, uint64_t resident) {
        return peak > resident ? peak - resident : 0;
    };
    AddPrivateOverhead({scratch(cost.max_memory_cost, cost.final_memory_cost),
                        scratch(cost.max_disk_cost, cost.final_disk_cost)});
}

size_t
ResourceLedger::BackingHash::operator()(BackingKey key) const noexcept {
    return std::hash<uint64_t>{}(key.id) ^
           (static_cast<size_t>(key.kind) << 1) ^ key.mmap;
}

bool
ResourceLedger::ClaimBacking(BackingKey key) {
    return backings_.insert(key).second;
}

void
ResourceLedger::AddDeduplicatedResident(BackingKey key, MemoryDiskBytes bytes) {
    if (ClaimBacking(key)) {
        AddResident(bytes);
    }
}

void
ResourceLedger::AddDescriptorResident(const Descriptor& source,
                                      const Descriptor& group,
                                      const FieldSet& projected_fields,
                                      bool mmap,
                                      double expansion) {
    const auto bytes =
        descriptors_.Charge(source, group, projected_fields, mmap, expansion);
    AddResident(MemoryDiskBytes::ForBacking(bytes, mmap),
                ResidentScope::SegmentInput);
}

void
ResourceLedger::RecordSerialPeak(SerialPeakGroup group,
                                 MemoryDiskBytes private_scratch,
                                 MemoryDiskBytes non_evictable_peak) {
    auto& peak = peaks_[static_cast<size_t>(group)];
    peak.private_scratch = Maximum(peak.private_scratch, private_scratch);
    peak.non_evictable = Maximum(peak.non_evictable, non_evictable_peak);
}

void
ResourceLedger::AddStreamedReadWork(uint64_t shared_read_scratch,
                                    uint64_t offset_bytes,
                                    uint64_t largest_offset_task,
                                    uint64_t mmap_writer_tasks,
                                    bool async_writer) {
    Accumulate(estimate_.profile.shared_overhead, {shared_read_scratch});
    offset_bytes_ = SaturatingAdd(offset_bytes_, offset_bytes);
    largest_offset_task_ = std::max(
        largest_offset_task_, std::min(offset_bytes, largest_offset_task));
    auto& tasks =
        async_writer ? async_mmap_writer_tasks_ : sync_mmap_writer_tasks_;
    tasks = SaturatingAdd(tasks, mmap_writer_tasks);
}

void
ResourceLedger::AddTimestampBytes(uint64_t bytes) {
    auto& total = estimate_.resources.timestamp_memory_bytes;
    total = SaturatingAdd(total, bytes);
}

void
ResourceLedger::AddMmapFieldCount(uint64_t count) {
    auto& total = estimate_.resources.mmap_field_count;
    total = SaturatingAdd(total, count);
}

void
ResourceLedger::SetInterimIndexBytes(uint64_t bytes) {
    estimate_.resources.interim_index_bytes = bytes;
}

void
ResourceLedger::ApplyExternalVortexFloor(MemoryDiskBytes external_resident,
                                         MemoryDiskBytes floor) {
    AddResident(Maximum(external_resident, floor), ResidentScope::SegmentInput);
}

LoadDiffResourceEstimate
ResourceLedger::Finalize(const RuntimeLimits& limits) const {
    auto result = estimate_;
    auto& overhead = result.profile.private_overhead;
    for (const auto& peak : peaks_) {
        Accumulate(overhead, peak.private_scratch);
        Accumulate(result.non_evictable, peak.non_evictable);
    }
    // Chunk finalization and writers are bounded by both admission slots
    // and their executors. The Go pacer caps shared reads across plans.
    const auto workers = std::min(limits.workers, limits.chunk_workers);
    const auto offsets = std::min(
        offset_bytes_, SaturatingMultiply(workers, largest_offset_task_));
    const auto writers = std::min(
        limits.workers,
        SaturatingAdd(
            std::min(limits.sync_workers, sync_mmap_writer_tasks_),
            std::min(limits.async_writer_workers, async_mmap_writer_tasks_)));
    Accumulate(overhead, {offsets});
    Accumulate(overhead, {SaturatingMultiply(writers, limits.writer_buffer)});
    return result;
}

}  // namespace milvus::segcore::load_resource
