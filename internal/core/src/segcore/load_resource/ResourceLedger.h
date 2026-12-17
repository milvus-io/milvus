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

#include <array>
#include <cstdint>
#include <unordered_map>
#include <unordered_set>

#include "pb/segcore.pb.h"
#include "segcore/load_resource/ResourceEstimate.h"
#include "segcore/load_resource/LoadResourceFormulas.h"

namespace milvus::segcore::load_resource {

struct MemoryDiskBytes {
    uint64_t memory_bytes{0};
    uint64_t disk_bytes{0};

    static constexpr MemoryDiskBytes
    ForBacking(uint64_t bytes, bool mmap) {
        return mmap ? MemoryDiskBytes{0, bytes} : MemoryDiskBytes{bytes, 0};
    }

    void
    Add(MemoryDiskBytes bytes);
};

using Descriptor = proto::segcore::FieldBinlog;
using FieldSet = std::unordered_set<int64_t>;

/// Tracks independent projections of one descriptor for heap and mmap.
struct DescriptorResidency {
    explicit DescriptorResidency(const Descriptor& source);

    uint64_t bytes{0};
    bool heap_expanded{false};
    FieldSet members;
    std::array<FieldSet, 2> charged_fields;
};

/// Borrows stable descriptor identities for one estimate. Interim inputs
/// use a separate instance so resident charges cannot discount them.
class SharedDescriptorLedger {
 public:
    // Return the additional bytes for this projection, including any
    // first heap expansion of an already shared descriptor.
    uint64_t
    Charge(const Descriptor& source,
           const Descriptor& group,
           const FieldSet& projected_fields,
           bool mmap,
           double expansion = 1,
           const FieldSet* selected_fields = nullptr);

 private:
    std::unordered_map<const Descriptor*, DescriptorResidency> descriptors_;
};

enum class BackingKind { RetainedVortex, RetainedTextSource, TextArtifact };

struct BackingKey {
    BackingKind kind;
    uint64_t id;
    bool mmap;

    bool
    operator==(const BackingKey&) const = default;
};

enum class SerialPeakGroup {
    DefaultCellScratch,
    DefaultEagerScratch,
    TextWriterScratch,
    TextActiveBuildPeak,
    Count
};

// Only the original segment inputs contribute to resources.final_*.
// All charges contribute to the prepared plan's added_usage.
enum class ResidentScope { PlanOnly, SegmentInput };

/// Aggregates one prepared load. Finalization is repeatable and does not
/// consume the recorded work or mutate the worker limits.
class ResourceLedger {
 public:
    void
    AddResident(MemoryDiskBytes bytes,
                ResidentScope scope = ResidentScope::PlanOnly);
    void
    AddPinnedResident(MemoryDiskBytes bytes);
    void
    AddPrivateOverhead(MemoryDiskBytes bytes);
    // Marks a subset of usage already charged to the plan.
    void
    AddNonEvictable(MemoryDiskBytes bytes);
    void
    AddIndexCost(const LoadResourceRequest& cost,
                 ResidentScope scope = ResidentScope::PlanOnly);
    // Returns true only for the first claim on this physical backing.
    bool
    ClaimBacking(BackingKey key);
    void
    AddDeduplicatedResident(BackingKey key, MemoryDiskBytes bytes);
    void
    AddDescriptorResident(const Descriptor& source,
                          const Descriptor& group,
                          const FieldSet& projected_fields,
                          bool mmap,
                          double expansion);
    // Take component-wise maxima within a group. Different groups add.
    void
    RecordSerialPeak(SerialPeakGroup group,
                     MemoryDiskBytes private_scratch,
                     MemoryDiskBytes non_evictable_peak = {});
    void
    AddStreamedReadWork(uint64_t shared_read_scratch,
                        uint64_t offset_bytes,
                        uint64_t largest_offset_task,
                        uint64_t mmap_writer_tasks,
                        bool async_writer);
    void
    AddTimestampBytes(uint64_t bytes);
    void
    AddMmapFieldCount(uint64_t count = 1);
    void
    SetInterimIndexBytes(uint64_t bytes);
    // Charge the larger of the sample and physical files per backing once.
    void
    ApplyExternalVortexFloor(MemoryDiskBytes external_resident,
                             MemoryDiskBytes floor);
    LoadDiffResourceEstimate
    Finalize(const RuntimeLimits& limits) const;

 private:
    struct BackingHash {
        size_t
        operator()(BackingKey key) const noexcept;
    };
    struct SerialPeak {
        MemoryDiskBytes private_scratch;
        MemoryDiskBytes non_evictable;
    };
    LoadDiffResourceEstimate estimate_{};
    SharedDescriptorLedger descriptors_;
    std::unordered_set<BackingKey, BackingHash> backings_;
    std::array<SerialPeak, static_cast<size_t>(SerialPeakGroup::Count)>
        peaks_{};
    uint64_t offset_bytes_{0};
    uint64_t largest_offset_task_{0};
    uint64_t sync_mmap_writer_tasks_{0};
    uint64_t async_mmap_writer_tasks_{0};
};

}  // namespace milvus::segcore::load_resource
