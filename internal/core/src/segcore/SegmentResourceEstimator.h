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

#include <cstdint>
#include <span>
#include <vector>

#include "pb/cgo_msg.pb.h"
#include "segcore/SegmentLoadInfo.h"
#include "segcore/segment_resource_c.h"

namespace milvus::segcore {

// Native estimate; protobuf conversion belongs to the stateless API boundary.
struct SegmentResourceUsage {
    uint64_t final_memory_bytes{0};
    uint64_t final_disk_bytes{0};
    uint64_t timestamp_memory_bytes{0};
    uint64_t interim_index_bytes{0};
    uint64_t mmap_field_count{0};

    bool
    operator==(const SegmentResourceUsage&) const = default;
};

// Stateless estimates report residency and timestamps without starting load executors.
std::vector<SegmentResourceUsage>
EstimateSegmentResources(const proto::cgo::BatchLoadResourceRequest& request,
                         double string_json_memory_factor = 1);

// Test-only entry point exercising EstimateSegment with explicit DefaultBuffers
// field_index entries (including defaults ordered before real readers).
std::vector<SegmentResourceUsage>
EstimateSegmentResourcesWithDefaultFieldIndicesForTesting(
    const proto::cgo::BatchLoadResourceRequest& request,
    std::span<const int> default_field_indices,
    double string_json_memory_factor = 1);

// Node-wide allowance for concurrent streamed reads.
CLoadResourceUsage
SharedLoadOverheadLimit();

// Metadata-only profile for one execution. Replacements count new allocations
// without deducting old resources. resources.final_* are not part of this API.
struct LoadDiffResourceEstimate {
    SegmentResourceUsage resources;
    CLoadResourceProfile profile{};
    // Subset of added usage and private scratch retained by tiered admission.
    CLoadResourceUsage non_evictable{};
};

// Estimates only actions in diff, without estimating whole-target occupancy.
// All metadata comes from the prepared plan. No field/index payload is read.
LoadDiffResourceEstimate
EstimateLoadDiffResources(const SegmentLoadInfo& target,
                          const LoadDiff& diff,
                          const SealedFieldLayoutPtr& fields,
                          CSegmentLoadEstimateOptions options = {});

}  // namespace milvus::segcore
