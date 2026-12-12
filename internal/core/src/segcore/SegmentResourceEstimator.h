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
#include <vector>

#include "pb/cgo_msg.pb.h"
#include "segcore/SegmentLoadInfo.h"
#include "segcore/segment_resource_c.h"

namespace milvus::segcore {

// Estimates one loader batch from metadata only. Runtime limits are read once;
// all per-segment and batch arithmetic runs without holding a global lock.
proto::cgo::BatchLoadResourceResponse
EstimateSegmentResources(const proto::cgo::BatchLoadResourceRequest& request);

// Native estimate; protobuf conversion belongs to the stateless API boundary.
struct SegmentResourceUsage {
    uint64_t max_memory_bytes{0};
    uint64_t max_disk_bytes{0};
    uint64_t final_memory_bytes{0};
    uint64_t final_disk_bytes{0};
    uint64_t timestamp_memory_bytes{0};
    uint64_t interim_index_bytes{0};
    uint64_t mmap_field_count{0};
    std::vector<uint64_t> field_gpu_memory_bytes;

    bool
    operator==(const SegmentResourceUsage&) const = default;
};

// Node-wide allowance for concurrent streamed reads.
CLoadResourceUsage
SharedLoadOverheadLimit();

// Metadata-only profile for one execution. Replacements count new allocations
// without deducting old resources. resources.final_* are not part of this API.
struct LoadDiffResourceEstimate {
    SegmentResourceUsage resources;
    CLoadResourceProfile profile{};
    // Local build scratch is incurred before the tiered cache owns the reader.
    uint64_t local_text_build_memory_bytes{0};
};

// Estimates only actions in diff, without estimating whole-target occupancy.
// Input must describe exactly one segment. No field/index payload is read.
LoadDiffResourceEstimate
EstimateLoadDiffResources(const proto::cgo::BatchLoadResourceRequest& request,
                          const SegmentLoadInfo& target,
                          const LoadDiff& diff,
                          const SealedFieldLayoutPtr& fields,
                          double text_index_expansion = 1,
                          double json_stats_expansion = 1);

}  // namespace milvus::segcore
