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

#include <stddef.h>
#include <stdint.h>
#include "common/protobuf_utils_c.h"
#include "common/type_c.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    uint64_t memory_bytes;
    uint64_t disk_bytes;
} CLoadResourceUsage;

// Byte counts only. Shared demand is uncapped so releases are reversible.
typedef struct {
    // New allocations retained after execution, without subtracting old ones.
    CLoadResourceUsage added_usage;
    // Temporary costs exclusive to this plan, including index load scratch.
    CLoadResourceUsage private_overhead;
    CLoadResourceUsage shared_overhead;
} CLoadResourceProfile;

typedef struct {
    int64_t field_id;
    int64_t bytes;
} CLoadFieldSizeHint;

typedef struct {
    double text_index_expansion;
    double json_stats_expansion;
    double string_json_memory_factor;
    double external_raw_data_factor;
    // Borrowed only for the synchronous estimate. Totals are per field.
    const CLoadFieldSizeHint* field_sizes;
    size_t field_size_count;
} CSegmentLoadEstimateOptions;

CStatus
GetSharedLoadOverheadLimit(CLoadResourceUsage* output);

// output must be an empty layout allocated by CreateProtoLayout.
CStatus
EstimateSegmentResourcesFromSerializedInfo(const uint8_t* serialized_request,
                                           uint64_t len,
                                           double string_json_memory_factor,
                                           ProtoLayoutInterface output);

#ifdef __cplusplus
}
#endif
