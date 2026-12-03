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
#include "common/common_type_c.h"
#include "common/protobuf_utils_c.h"

#ifdef __cplusplus
extern "C" {
#endif

CStatus
BuildClusterGroups(const uint8_t* serialized_centroids,
                   int64_t serialized_size,
                   int32_t field_type,
                   const int64_t* counts,
                   int64_t centroid_count,
                   const char* cluster_type,
                   const char* params_json,
                   int64_t target_rows,
                   int32_t* group_offsets);

typedef void* CClusterDrift;
CStatus
OpenClusterDrift(CClusterDrift* result,
                 const uint8_t* centroids,
                 int64_t size,
                 int32_t field_type,
                 const char* metric,
                 const char* cluster_type,
                 uint32_t first,
                 uint32_t buckets);
CStatus
AccumulateClusterDrift(CClusterDrift handle,
                       const uint8_t* vectors,
                       int64_t bytes,
                       const uint32_t* offsets,
                       int64_t rows,
                       uint8_t is_negative,
                       void* cancellation_source);
CStatus
GetClusterDriftPartialSize(CClusterDrift handle,
                           uint32_t* pos_buckets,
                           uint32_t* neg_buckets,
                           int64_t* dim);
CStatus
ReadClusterDriftPartial(CClusterDrift handle,
                        uint32_t* pos_offsets,
                        uint64_t* pos_counts,
                        double* pos_sums,
                        uint32_t pos_buckets,
                        uint32_t* neg_offsets,
                        uint64_t* neg_counts,
                        double* neg_sums,
                        uint32_t neg_buckets,
                        int64_t dim);
CStatus
MergeClusterDriftPartial(CClusterDrift handle,
                         const uint32_t* pos_offsets,
                         const uint64_t* pos_counts,
                         const double* pos_sums,
                         uint32_t pos_buckets,
                         const uint32_t* neg_offsets,
                         const uint64_t* neg_counts,
                         const double* neg_sums,
                         uint32_t neg_buckets,
                         int64_t dim);
CStatus
FinalizeClusterDrift(CClusterDrift handle,
                     const int64_t* historical,
                     int64_t count,
                     double min_survive_ratio,
                     ProtoLayoutInterface candidate,
                     int64_t* next_counts,
                     uint8_t* degraded_flags,
                     uint8_t* changed);
void
DeleteClusterDrift(CClusterDrift handle);
#ifdef __cplusplus
}
#endif
