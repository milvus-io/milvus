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

// Pure positive-only centroid & MCCC refresh accumulator (for AnalyzeMode_VectorClusterRefresh).
typedef void* CClusterRefresh;

CStatus
OpenClusterRefresh(CClusterRefresh* result,
                   const uint8_t* centroids_mccn,
                   int64_t size,
                   int32_t field_type,
                   const char* metric,
                   const char* cluster_type);

CStatus
AccumulateClusterRefresh(CClusterRefresh handle,
                         const uint8_t* vectors,
                         int64_t bytes,
                         const uint32_t* offsets,
                         int64_t rows,
                         void* cancellation_source);

CStatus
FinalizeClusterRefresh(CClusterRefresh handle,
                       const uint8_t* changed_mask,
                       const int64_t* base_counts,
                       int64_t count,
                       uint8_t** output_mccn,
                       int64_t* output_size,
                       int64_t* next_counts,
                       uint8_t* changed);

void
DeleteClusterRefresh(CClusterRefresh handle);

// Stateless vector assigner (for single-stage ClusterShuffleCompaction).
typedef void* CClusterAssigner;

CStatus
OpenClusterAssigner(CClusterAssigner* result,
                    const uint8_t* centroids_mccn,
                    int64_t size,
                    int32_t field_type,
                    const char* metric,
                    const char* cluster_type,
                    const char* params_json);

CStatus
AssignClusterVectors(CClusterAssigner handle,
                     const uint8_t* vectors,
                     int64_t bytes,
                     int64_t rows,
                     uint32_t* offsets_out,
                     float* distances_out,
                     void* cancellation_source);

void
DeleteClusterAssigner(CClusterAssigner handle);

#ifdef __cplusplus
}
#endif
