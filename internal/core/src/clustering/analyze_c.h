// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#ifdef __cplusplus
extern "C" {
#endif

#include <stdint.h>

#include "clustering/type_c.h"
#include "common/common_type_c.h"

// Returns the non-default clustering backend compiled into this build for
// backend tests, or an empty string when only default Knowhere is linked.
const char*
TestClusterBackendName(void);

CStatus
Analyze(CAnalyze* res_analyze,
        const uint8_t* serialized_analyze_info,
        const uint64_t len,
        const CPluginContext* plugin_context);

// For mode-aware Analyze, cancellation_source may be the native handle from
// NewLoadCancellationSource. The caller keeps it alive through this call.
CStatus
AnalyzeWithCancellation(CAnalyze* res_analyze,
                        const uint8_t* serialized_analyze_info,
                        uint64_t len,
                        const CPluginContext* plugin_context,
                        void* cancellation_source);

// Centroids path is borrowed from analyze until DeleteAnalyze.
CStatus
GetAnalyzeResultMeta(CAnalyze analyze,
                     const char** centroid_path,
                     int64_t* centroid_file_size);

// Use the canonical centroid bytes exported by Analyze and the metric that
// produced them. Open owns an immutable snapshot shared by measurement
// batches. Close after all measurements return.
typedef void* CClusterOwnership;

CStatus
OpenClusterOwnership(CClusterOwnership* result,
                     const uint8_t* serialized_centroids,
                     int64_t centroids_size,
                     int32_t field_type,
                     const char* metric_type,
                     const char* cluster_type);

// Input vectors are row-major in snapshot dtype. IDs are snapshot offsets.
// The caller provides rows offsets and rows output bytes. Empty batches may
// use null buffers. Hits are written only on success.
CStatus
MeasureClusterOwnership(CClusterOwnership handle,
                        const uint8_t* vectors,
                        int64_t vectors_size,
                        const uint32_t* frozen_offsets,
                        int64_t rows,
                        uint8_t* hits);

CStatus
DeleteClusterOwnership(CClusterOwnership handle);

// Callback receives a physically contiguous window. Values are borrowed for
// the duration of the call. Returning zero stops reading immediately.
typedef int (*CSampleVisitor)(uintptr_t user,
                              int64_t first,
                              const uint8_t* values,
                              int64_t rows);
CStatus
VisitClusterSample(const uint8_t* info,
                   uint64_t size,
                   const CPluginContext* plugin,
                   void* cancel,
                   int64_t samples,
                   uint64_t seed,
                   uintptr_t user,
                   CSampleVisitor visitor);

CStatus
DeleteAnalyze(CAnalyze analyze);

#ifdef __cplusplus
};
#endif
