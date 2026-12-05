// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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

typedef void* CClusterHead;
typedef int (*CClusterHeadWriter)(uintptr_t user,
                                  const char* name,
                                  const uint8_t* data,
                                  uint64_t size);

int32_t
ClusterHeadCurrentVersion();
// All calls are synchronous. The optional cancellation source from
// NewLoadCancellationSource must remain alive for the duration of the call.
CStatus
BuildClusterHead(const uint8_t* snapshot,
                 uint64_t snapshot_size,
                 const uint8_t* centroids,
                 uint64_t centroids_size,
                 void* cancellation_source,
                 uintptr_t user,
                 CClusterHeadWriter writer);
CStatus
LoadClusterHead(CClusterHead* output,
                const uint8_t* snapshot,
                uint64_t snapshot_size,
                const char* const* file_names,
                const uint8_t* const* file_datas,
                const uint64_t* file_sizes,
                size_t file_count);
// Release the loaded index after its outstanding searches return.
void
DeleteClusterHead(CClusterHead head);
// queries contains nq row-major vectors in snapshot dtype. Each output has
// space for nq * topk entries. Labels index the snapshot's stable ID table.
CStatus
SearchClusterHead(CClusterHead head,
                  const uint8_t* queries,
                  uint64_t query_bytes,
                  int64_t nq,
                  int64_t topk,
                  int64_t* labels,
                  float* distances,
                  void* cancellation_source);
#ifdef __cplusplus
}
#endif
