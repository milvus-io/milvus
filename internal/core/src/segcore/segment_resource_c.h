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

// Copyable metadata only; never borrows the executable plan or payload buffers.
typedef struct {
    uint64_t memory_base;
    uint64_t disk_base;
    uint64_t read_bytes;
    uint64_t read_task_bytes;
    uint64_t offset_bytes;
    uint64_t offset_task_bytes;
    uint64_t sync_writer_tasks;
    uint64_t async_writer_tasks;
    uint64_t workers;
    uint64_t budget;
    uint64_t chunk_workers;
    uint64_t sync_workers;
    uint64_t async_writer_workers;
    uint64_t writer_buffer;
} CLoadResourceProfile;

typedef struct {
    uint64_t memory_bytes;
    uint64_t disk_bytes;
} CLoadResourcePeak;

// Pure arithmetic. profiles points to count immutable summaries (or null for 0).
CLoadResourcePeak
AggregateSegmentLoadResources(const CLoadResourceProfile* profiles,
                              uint64_t count);

// output must be an empty layout allocated by CreateProtoLayout.
CStatus
EstimateSegmentResourcesFromSerializedInfo(const uint8_t* serialized_request,
                                           uint64_t len,
                                           ProtoLayoutInterface output);

#ifdef __cplusplus
}
#endif
