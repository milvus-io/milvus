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

#ifdef __cplusplus
extern "C" {
#endif

#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>

#include "common/resource_c.h"
#include "common/type_c.h"
#include "segcore/collection_c.h"

typedef void* CLoadIndexInfo;

CStatus
IsLoadWithDisk(const char* index_type,
               int index_engine_version,
               bool* is_load_with_disk);

CStatus
NewLoadIndexInfo(CLoadIndexInfo* c_load_index_info);

void
DeleteLoadIndexInfo(CLoadIndexInfo c_load_index_info);

CStatus
EstimateLoadIndexResource(CLoadIndexInfo c_load_index_info,
                          LoadResourceRequest* request);

CStatus
EstimateLoadIndexResourceFromSerializedInfo(
    const uint8_t* serialized_load_index_info,
    const uint64_t len,
    LoadResourceRequest* load_resource_request);

bool
TryReserveLoadingResourceWithTimeout(CResourceUsage size,
                                     int64_t millisecond_timeout);

// Returns cache refusal separately from exceptions. On failure, reserved is false.
// A refusal may mean timeout, an oversized request, or cache shutdown.
CStatus
TryReserveLoadingResourceWithStatus(CResourceUsage size,
                                    int64_t millisecond_timeout,
                                    bool* reserved);

void
ReleaseLoadingResource(CResourceUsage size);

void
ChargeLoadedResource(CResourceUsage size);

void
RefundLoadedResource(CResourceUsage size);

CStatus
AppendIndexV2(CTraceContext c_trace, CLoadIndexInfo c_load_index_info);

CStatus
CleanLoadedIndex(CLoadIndexInfo c_load_index_info);

CStatus
FinishLoadIndexInfo(CLoadIndexInfo c_load_index_info,
                    const uint8_t* serialized_load_index_info,
                    const uint64_t len);

CStatus
SetLoadIndexInfoShard(CLoadIndexInfo c_load_index_info, const char* shard);
#ifdef __cplusplus
}
#endif
