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
#include "common/common_type_c.h"
#include "common/protobuf_utils_c.h"
#include "common/type_c.h"
#include "indexbuilder/type_c.h"

// Synchronous one-shot helper retained for C/C++ callers and tests.
// Go DataNode uses staged CreateIndexBuilder + LoadIndexData + BuildIndex + CancelIndexBuild.
CStatus
CreateIndex(CIndex* res_index,
            const uint8_t* serialized_build_index_info,
            const uint64_t len);

CStatus
CreateIndexBuilder(CIndex* res_index,
                   const uint8_t* serialized_build_index_info,
                   const uint64_t len);

CStatus
LoadIndexData(CIndex index);

struct ArrowArrayStream;

CStatus
LoadTextIndexData(CIndex index, struct ArrowArrayStream* input);

CStatus
TryReserveIndexBuild(CIndex index, bool* admitted);

CStatus
BuildIndex(CIndex index);

CStatus
CancelIndexBuild(CIndex index);

CStatus
DeleteIndex(CIndex index);

CStatus
BuildJsonKeyIndex(ProtoLayoutInterface c_binary_set,
                  const uint8_t* serialized_build_index_info,
                  const uint64_t len);

CStatus
SerializeIndexAndUpLoad(CIndex index, ProtoLayoutInterface result);

#ifdef __cplusplus
};
#endif
