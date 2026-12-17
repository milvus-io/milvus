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

#include <cstdint>
#include "common/OpContext.h"
#include "pb/common.pb.h"

namespace milvus {

// Internal OpContext value for Search demand loads. Never send it as a proto priority.
inline constexpr int32_t kUrgentRuntimeLoadPriority = 2;

// Two-class readers service Urgent as High.
inline milvus::proto::common::LoadPriority
ResolveLoadPriority(const milvus::OpContext* ctx,
                    milvus::proto::common::LoadPriority configured_priority =
                        milvus::proto::common::LoadPriority::HIGH) {
    if (ctx == nullptr || !ctx->runtime_load_priority) {
        return configured_priority;
    }
    const auto priority = *ctx->runtime_load_priority;
    return priority == milvus::proto::common::LoadPriority::HIGH ||
                   priority == kUrgentRuntimeLoadPriority
               ? milvus::proto::common::LoadPriority::HIGH
               : milvus::proto::common::LoadPriority::LOW;
}

}  // namespace milvus

namespace milvus::storage {

// Local CPU and admission classes; distinct from the two-class wire priority.
enum class LoadSchedulingPriority { Urgent, High, Low };

// Snapshot before entering synchronous finalization, where blockingWait
// installs an executor without the original load binding.
struct LoadOrder {
    LoadSchedulingPriority priority{LoadSchedulingPriority::High};
    uint64_t sequence{0};
};

}  // namespace milvus::storage
