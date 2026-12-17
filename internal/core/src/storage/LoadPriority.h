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
#include "cachinglayer/LoadAdmissionController.h"
#include "common/LoadSchedulingPriority.h"
#include "common/OpContext.h"
#include "pb/common.pb.h"

namespace milvus {

// Only High and Low can come from a configured or wire priority.
inline constexpr LoadSchedulingPriority
ToLoadSchedulingPriority(int32_t configured_priority) noexcept {
    return configured_priority == proto::common::LoadPriority::HIGH
               ? LoadSchedulingPriority::High
               : LoadSchedulingPriority::Low;
}

// Two-class readers service Urgent as High.
inline proto::common::LoadPriority
ResolveLoadPriority(const OpContext* ctx,
                    proto::common::LoadPriority configured_priority =
                        proto::common::LoadPriority::HIGH) noexcept {
    const auto priority =
        cachinglayer::LoadAdmissionController::ResolvePriority(
            ctx, ToLoadSchedulingPriority(configured_priority));
    return priority == LoadSchedulingPriority::Low
               ? proto::common::LoadPriority::LOW
               : proto::common::LoadPriority::HIGH;
}

}  // namespace milvus

namespace milvus::storage {

// Snapshot before entering synchronous finalization, where blockingWait
// installs an executor without the original load binding.
struct LoadOrder {
    LoadSchedulingPriority priority{LoadSchedulingPriority::High};
    uint64_t sequence{0};
};

}  // namespace milvus::storage
