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

#include <optional>

#include "cachinglayer/LoadAdmissionController.h"
#include "storage/LoadPriority.h"

namespace milvus::storage {

// Bind the configured priority only to this load. A shared parent can serve
// multiple translators with different defaults.
struct LoadContext {
    explicit LoadContext(
        const OpContext* parent,
        int32_t configured_priority = proto::common::LoadPriority::HIGH,
        const folly::CancellationToken& caller_token = {})
        : ctx(folly::cancellation_token_merge(parent
                                                  ? parent->cancellation_token
                                                  : folly::CancellationToken{},
                                              caller_token),
              parent ? std::make_optional(parent->sequence_id) : std::nullopt) {
        ctx.runtime_load_priority =
            cachinglayer::LoadAdmissionController::ResolvePriority(
                parent, ToLoadSchedulingPriority(configured_priority));
    }

    OpContext ctx;
};

}  // namespace milvus::storage
