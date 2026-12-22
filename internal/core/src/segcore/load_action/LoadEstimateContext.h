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

#include "segcore/load_resource/LegacyMetadataResolver.h"

namespace milvus::segcore {

// Scratch shared only during one estimate. Never retained across admission.
struct LoadEstimateContext {
    using Resolver = load_resource::LegacyMetadataResolver;
    const SegmentLoadInfo& target;
    const LoadDiff& diff;
    load_resource::PreparedResourcePlan& plan;
    const Resolver::Groups& supplied;
    const Resolver::Backings& retained;
    Resolver::Backings& planned_raw_heap;
    load_resource::BuildInterimIndexOp& interim;
    bool resolved{false};

    // Split V2 projections and retained siblings can share descriptors.
    // Resolve their physical backing together, once per estimate.
    void
    ResolveInputs() {
        if (!resolved) {
            Resolver(plan, target, diff, supplied, retained, planned_raw_heap)
                .Resolve();
            // Installing the primary column also installs the PK slot.
            // Its warmup must be charged once across split projections.
            const auto pk = plan.fields->get_primary_field_id();
            if (pk && !diff.pk_index_warmup.empty() &&
                (plan.storage_version < 2 || diff.pk_index_warmup == "sync")) {
                plan.ops.emplace_back(load_resource::BuildSystemPkOp{
                    (*plan.fields)[*pk].get_data_type(), diff.pk_index_sorted});
            }
            resolved = true;
        }
    }
};
}  // namespace milvus::segcore
