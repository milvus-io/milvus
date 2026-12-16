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

#include "segcore/SegmentResourceEstimator.h"

#include <algorithm>
#include "segcore/load_resource/LoadResourceFormulas.h"
#include "segcore/load_resource/LoadResourceOpBuilder.h"
#include "segcore/load_resource/LoadResourceOpEstimators.h"
#include "segcore/memory_planner.h"
#include "storage/LoadAdmissionController.h"
#include "storage/LoadConfig.h"
#include "storage/ThreadPools.h"

namespace milvus::segcore {

CLoadResourceUsage
SharedLoadOverheadLimit() {
    auto& admission = storage::LoadAdmissionController::GetInstance();
    const bool async_load = storage::LoadAsyncReadEnabled();
    const auto sync_workers =
        async_load
            ? 0
            : std::max<int64_t>(1, ThreadPools::GetLoadExecutorWorkers());
    const auto workers = load_resource::ReadWorkers(
        async_load, sync_workers, admission.CapacitySlots());
    // V2 still uses synchronous batches in async mode. V3 windows are
    // sized by payload, but ARRAY reads can charge twice that in memory.
    // An oversized cell can exceed either target.
    uint64_t per_worker = FieldDataLoadBatchTargetBytes();
    if (async_load) {
        const uint64_t window = storage::LoadFieldDataReadWindowSizeBytes();
        per_worker =
            std::max(per_worker,
                     SaturatingMultiply(
                         window, load_resource::kArrayReadOverheadFactor));
    }
    const auto bytes = SaturatingMultiply(workers, per_worker);
    const uint64_t budget = admission.CapacityBytes();
    return {budget == 0 ? bytes : std::min(bytes, budget), 0};
}

// QN admission charges the work selected for one prepared LoadDiff.
//
// - added_usage covers new raw fields, defaults, indexes (including text
//   and JSON stats), and struct offsets. Replaced resources may still be live.
// - private_overhead covers per-plan scratch, including external reads and
//   local index builds. shared_overhead records uncapped streaming demand.
// - non_evictable identifies the subset of these costs that
//   survives tiered filtering. Never add it again to the full estimate.
// - Timestamps and interim index inputs are separate so Go can apply the
//   admission policy. Go also reserves stats and delta logs outside the plan.
LoadDiffResourceEstimate
EstimateLoadDiffResources(const SegmentLoadInfo& target,
                          const LoadDiff& diff,
                          const SealedFieldLayoutPtr& fields,
                          CSegmentLoadEstimateOptions options) {
    return EstimateSelectedLoadActions(
        target, diff, fields, options, SelectLoadActions(target, diff));
}

LoadDiffResourceEstimate
EstimateSelectedLoadActions(const SegmentLoadInfo& target,
                            const LoadDiff& diff,
                            const SealedFieldLayoutPtr& fields,
                            CSegmentLoadEstimateOptions options,
                            const LoadActions& actions) {
    if (!diff.HasChanges() && actions.empty()) {
        return {};
    }

    const auto plan = load_resource::BuildPreparedResourcePlan(
        target, diff, fields, options, actions);
    return load_resource::EstimatePreparedResourcePlan(
        plan, load_resource::GetRuntimeLimits(plan.storage_version));
}

}  // namespace milvus::segcore
