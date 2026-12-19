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
#include "segcore/load_action/LoadEstimateContext.h"
#include "segcore/load_resource/LoadResourceOpEstimators.h"
#include "segcore/memory_planner.h"
#include "storage/LoadAdmissionController.h"
#include "storage/LoadConfig.h"
#include "storage/ThreadPools.h"

namespace milvus::segcore {
namespace {

load_resource::PreparedResourcePlan
BuildPreparedResourcePlan(const SegmentLoadInfo& target,
                          const LoadDiff& diff,
                          const SealedFieldLayoutPtr& fields,
                          CSegmentLoadEstimateOptions options,
                          const LoadActions& actions) {
    load_resource::PreparedResourcePlan plan;
    plan.fields = fields;
    plan.options = options;
    plan.options.field_sizes = nullptr;
    plan.options.field_size_count = 0;
    for (size_t i = 0; i < options.field_size_count; ++i) {
        const auto& hint = options.field_sizes[i];
        if (hint.bytes > 0) {
            plan.field_sizes.emplace(hint.field_id, hint.bytes);
        }
    }
    plan.ops.reserve(
        diff.binlogs_to_load.size() + diff.binlogs_to_replace.size() +
        diff.column_groups_to_load.size() +
        diff.column_groups_to_replace.size() +
        diff.column_groups_to_lazyload.size() +
        diff.column_groups_to_lazyreplace.size() +
        diff.fields_to_fill_default.size() + diff.text_indexes_to_load.size() +
        diff.text_indexes_to_create.size() + diff.indexes_to_load.size() +
        diff.indexes_to_replace.size());
    plan.rows = load_resource::Nonnegative(target.GetNumOfRows());
    plan.storage_version = target.GetStorageVersion();
    LoadEstimateContext::Resolver::Backings planned_raw_heap, retained;
    const auto& metadata = target.GetProto();
    const auto& supplied = metadata.binlog_paths().empty()
                               ? metadata.estimate_column_groups()
                               : metadata.binlog_paths();
    for (const auto& [name, build] : diff.struct_offsets_to_build) {
        if (build.source && build.retained_source_mmap.has_value()) {
            retained.emplace(*build.source, *build.retained_source_mmap);
        }
    }
    for (const auto& [id, build] : diff.text_indexes_to_create) {
        if (build.retained_source_mmap &&
            !diff.default_field_policies.contains(id)) {
            retained.emplace(id, *build.retained_source_mmap);
        }
    }

    load_resource::BuildInterimIndexOp interim;
    for (const auto& ids : diff.interim_indexes_to_build) {
        for (const auto id : ids) {
            interim.fields.insert(id.get());
        }
    }

    LoadEstimateContext ctx{
        target, diff, plan, supplied, retained, planned_raw_heap, interim};
    for (const auto& action : actions) {
        action->Estimate(ctx);
    }
    return plan;
}

}  // namespace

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

    const auto plan =
        BuildPreparedResourcePlan(target, diff, fields, options, actions);
    return load_resource::EstimatePreparedResourcePlan(
        plan, load_resource::GetRuntimeLimits(plan.storage_version));
}

}  // namespace milvus::segcore
