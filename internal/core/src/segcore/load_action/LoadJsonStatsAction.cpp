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

#include "segcore/load_action/LoadJsonStatsAction.h"
#include "segcore/json_stats/JsonStatsLoadPlan.h"
#include "storage/ThreadPools.h"
#include "cachinglayer/Manager.h"
#include "segcore/load_action/LoadEstimateContext.h"
#include "segcore/load_action/LoadExecutionContext.h"

namespace milvus::segcore {
void
LoadExecutionContext::InstallJsonStats(
    const decltype(LoadDiff::json_stats_to_load)& files) {
    segment.LoadBatchJsonKeyIndexes(
        op_ctx, files, segment_load_info, schema_snapshot, committer);
}

namespace {
using JsonBatch = decltype(LoadDiff::json_stats_to_load);

class LoadJsonStatsAction final : public ILoadAction {
 public:
    explicit LoadJsonStatsAction(JsonBatch files)
        : ILoadAction(Phase::JsonStats), files_(std::move(files)) {
    }

    void
    Estimate(LoadEstimateContext& ctx) const override {
        load_resource::MemoryDiskBytes scratch;
        auto& cache = cachinglayer::Manager::GetInstance();
        const bool background =
            cache.isEvictionEnabled() && cache.GetPrefetchPool();
        const auto& logs = ctx.target.GetJsonKeyStatsLogs();
        for (const auto& [id, load] : files_) {
            const auto it = logs.find(id.get());
            const auto memory = it == logs.end() ? 0 : it->second.memory_size();
            const auto cost = JsonStatsLoadPlan::Prepare(*load).Estimate(
                *load,
                memory,
                ctx.plan.options.json_stats_expansion,
                background);
            scratch.Add(cost.scratch);
            ctx.plan.ops.emplace_back(
                load_resource::LoadJsonStatsOp{cost.resident, cost.pinned});
        }
        auto& peak = ctx.plan.json_scratch;
        peak.memory_bytes = std::max(peak.memory_bytes, scratch.memory_bytes);
        peak.disk_bytes = std::max(peak.disk_bytes, scratch.disk_bytes);
    }

    void
    Execute(LoadExecutionContext& ctx) const override {
        ctx.InstallJsonStats(files_);
    }

 private:
    // Share the prepared protobufs without copying their file lists.
    const JsonBatch files_;
};
}  // namespace

// A wave is one action. Waiting for each wave makes the planned bound
// independent of executor resizing between preparation and execution.
void
AppendJsonStatsWaves(const decltype(LoadDiff::json_stats_to_load)& batch,
                     size_t width,
                     LoadActions& out) {
    AssertInfo(width > 0, "JSON stats wave width must be positive");
    auto it = batch.begin();
    for (size_t remaining = batch.size(); remaining > 0;) {
        const auto size = std::min(width, remaining);
        JsonBatch wave;
        wave.reserve(size);
        for (size_t i = 0; i < size; ++i) {
            wave.insert(*it++);
        }
        out.push_back(std::make_unique<LoadJsonStatsAction>(std::move(wave)));
        remaining -= size;
    }
}

void
PrepareJsonStats(const SegmentLoadInfo&,
                 const LoadDiff& diff,
                 LoadActions& out) {
    for (const auto* batch :
         {&diff.json_stats_to_load, &diff.json_stats_to_replace}) {
        if (!batch->empty()) {
            const size_t width = ComputeThreadPoolMaxThreads(
                MIDDLE_PRIORITY_THREAD_CORE_COEFFICIENT.load());
            AppendJsonStatsWaves(*batch, width, out);
        }
    }
}
}  // namespace milvus::segcore
