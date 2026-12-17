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
#include "common/Utils.h"
#include "segcore/json_stats/JsonStatsLoadPlan.h"
#include "storage/ThreadPools.h"
#include "cachinglayer/Manager.h"
#include "segcore/load_action/LoadEstimateContext.h"
#include "segcore/load_action/LoadExecutionContext.h"

namespace milvus::segcore {
void
LoadExecutionContext::InstallJsonStats(
    const decltype(LoadDiff::json_stats_to_load)& files, size_t width) {
    segment.LoadBatchJsonKeyIndexes(
        op_ctx, files, width, segment_load_info, schema_snapshot, committer);
}

namespace {
using JsonBatch = decltype(LoadDiff::json_stats_to_load);

class LoadJsonStatsAction final : public ILoadAction {
 public:
    LoadJsonStatsAction(bool replace, size_t width)
        : ILoadAction(Phase::JsonStats), replace_(replace), width_(width) {
    }

    void
    Estimate(LoadEstimateContext& ctx) const override {
        const auto& files = Files(ctx.diff);
        std::vector<uint64_t> memory_peaks, disk_peaks;
        memory_peaks.reserve(files.size());
        disk_peaks.reserve(files.size());
        auto& cache = cachinglayer::Manager::GetInstance();
        const bool background =
            cache.isEvictionEnabled() && cache.GetPrefetchPool();
        const auto& logs = ctx.target.GetJsonKeyStatsLogs();
        for (const auto& [id, load] : files) {
            const auto it = logs.find(id.get());
            const auto memory = it == logs.end() ? 0 : it->second.memory_size();
            const auto cost = JsonStatsLoadPlan::Prepare(*load).Estimate(
                *load,
                memory,
                ctx.plan.options.json_stats_expansion,
                background);
            memory_peaks.push_back(cost.scratch.memory_bytes);
            disk_peaks.push_back(cost.scratch.disk_bytes);
            ctx.plan.ops.emplace_back(
                load_resource::LoadJsonStatsOp{cost.resident, cost.pinned});
        }
        auto& peak = ctx.plan.json_scratch;
        peak.memory_bytes = std::max(peak.memory_bytes, Peak(memory_peaks));
        peak.disk_bytes = std::max(peak.disk_bytes, Peak(disk_peaks));
    }

    void
    Execute(LoadExecutionContext& ctx) const override {
        ctx.InstallJsonStats(Files(ctx.diff), width_);
    }

 private:
    const JsonBatch&
    Files(const LoadDiff& diff) const {
        return replace_ ? diff.json_stats_to_replace : diff.json_stats_to_load;
    }

    // Any K fields can overlap as workers finish at different times.
    uint64_t
    Peak(std::vector<uint64_t>& sizes) const {
        if (sizes.size() > width_) {
            std::nth_element(sizes.begin(),
                             sizes.begin() + width_,
                             sizes.end(),
                             std::greater<>{});
            sizes.resize(width_);
        }
        uint64_t total = 0;
        for (auto bytes : sizes) {
            total = SaturatingAdd(total, bytes);
        }
        return total;
    }

    const bool replace_;
    const size_t width_;
};
}  // namespace

void
AppendJsonStatsBatch(bool replace, size_t width, LoadActions& out) {
    AssertInfo(width > 0, "JSON stats worker count must be positive");
    out.push_back(std::make_unique<LoadJsonStatsAction>(replace, width));
}

void
PrepareJsonStats(const SegmentLoadInfo&,
                 const LoadDiff& diff,
                 LoadActions& out) {
    if (diff.json_stats_to_load.empty() && diff.json_stats_to_replace.empty()) {
        return;
    }
    const size_t width = ComputeThreadPoolMaxThreads(
        MIDDLE_PRIORITY_THREAD_CORE_COEFFICIENT.load());
    if (!diff.json_stats_to_load.empty()) {
        AppendJsonStatsBatch(false, width, out);
    }
    if (!diff.json_stats_to_replace.empty()) {
        AppendJsonStatsBatch(true, width, out);
    }
}
}  // namespace milvus::segcore
