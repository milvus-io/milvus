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

#include <cstdio>
#include <fstream>
#include <thread>
#include "gtest/gtest.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentResourceEstimator.h"

namespace milvus::segcore::test_budget {
using Plan = ChunkedSegmentSealedImpl::PreparedLoadPlan;

inline uint64_t
ReadRss() {
    std::ifstream status("/proc/self/status");
    std::string line;
    while (std::getline(status, line)) {
        unsigned long long kib;
        if (std::sscanf(line.c_str(), "VmRSS: %llu kB", &kib) == 1) {
            return kib * 1024;
        }
    }
    return 0;
}

inline bool
WithinBudget(uint64_t bytes, uint64_t budget) {
    return bytes <= budget || bytes - budget <= budget;
}

// Wrap only the selected batch. The original dispatcher still executes all
// dependencies and waits for workers, but their RSS is outside this window.
struct Sample final : ILoadAction {
    std::unique_ptr<const ILoadAction> inner;
    uint64_t budget;
    bool& ran;

    Sample(std::unique_ptr<const ILoadAction> action, uint64_t bytes, bool& ran)
        : ILoadAction(action->phase),
          inner(std::move(action)),
          budget(bytes),
          ran(ran) {
    }

    void
    Estimate(LoadEstimateContext& ctx) const override {
        inner->Estimate(ctx);
    }

    void
    Execute(LoadExecutionContext& ctx) const override {
        uint64_t peak = 0;
        size_t samples = 0;
        bool valid = true;
        auto read = [&] {
            const auto rss = ReadRss();
            valid &= rss != 0;
            peak = std::max(peak, rss);
            ++samples;
        };
        std::atomic<bool> ready{false};
        std::atomic<bool> start{false};
        std::jthread watcher([&](std::stop_token stop) {
            (void)ReadRss();
            ready.store(true);
            while (!stop.stop_requested()) {
                if (start.load()) {
                    read();
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        });
        while (!ready.load()) {
            std::this_thread::yield();
        }
        const auto baseline = ReadRss();
        start.store(true);
        inner->Execute(ctx);
        watcher.request_stop();
        watcher.join();
        read();
        ASSERT_TRUE(valid && baseline > 0);
        const auto delta = peak > baseline ? peak - baseline : 0;
        EXPECT_TRUE(WithinBudget(delta, budget))
            << "budget=" << budget << " baseline=" << baseline
            << " peak=" << peak << " delta=" << delta << " samples=" << samples;
        ran = true;
    }
};

inline void
CheckBatch(Plan& plan, LoadHandler target, bool measure) {
    LoadActions batch;
    target(plan.load_info, plan.diff, batch);
    ASSERT_EQ(batch.size(), 1);
    const CSegmentLoadEstimateOptions options{1, 1, 1, 1};
    const auto cost = EstimateSelectedLoadActions(
        plan.load_info, plan.diff, plan.fields, options, batch);
    auto budget = cost.profile.added_usage.memory_bytes +
                  cost.profile.private_overhead.memory_bytes +
                  cost.profile.shared_overhead.memory_bytes;
    // Interim inputs are supplied by earlier column actions in the full plan.
    if (target == PrepareInterimIndexes) {
        budget +=
            EstimateSelectedLoadActions(
                plan.load_info, plan.diff, plan.fields, options, plan.actions)
                .resources.interim_index_bytes;
    }
    auto actions = SelectLoadActions(plan.load_info, plan.diff);
    bool ran = false;
    size_t matches = 0;
    for (auto& action : actions) {
        if (typeid(*action) == typeid(*batch.front())) {
            ++matches;
            if (measure) {
                action =
                    std::make_unique<Sample>(std::move(action), budget, ran);
            }
        }
    }
    ASSERT_EQ(matches, 1);
    Plan probe{plan.owner,
               plan.base,
               std::move(plan.load_info),
               plan.fields,
               std::move(plan.diff),
               std::move(actions)};
    milvus::OpContext ctx;
    ASSERT_TRUE(probe.owner->ExecuteLoadPlan(&ctx, probe));
    EXPECT_EQ(ran, measure);
}
}  // namespace milvus::segcore::test_budget
