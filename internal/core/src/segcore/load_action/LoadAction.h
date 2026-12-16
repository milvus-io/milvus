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

#include <vector>
#include "monitor/SegmentLoadMetrics.h"

namespace milvus::segcore {
class SegmentLoadInfo;
struct LoadDiff;
struct LoadEstimateContext;
struct LoadExecutionContext;

// Stateless, process-lifetime batch handlers. All per-plan inputs (including
// mmap and lazy policies) live in the owning plan, never in a handler.
struct ILoadAction {
    using Phase = monitor::SegmentLoadPhase;

    virtual ~ILoadAction() = default;
    virtual Phase
    TimingPhase() const = 0;
    virtual bool
    Needed(const SegmentLoadInfo&, const LoadDiff&) const = 0;
    virtual void
    Estimate(LoadEstimateContext&) const = 0;
    virtual void
    Execute(LoadExecutionContext&) const = 0;
};

using LoadActions = std::vector<const ILoadAction*>;

// Registration order is execution order. Never register an execution-only
// callback: an action must describe its demand before it can run.
inline LoadActions
SelectLoadActions(const SegmentLoadInfo& info, const LoadDiff& diff) {
    static const LoadActions registry{};
    LoadActions selected;
    selected.reserve(registry.size());
    for (const auto* action : registry) {
        if (action->Needed(info, diff)) {
            selected.push_back(action);
        }
    }
    return selected;
}
}  // namespace milvus::segcore
