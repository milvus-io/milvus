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

#include <memory>
#include <vector>
#include "monitor/SegmentLoadMetrics.h"

namespace milvus::segcore {
class SegmentLoadInfo;
struct LoadDiff;
struct LoadEstimateContext;
struct LoadExecutionContext;

// One immutable batch per plan. Handlers can emit separate batches for
// additions and replacements, sharing one admission and publication.
struct ILoadAction {
    using Phase = milvus::monitor::SegmentLoadPhase;

    explicit ILoadAction(Phase phase) : phase(phase) {
    }
    virtual ~ILoadAction() = default;
    virtual void
    Estimate(LoadEstimateContext&) const = 0;
    virtual void
    Execute(LoadExecutionContext&) const = 0;

    const Phase phase;
};

using LoadActions = std::vector<std::unique_ptr<const ILoadAction>>;
using LoadHandler = void (*)(const SegmentLoadInfo&,
                             const LoadDiff&,
                             LoadActions&);

void
PrepareJsonStats(const SegmentLoadInfo&, const LoadDiff&, LoadActions&);

void
PrepareTextIndexes(const SegmentLoadInfo&, const LoadDiff&, LoadActions&);

void
PrepareStructOffsets(const SegmentLoadInfo&, const LoadDiff&, LoadActions&);

void
PrepareDefaultFields(const SegmentLoadInfo&, const LoadDiff&, LoadActions&);

void
PrepareLocalTextIndexes(const SegmentLoadInfo&, const LoadDiff&, LoadActions&);

void
PrepareFieldData(const SegmentLoadInfo&, const LoadDiff&, LoadActions&);

void
PrepareTextLobPaths(const SegmentLoadInfo&, const LoadDiff&, LoadActions&);

void
PrepareColumnGroups(const SegmentLoadInfo&, const LoadDiff&, LoadActions&);

void
PrepareExternalColumns(const SegmentLoadInfo&, const LoadDiff&, LoadActions&);

void
PrepareIndexes(const SegmentLoadInfo&, const LoadDiff&, LoadActions&);

void
PrepareInterimIndexes(const SegmentLoadInfo&, const LoadDiff&, LoadActions&);

// Registration order is execution order. Never register an execution-only
// callback: an action must describe its demand before it can run.
inline LoadActions
SelectLoadActions(const SegmentLoadInfo& info, const LoadDiff& diff) {
    static const std::vector<LoadHandler> registry{PrepareIndexes,
                                                   PrepareExternalColumns,
                                                   PrepareColumnGroups,
                                                   PrepareTextLobPaths,
                                                   PrepareFieldData,
                                                   PrepareStructOffsets,
                                                   PrepareTextIndexes,
                                                   PrepareJsonStats,
                                                   PrepareDefaultFields,
                                                   PrepareLocalTextIndexes,
                                                   PrepareInterimIndexes};
    LoadActions selected;
    selected.reserve(registry.size());
    for (const auto prepare : registry) {
        prepare(info, diff, selected);
    }
    return selected;
}
}  // namespace milvus::segcore
