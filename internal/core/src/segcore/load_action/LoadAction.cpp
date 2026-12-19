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

#include "segcore/load_action/LoadAction.h"

namespace milvus::segcore {
// Registration order is execution order. Never register an execution-only
// callback: an action must describe its demand before it can run.
std::span<const LoadHandler>
BuiltinLoadHandlers() {
    static constexpr LoadHandler registry[]{PrepareIndexes,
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
    return registry;
}

LoadActions
SelectLoadActions(const SegmentLoadInfo& info, const LoadDiff& diff) {
    const auto registry = BuiltinLoadHandlers();
    LoadActions selected;
    selected.reserve(registry.size());
    for (const auto prepare : registry) {
        prepare(info, diff, selected);
    }
    return selected;
}
}  // namespace milvus::segcore
