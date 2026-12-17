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

#include "common/Types.h"

// Necessary-condition-tree candidate generation, exposed as a pure query mixin.
// Results are always a candidate superset (including NULL exclusion where
// guaranteed by the reader); the consumer must fetch original values and verify
// the predicate against them.

namespace milvus {
struct RegexLiteralCondition;
}

namespace milvus::index {

class IConditionTreeReader {
 public:
    virtual ~IConditionTreeReader() = default;

    // Input is a validated necessary-condition tree, borrowed for this call.
    // The caller decodes/validates transport data before entering the reader.
    // Unselective or unprunable plans return false, including planner/cost
    // budget exhaustion.
    virtual bool
    CanHandleConditionTree(const RegexLiteralCondition& condition) const = 0;

    // AND-merges a candidate superset into the Count-sized bitmap.
    // Requires a structurally handleable condition tree. Always requires exact
    // predicate refinement against raw values, even for a single literal.
    virtual void
    ConditionTreeCandidates(const RegexLiteralCondition& condition,
                            TargetBitmap& candidates) const = 0;
};

}  // namespace milvus::index
