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

#include <cstdint>
#include <functional>
#include <span>

namespace milvus::index {

// Borrow the existing append-only scalar column, in logical row coordinates.
// The implementation retains storage independently of the Segment wrapper.
// Published rows cannot be rewritten, cleared or remapped while referenced.
// A visitor is synchronous, visits every row exactly once in increasing order,
// and borrows each contiguous span only during the callback. The caller supplies
// a completed row bound; allocated chunk capacity does not establish readiness.
class GrowingScalarSource {
 public:
    using Visitor =
        std::function<void(int64_t row_begin, std::span<const int64_t> values)>;

    virtual ~GrowingScalarSource() = default;

    virtual void
    VisitRange(int64_t begin, int64_t end, const Visitor& visitor) const = 0;
};

}  // namespace milvus::index
