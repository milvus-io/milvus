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
#include <memory>
#include <span>
#include <string>

namespace milvus::index {

// Borrow append-only VARCHAR chunks without copying character payload. Published
// rows cannot be rewritten or remapped while a pinned view retains them.
// VisitRange is synchronous and visits every requested row once, in row order.
class GrowingStringSource {
 public:
    using Visitor = std::function<void(int64_t row_begin,
                                       std::span<const std::string> values)>;

    class View {
     public:
        virtual ~View() = default;
        virtual void
        VisitRange(int64_t begin,
                   int64_t end,
                   const Visitor& visitor) const = 0;
        virtual bool
        IsNullable() const noexcept = 0;
        virtual void
        CopyValidity(int64_t begin, int64_t count, bool* out) const = 0;
    };

    virtual ~GrowingStringSource() = default;

    // The caller supplies a completed prefix, never allocated capacity. The
    // returned view retains that raw generation and bounds all later visits.
    virtual std::shared_ptr<const View>
    Pin(int64_t row_end) const = 0;
};

}  // namespace milvus::index
