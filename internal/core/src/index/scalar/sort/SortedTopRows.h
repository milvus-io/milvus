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

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

#include "index/scalar/sort/IndexStructure.h"

namespace milvus::index::detail {

template <typename T, typename Mask>
std::optional<std::vector<int64_t>>
TrySortedTopRows(std::span<const IndexStructure<T>> entries,
                 const Mask& excluded,
                 bool ascending,
                 size_t limit) {
    const size_t n = entries.size();
    if (limit == 0 || limit >= n || n != excluded.size()) {
        return std::nullopt;
    }
    // A filter may exclude the entire leading end of the index. Bound the
    // extra work before falling back; avoid multiplying an unbounded limit.
    constexpr size_t probes_per_row = 8;
    const size_t budget =
        limit > n / probes_per_row ? n : limit * probes_per_row;
    std::vector<int64_t> rows;
    rows.reserve(limit);
    for (size_t i = 0; i < budget; ++i) {
        const auto offset = entries[ascending ? i : n - 1 - i].idx_;
        if (static_cast<size_t>(offset) >= n) {
            return std::nullopt;  // Not an offset in this segment's mask.
        }
        if (!excluded[offset]) {
            rows.push_back(offset);
            if (rows.size() == limit) {
                return rows;
            }
        }
    }
    if (budget == n) {
        return rows;  // Exhausted: even a short (or empty) page is complete.
    }
    return std::nullopt;
}

}  // namespace milvus::index::detail
