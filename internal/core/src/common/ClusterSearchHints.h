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
#include <cstddef>
#include <limits>
#include <memory>
#include <vector>

#include "knowhere/comp/search_hint.h"

namespace milvus {

// Request-local immutable hints. IDs are stable logical identities; the index
// owns every mapping between clusters, physical ranges and original row IDs.
struct ClusterSearchHints {
    int64_t expected_rows = 0;
    int64_t field_id = 0;
    knowhere::BatchSearchHints queries;

    bool
    Valid(int64_t rows, int64_t field, int64_t nq) const {
        if (rows <= 0 || rows != expected_rows || field != field_id ||
            nq <= 0 || queries.size() != static_cast<size_t>(nq)) {
            return false;
        }
        for (const auto& query : queries) {
            if (query) {
                for (auto id : query->clusters) {
                    if (id <= 0) {
                        return false;
                    }
                }
            }
        }
        return true;
    }
};
using ClusterSearchHintsPtr = std::shared_ptr<const ClusterSearchHints>;

// Borrowed CGo buffers are copied before async execution. Invalid optional
// metadata discards the entire hint batch, never manufactures an empty query.
inline ClusterSearchHintsPtr
CopyClusterSearchHints(int64_t rows,
                       int64_t field,
                       const uint8_t* presence,
                       int64_t nq,
                       const int64_t* boundaries,
                       const int64_t* ids,
                       int64_t count) noexcept try {
    // A valid C array must be addressable, including the terminal boundary.
    constexpr auto max_offsets =
        std::numeric_limits<std::ptrdiff_t>::max() / sizeof(int64_t);
    if (rows <= 0 || field <= 0 || nq <= 0 || !presence || !boundaries ||
        count < 0 || static_cast<uint64_t>(nq) >= max_offsets ||
        static_cast<uint64_t>(count) > max_offsets || (count && !ids) ||
        boundaries[0] != 0 || boundaries[nq] != count) {
        return nullptr;
    }
    auto result = std::make_shared<ClusterSearchHints>();
    result->expected_rows = rows;
    result->field_id = field;
    result->queries.resize(nq);
    for (int64_t q = 0; q < nq; ++q) {
        const auto begin = boundaries[q], end = boundaries[q + 1];
        if (presence[q] > 1 || begin < 0 || end < begin || end > count ||
            (!presence[q] && begin != end)) {
            return nullptr;
        }
        if (presence[q]) {
            auto& clusters = result->queries[q].emplace().clusters;
            if (end > begin) {
                clusters.assign(ids + begin, ids + end);
            }
        }
    }
    return result->Valid(rows, field, nq) ? result : nullptr;
} catch (...) {
    // Optional hints are copied on the cgo caller's thread, before async().
    return nullptr;
}
}  // namespace milvus
