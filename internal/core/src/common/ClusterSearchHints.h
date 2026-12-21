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
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "knowhere/comp/index_param.h"
#include "knowhere/comp/search_hint.h"
#include "knowhere/feature.h"
#include "knowhere/index/index_factory.h"

namespace milvus {

// Blacklist Mode for Cluster Index routing & per-query budget shrinking:
// Uses Knowhere's authoritative `feature::KNN` capability bit so only exact 100%-recall
// KNN indexes (and empty index_type) are excluded while all ANN indexes (including
// external plugin ANN indexes and future Knowhere ANN implementations) are supported with
// zero hardcoded index names.
inline bool
IsClusterSupportedKnowhereIndexType(std::string_view index_type) noexcept {
    if (index_type.empty()) {
        return false;
    }
    return !knowhere::IndexFactory::Instance().FeatureCheck(
        std::string(index_type), knowhere::feature::KNN);
}

// Request-local immutable Sparse Active-Query CSR hints.
// `active_indices` lists strictly ascending query indices in [0, original_nq);
// omitted query indices are implicitly PRUNED_EMPTY.
// `queries` is 1:1 aligned with `active_indices` (`size == M <= original_nq`):
//   - `std::nullopt`: UNCONSTRAINED_FALLBACK (full-segment search at plan topK & base search_params)
//   - `knowhere::SearchHint`: CLUSTER_LIST (`!clusters.empty()`) with optional per-query `topk`
//     and `search_budget` (`0` = inherit batch search config).
struct ClusterSearchHints {
    int64_t expected_rows = 0;
    int64_t field_id = 0;
    int64_t original_nq = 0;
    std::vector<int64_t> active_indices;
    knowhere::BatchSearchHints queries;

    bool
    Valid(int64_t rows, int64_t field, int64_t nq) const {
        if (rows <= 0 || rows != expected_rows || field != field_id ||
            nq <= 0 || nq != original_nq ||
            active_indices.size() > static_cast<size_t>(nq) ||
            queries.size() != active_indices.size()) {
            return false;
        }
        for (size_t i = 0; i < active_indices.size(); ++i) {
            const auto q = active_indices[i];
            if (q < 0 || q >= nq || (i > 0 && q <= active_indices[i - 1])) {
                return false;
            }
            if (const auto& query = queries[i]) {
                if (query->clusters.empty()) {
                    return false;
                }
                for (auto id : query->clusters) {
                    if (id <= 0 || id == std::numeric_limits<int32_t>::max()) {
                        return false;
                    }
                }
            }
        }
        return true;
    }
};
using ClusterSearchHintsPtr = std::shared_ptr<const ClusterSearchHints>;

// Borrowed CGo Sparse CSR buffers are copied before async execution. Invalid optional
// metadata discards the entire hint batch (Fail-Open fallback), never manufactures an empty query.
inline ClusterSearchHintsPtr
CopyClusterSearchHints(int64_t rows,
                       int64_t field,
                       int64_t nq,
                       const uint32_t* query_indices,
                       const uint32_t* cluster_counts,
                       int64_t active_count,
                       const int32_t* ids,
                       int64_t id_count,
                       const int32_t* topks = nullptr,
                       int64_t topks_count = 0,
                       const int32_t* search_budgets = nullptr,
                       int64_t search_budgets_count = 0) noexcept try {
    constexpr auto max_u32_elems =
        std::numeric_limits<std::ptrdiff_t>::max() / sizeof(uint32_t);
    constexpr auto max_i32_elems =
        std::numeric_limits<std::ptrdiff_t>::max() / sizeof(int32_t);
    if (rows <= 0 || field <= 0 || nq <= 0 ||
        nq > static_cast<int64_t>(std::numeric_limits<uint32_t>::max()) ||
        active_count < 0 || active_count > nq || id_count < 0 ||
        static_cast<uint64_t>(active_count) > max_u32_elems ||
        static_cast<uint64_t>(id_count) > max_i32_elems ||
        (active_count > 0 && (!query_indices || !cluster_counts)) ||
        (id_count > 0 && !ids) ||
        (topks_count != 0 && topks_count != active_count) ||
        (topks_count > 0 && !topks) ||
        (search_budgets_count != 0 && search_budgets_count != active_count) ||
        (search_budgets_count > 0 && !search_budgets)) {
        return nullptr;
    }
    auto result = std::make_shared<ClusterSearchHints>();
    result->expected_rows = rows;
    result->field_id = field;
    result->original_nq = nq;
    result->active_indices.reserve(static_cast<size_t>(active_count));
    result->queries.reserve(static_cast<size_t>(active_count));

    int64_t cursor = 0;
    for (int64_t i = 0; i < active_count; ++i) {
        const auto qi = static_cast<int64_t>(query_indices[i]);
        if (qi >= nq || (i > 0 && qi <= result->active_indices.back())) {
            return nullptr;
        }
        const auto cnt = static_cast<int64_t>(cluster_counts[i]);
        if (cnt > id_count - cursor) {
            return nullptr;
        }
        const int32_t tk = topks_count > 0 ? topks[i] : 0;
        const int32_t bg = search_budgets_count > 0 ? search_budgets[i] : 0;
        if (tk < 0 || bg < 0) {
            return nullptr;
        }
        result->active_indices.push_back(qi);
        if (cnt == 0) {
            result->queries.emplace_back(std::nullopt);
            continue;
        }
        knowhere::SearchHint hint;
        hint.clusters.assign(ids + cursor, ids + cursor + cnt);
        hint.topk = static_cast<uint32_t>(tk);
        hint.search_budget = static_cast<uint32_t>(bg);
        result->queries.emplace_back(std::move(hint));
        cursor += cnt;
    }
    if (cursor != id_count) {
        return nullptr;
    }
    return result->Valid(rows, field, nq) ? result : nullptr;
} catch (...) {
    // Optional hints are copied on the cgo caller thread, before async().
    return nullptr;
}

}  // namespace milvus
