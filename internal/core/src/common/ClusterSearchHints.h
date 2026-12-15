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

#include <algorithm>
#include <charconv>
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
#include "nlohmann/json.hpp"

namespace milvus {

// Returns true iff index_type is a dense-float CPU ANN Knowhere index eligible for
// Cluster Index pruning and sub-bucket search hints. Exact brute-force indexes
// (INDEX_FAISS_IDMAP / "FLAT", INDEX_SVS_FLAT), GPU indexes (GPU_*), and non-dense-float
// indexes return false so Phase-2 always falls back to full-segment search.
inline bool
IsClusterSupportedKnowhereIndexType(std::string_view index_type) noexcept {
    return index_type == knowhere::IndexEnum::INDEX_HNSW ||
           index_type == knowhere::IndexEnum::INDEX_HNSW_SQ ||
           index_type == knowhere::IndexEnum::INDEX_HNSW_PQ ||
           index_type == knowhere::IndexEnum::INDEX_HNSW_PRQ ||
           index_type == knowhere::IndexEnum::INDEX_HNSW_RABITQ ||
           index_type == knowhere::IndexEnum::INDEX_FAISS_IVFFLAT ||
           index_type == knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC ||
           index_type == knowhere::IndexEnum::INDEX_FAISS_IVFSQ8 ||
           index_type == knowhere::IndexEnum::INDEX_FAISS_IVFSQ_CC ||
           index_type == knowhere::IndexEnum::INDEX_FAISS_IVFPQ ||
           index_type == knowhere::IndexEnum::INDEX_FAISS_IVFRABITQ ||
           index_type == knowhere::IndexEnum::INDEX_FAISS_IVFRABITQ_FASTSCAN ||
           index_type == knowhere::IndexEnum::INDEX_FAISS_SCANN ||
           index_type == knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR ||
           index_type == knowhere::IndexEnum::INDEX_DISKANN ||
           index_type == knowhere::IndexEnum::INDEX_AISAQ;
}

// Matches clusteringpb.VectorQueryClusterHint.Mode wire enum values verbatim.
inline constexpr uint8_t kClusterHintModeUnconstrainedFallback = 0;
inline constexpr uint8_t kClusterHintModePrunedEmpty = 1;
inline constexpr uint8_t kClusterHintModeClusterList = 2;

struct ClusterQueryBudget {
    int64_t total_mccc = 0;
    int64_t budget_k = 0;
    int32_t minimal_k = 0;
};

// Request-local immutable hints. IDs are stable logical identities (> 0); the index
// owns every mapping between clusters, physical ranges and original row IDs.
struct ClusterSearchHints {
    int64_t expected_rows = 0;
    int64_t field_id = 0;
    knowhere::BatchSearchHints queries;
    std::vector<ClusterQueryBudget> budgets;

    bool
    Valid(int64_t rows, int64_t field, int64_t nq) const {
        if (rows <= 0 || rows != expected_rows || field != field_id ||
            nq <= 0 || queries.size() != static_cast<size_t>(nq)) {
            return false;
        }
        if (!budgets.empty() && budgets.size() != static_cast<size_t>(nq)) {
            return false;
        }
        for (const auto& query : queries) {
            if (query) {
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

// Borrowed CGo buffers are copied before async execution. Invalid optional
// metadata discards the entire hint batch (Fail-Open fallback), never manufactures an empty query.
inline ClusterSearchHintsPtr
CopyClusterSearchHints(int64_t rows,
                       int64_t field,
                       const uint8_t* modes,
                       int64_t nq,
                       const int64_t* boundaries,
                       const int32_t* ids,
                       int64_t count,
                       const int64_t* total_mccc = nullptr,
                       const int64_t* budget_k = nullptr,
                       const int32_t* minimal_k = nullptr) noexcept try {
    constexpr auto max_offsets =
        std::numeric_limits<std::ptrdiff_t>::max() / sizeof(int64_t);
    constexpr auto max_ids =
        std::numeric_limits<std::ptrdiff_t>::max() / sizeof(int32_t);
    if (rows <= 0 || field <= 0 || nq <= 0 || !modes || !boundaries ||
        count < 0 || static_cast<uint64_t>(nq) >= max_offsets ||
        static_cast<uint64_t>(count) > max_ids || (count && !ids) ||
        boundaries[0] != 0 || boundaries[nq] != count) {
        return nullptr;
    }
    auto result = std::make_shared<ClusterSearchHints>();
    result->expected_rows = rows;
    result->field_id = field;
    result->queries.resize(nq);
    result->budgets.resize(nq);
    for (int64_t q = 0; q < nq; ++q) {
        const auto mode = modes[q];
        const auto begin = boundaries[q], end = boundaries[q + 1];
        if (mode > kClusterHintModeClusterList || begin < 0 || end < begin ||
            end > count) {
            return nullptr;
        }
        if (mode == kClusterHintModeUnconstrainedFallback) {
            if (begin != end) {
                return nullptr;
            }
            if (minimal_k != nullptr && minimal_k[q] > 0) {
                result->budgets[q].minimal_k = minimal_k[q];
            }
            // Leave queries[q] as std::nullopt (unconstrained segment ANN;
            // budgets[q].minimal_k > 0 enables minimal-scope clamping on group-hit fallback).
            continue;
        }
        if (mode == kClusterHintModePrunedEmpty) {
            if (begin != end) {
                return nullptr;
            }
            result->queries[q].emplace();
            continue;
        }
        // kClusterHintModeClusterList requires at least 1 positive cluster_local_id.
        if (begin == end) {
            return nullptr;
        }
        auto& hint = result->queries[q].emplace();
        hint.clusters.assign(ids + begin, ids + end);
        if (total_mccc != nullptr && total_mccc[q] > 0 && budget_k != nullptr &&
            budget_k[q] > 0) {
            const int32_t min_k =
                minimal_k != nullptr && minimal_k[q] > 0 ? minimal_k[q] : 0;
            result->budgets[q] =
                ClusterQueryBudget{total_mccc[q], budget_k[q], min_k};
            [&]<typename H>(H& h) {
                if constexpr (requires {
                                  h.total_mccc;
                                  h.budget_k;
                                  h.minimal_k;
                              }) {
                    h.total_mccc = total_mccc[q];
                    h.budget_k = budget_k[q];
                    h.minimal_k = min_k;
                }
            }(hint);
        }
    }
    return result->Valid(rows, field, nq) ? result : nullptr;
} catch (...) {
    // Optional hints are copied on the cgo caller's thread, before async().
    return nullptr;
}

inline std::optional<int64_t>
TryParseClusterParamInt64(const nlohmann::json& value) noexcept {
    if (value.is_number_unsigned()) {
        const auto parsed = value.get<uint64_t>();
        if (parsed <=
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
            return static_cast<int64_t>(parsed);
        }
    } else if (value.is_number_integer()) {
        return value.get<int64_t>();
    } else if (value.is_string()) {
        const auto text = value.get<std::string>();
        int64_t parsed = 0;
        const auto [end, error] =
            std::from_chars(text.data(), text.data() + text.size(), parsed);
        if (!text.empty() && error == std::errc{} &&
            end == text.data() + text.size()) {
            return parsed;
        }
    }
    return std::nullopt;
}

// Clamps per-segment search scope to the minimal allowed floor when EVERY active
// query in `active_hints` is HINT_MODE_UNCONSTRAINED_FALLBACK (`!queries[q].has_value()`)
// carrying `budgets[q].minimal_k > 0` (group hit with 0 local centroid hits).
inline bool
ClampClusterMinimalScopeSearchParams(nlohmann::json& search_params,
                                     std::string_view index_type,
                                     int64_t topk,
                                     const ClusterSearchHints& active_hints) {
    const size_t nq = active_hints.queries.size();
    if (nq == 0 || active_hints.budgets.size() != nq || topk <= 0) {
        return false;
    }
    int64_t max_minimal_k = 0;
    for (size_t q = 0; q < nq; ++q) {
        if (active_hints.queries[q].has_value() ||
            active_hints.budgets[q].minimal_k <= 0) {
            return false;
        }
        max_minimal_k =
            std::max<int64_t>(max_minimal_k, active_hints.budgets[q].minimal_k);
    }
    if (max_minimal_k <= 0) {
        return false;
    }
    const int64_t min_floor = std::max<int64_t>(topk, max_minimal_k);
    if (!search_params.is_object()) {
        search_params = nlohmann::json::object();
    }
    if (index_type == knowhere::IndexEnum::INDEX_HNSW ||
        index_type == knowhere::IndexEnum::INDEX_HNSW_SQ ||
        index_type == knowhere::IndexEnum::INDEX_HNSW_PQ ||
        index_type == knowhere::IndexEnum::INDEX_HNSW_PRQ ||
        index_type == knowhere::IndexEnum::INDEX_HNSW_RABITQ) {
        int64_t orig_ef = std::max<int64_t>(topk, 16);
        if (search_params.contains("ef")) {
            if (const auto parsed =
                    TryParseClusterParamInt64(search_params.at("ef"))) {
                orig_ef = *parsed;
            }
        }
        search_params["ef"] =
            std::max<int64_t>(topk, std::min<int64_t>(orig_ef, min_floor));
        return true;
    }
    if (index_type == knowhere::IndexEnum::INDEX_DISKANN ||
        index_type == knowhere::IndexEnum::INDEX_AISAQ) {
        int64_t orig_sl = std::max<int64_t>(topk, 16);
        if (search_params.contains("search_list")) {
            if (const auto parsed = TryParseClusterParamInt64(
                    search_params.at("search_list"))) {
                orig_sl = *parsed;
            }
        } else if (search_params.contains("search_list_size")) {
            if (const auto parsed = TryParseClusterParamInt64(
                    search_params.at("search_list_size"))) {
                orig_sl = *parsed;
            }
        }
        const int64_t clamped_sl =
            std::max<int64_t>(topk, std::min<int64_t>(orig_sl, min_floor));
        search_params["search_list_size"] = clamped_sl;
        if (search_params.contains("search_list")) {
            search_params["search_list"] = clamped_sl;
        }
        return true;
    }
    if (index_type == knowhere::IndexEnum::INDEX_FAISS_IVFFLAT ||
        index_type == knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC ||
        index_type == knowhere::IndexEnum::INDEX_FAISS_IVFSQ8 ||
        index_type == knowhere::IndexEnum::INDEX_FAISS_IVFSQ_CC ||
        index_type == knowhere::IndexEnum::INDEX_FAISS_IVFPQ ||
        index_type == knowhere::IndexEnum::INDEX_FAISS_IVFRABITQ ||
        index_type == knowhere::IndexEnum::INDEX_FAISS_IVFRABITQ_FASTSCAN) {
        search_params["nprobe"] = 1;
        return true;
    }
    if (index_type == knowhere::IndexEnum::INDEX_FAISS_SCANN ||
        index_type == knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR) {
        search_params["nprobe"] = 1;
        if (search_params.contains("reorder_k")) {
            if (const auto parsed =
                    TryParseClusterParamInt64(search_params.at("reorder_k"))) {
                search_params["reorder_k"] = std::max<int64_t>(
                    topk, std::min<int64_t>(*parsed, min_floor));
            }
        }
        return true;
    }
    return false;
}
}  // namespace milvus
