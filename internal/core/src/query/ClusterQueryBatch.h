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
#include <cstring>
#include <limits>
#include <string>
#include <vector>

#include "common/ClusterSearchHints.h"
#include "common/Consts.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "exec/operator/Utils.h"
#include "index/contracts/query/IVectorReader.h"

namespace milvus::query {

// Iterator v1/v2 and iterative filter execution stream unbounded candidates across
// batches, so per-query top-K cluster pruning cannot be applied.
inline bool
IsClusterUnsupportedIteratorSearch(const SearchInfo& search_info) {
    return search_info.iterative_filter_execution ||
           search_info.iterator_v2_info_.has_value() ||
           milvus::exec::UseVectorIterator(search_info);
}

// Range search (radius parameter) is not yet supported by cluster hint routing.
inline bool
IsClusterUnsupportedRangeSearch(const SearchInfo& search_info) {
    return search_info.search_params_.contains(knowhere::meta::RADIUS);
}

// Group-by search requires scanning beyond per-segment top-K raw vectors to fill K distinct groups.
inline bool
IsClusterUnsupportedGroupBySearch(const SearchInfo& search_info) {
    return search_info.has_group_by();
}

// Checks whether the query's vector type, metric, and search mode support cluster hints.
inline bool
IsSearchModeEligibleForClusterHints(const SearchInfo& search_info,
                                    DataType data_type) {
    if (!IsDenseFloatVectorDataType(data_type) ||
        search_info.metric_type_.empty()) {
        return false;
    }
    if (IsClusterUnsupportedGroupBySearch(search_info) ||
        IsClusterUnsupportedIteratorSearch(search_info) ||
        IsClusterUnsupportedRangeSearch(search_info)) {
        return false;
    }
    return true;
}

// Checks whether cluster search hints can be applied on a sealed raw column or pre-filter plan
// (requires single-vector queries, matching segment row count, and valid hint payload).
inline bool
CanApplyClusterHintsOnSealedColumn(const ClusterSearchHintsPtr& hints,
                                   const SearchInfo& search_info,
                                   DataType data_type,
                                   bool is_multi_vector_or_element_query,
                                   int64_t segment_rows,
                                   int64_t num_queries) {
    return hints != nullptr && !is_multi_vector_or_element_query &&
           IsSearchModeEligibleForClusterHints(search_info, data_type) &&
           segment_rows == hints->expected_rows &&
           hints->Valid(
               hints->expected_rows, search_info.field_id_.get(), num_queries);
}

// Checks whether cluster search hints can be applied on a sealed vector index reader.
inline bool
CanApplyClusterHintsOnSealedIndex(const ClusterSearchHintsPtr& hints,
                                  const SearchInfo& search_info,
                                  DataType data_type,
                                  const size_t* query_offsets,
                                  int64_t num_queries,
                                  const index::IVectorReader& reader) {
    return hints != nullptr && query_offsets == nullptr &&
           IsSearchModeEligibleForClusterHints(search_info, data_type) &&
           IsClusterSupportedKnowhereIndexType(reader.KnowhereIndexType()) &&
           reader.MatchesClusterExpectedRows(hints->expected_rows) &&
           hints->Valid(
               hints->expected_rows, search_info.field_id_.get(), num_queries);
}

// The original query domain never crosses the segment boundary in compacted
// form. Shared scalar/MVCC filtering precedes this local gather, and scatter
// precedes every consumer that indexes the original placeholder batch.
class ClusterQueryBatch {
 public:
    ClusterQueryBatch(const void* vectors,
                      int64_t nq,
                      size_t query_bytes,
                      ClusterSearchHintsPtr hints)
        : vectors_(vectors), original_nq_(nq), hints_(std::move(hints)) {
        const auto active_size = hints_->active_indices.size();
        if (AllActive() || active_size == 0) {
            return;
        }
        AssertInfo(
            query_bytes > 0 &&
                active_size <= std::numeric_limits<size_t>::max() / query_bytes,
            "invalid compact query tensor shape");
        compact_.resize(active_size * query_bytes);
        for (size_t local = 0; local < active_size; ++local) {
            std::memcpy(compact_.data() + local * query_bytes,
                        static_cast<const char*>(vectors) +
                            hints_->active_indices[local] * query_bytes,
                        query_bytes);
        }
        vectors_ = compact_.data();
    }

    bool
    AllActive() const {
        return hints_->active_indices.size() ==
               static_cast<size_t>(original_nq_);
    }

    int64_t
    NQ() const {
        return static_cast<int64_t>(hints_->active_indices.size());
    }

    const void*
    Vectors() const {
        return vectors_;
    }

    ClusterSearchHintsPtr
    Hints() const {
        return hints_;
    }

    void
    Scatter(SearchResult& result, const std::string& metric_type = "L2") const {
        if (AllActive()) {
            return;
        }
        const auto topk = result.unity_topK_;
        AssertInfo(
            topk >= 0 &&
                (topk == 0 ||
                 original_nq_ <= std::numeric_limits<int64_t>::max() / topk),
            "cluster search result shape overflow");
        AssertInfo(
            topk >= 0 && result.total_nq_ == NQ() &&
                result.seg_offsets_.size() ==
                    static_cast<size_t>(NQ() * topk) &&
                result.distances_.size() == static_cast<size_t>(NQ() * topk) &&
                !result.vector_iterators_.has_value(),
            "invalid compact cluster search result");
        // Fill pruned slots with INVALID_SEG_OFFSET (-1) and metric-aware worst sentinel distance
        // (+FLT_MAX for L2 before segment_c's -1 flip; -FLT_MAX for IP / COSINE).
        const float worst_dist =
            (!metric_type.empty() && PositivelyRelated(metric_type))
                ? -std::numeric_limits<float>::max()
                : std::numeric_limits<float>::max();
        std::vector<int64_t> offsets(original_nq_ * topk, INVALID_SEG_OFFSET);
        std::vector<float> distances(original_nq_ * topk, worst_dist);
        const auto& active = hints_->active_indices;
        for (size_t local = 0; local < active.size(); ++local) {
            std::copy_n(result.seg_offsets_.begin() + local * topk,
                        topk,
                        offsets.begin() + active[local] * topk);
            std::copy_n(result.distances_.begin() + local * topk,
                        topk,
                        distances.begin() + active[local] * topk);
        }
        result.seg_offsets_ = std::move(offsets);
        result.distances_ = std::move(distances);
        result.total_nq_ = original_nq_;
    }

 private:
    const void* vectors_;
    int64_t original_nq_;
    ClusterSearchHintsPtr hints_;
    aligned_vector<char> compact_;
};
}  // namespace milvus::query
