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
#include "common/QueryResult.h"
#include "common/Utils.h"

namespace milvus::query {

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
        active_.reserve(nq);
        for (int64_t q = 0; q < nq; ++q) {
            const auto& hint = hints_->queries[q];
            if (!hint || !hint->clusters.empty()) {
                active_.push_back(q);
            }
        }
        if (AllActive() || active_.empty()) {
            return;
        }
        AssertInfo(query_bytes > 0 &&
                       active_.size() <=
                           std::numeric_limits<size_t>::max() / query_bytes,
                   "invalid compact query tensor shape");
        compact_.resize(active_.size() * query_bytes);
        auto compact_hints = std::make_shared<ClusterSearchHints>();
        compact_hints->expected_rows = hints_->expected_rows;
        compact_hints->field_id = hints_->field_id;
        compact_hints->queries.reserve(active_.size());
        const bool has_budgets =
            hints_->budgets.size() == static_cast<size_t>(nq);
        if (has_budgets) {
            compact_hints->budgets.reserve(active_.size());
        }
        for (size_t local = 0; local < active_.size(); ++local) {
            std::memcpy(compact_.data() + local * query_bytes,
                        static_cast<const char*>(vectors) +
                            active_[local] * query_bytes,
                        query_bytes);
            compact_hints->queries.push_back(hints_->queries[active_[local]]);
            if (has_budgets) {
                compact_hints->budgets.push_back(
                    hints_->budgets[active_[local]]);
            }
        }
        vectors_ = compact_.data();
        hints_ = std::move(compact_hints);
    }

    bool
    AllActive() const {
        return active_.size() == static_cast<size_t>(original_nq_);
    }

    int64_t
    NQ() const {
        return active_.size();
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
        AssertInfo(topk >= 0 && result.total_nq_ == NQ() &&
                       result.seg_offsets_.size() == NQ() * topk &&
                       result.distances_.size() == NQ() * topk &&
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
        for (size_t local = 0; local < active_.size(); ++local) {
            std::copy_n(result.seg_offsets_.begin() + local * topk,
                        topk,
                        offsets.begin() + active_[local] * topk);
            std::copy_n(result.distances_.begin() + local * topk,
                        topk,
                        distances.begin() + active_[local] * topk);
        }
        result.seg_offsets_ = std::move(offsets);
        result.distances_ = std::move(distances);
        result.total_nq_ = original_nq_;
    }

 private:
    const void* vectors_;
    int64_t original_nq_;
    ClusterSearchHintsPtr hints_;
    std::vector<int64_t> active_;
    aligned_vector<char> compact_;
};
}  // namespace milvus::query
