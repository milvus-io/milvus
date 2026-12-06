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

#include "clustering/cluster_refresh_c.h"
#include <algorithm>
#include <vector>
#include "common/CGoCatch.h"
#include "common/Utils.h"
#include "clustering/CentroidDataset.h"
#include "knowhere/cluster/cluster_factory.h"

using namespace milvus;

namespace {
template <typename T>
void
BuildTypedGroups(const uint8_t* mccn_bytes,
                 size_t mccn_size,
                 const std::vector<uint64_t>& counts,
                 const char* type,
                 knowhere::Json params,
                 int64_t target,
                 int32_t* offsets) {
    auto keys = clustering::BuildTypedCentroidDatasetFromMCCN<T>(mccn_bytes, mccn_size);
    auto created = knowhere::ClusterFactory::Instance().Create<T>(type);
    if (!created.has_value()) {
        const auto code =
            created.error() == knowhere::Status::invalid_cluster_error
                ? Unsupported
                : KnowhereStatusToErrorCode(created.error());
        ThrowInfo(code, "cannot create cluster planner: {}", created.what());
    }
    auto node = std::move(created.value());
    auto status = node.SetCentroids(*keys);
    if (status != knowhere::Status::success) {
        ThrowInfo(KnowhereStatusToErrorCode(status),
                  "cannot initialize cluster planner");
    }
    params["dim"] = keys->GetDim();
    params["num_clusters"] = counts.size();
    params["compaction_max_rows"] = target;
    auto planned = node.BuildCompactionPlan(counts, params);
    if (!planned.has_value()) {
        ThrowInfo(KnowhereStatusToErrorCode(planned.error()),
                  "cluster grouping failed: {}",
                  planned.what());
    }
    const auto& result = planned.value();
    AssertInfo(result.centroid_count == counts.size() &&
                   result.centroid_counts == counts &&
                   result.centroid_groups.size() <= counts.size(),
               "cluster planner changed key counts");
    // Validate backend grouping contract: every populated cluster (counts[k] > 0) must map to
    // exactly one contiguous group 0..G-1; empty clusters remain -1 for Go to assign a fallback.
    std::vector<int32_t> groups(counts.size(), -1);
    uint64_t total = 0;
    for (size_t i = 0; i < result.centroid_groups.size(); ++i) {
        const auto& group = result.centroid_groups[i];
        AssertInfo(!group.centroids.empty() && group.centroid_group_id == i,
                   "empty or noncontiguous cluster planner group");
        uint64_t rows = 0;
        for (auto key : group.centroids) {
            AssertInfo(
                key < counts.size() && counts[key] > 0 && groups[key] == -1,
                "invalid or duplicate grouped key");
            groups[key] = i;
            rows += counts[key];
        }
        AssertInfo(rows == group.rows, "cluster group row count mismatch");
        total += rows;
    }
    for (size_t k = 0; k < counts.size(); ++k) {
        AssertInfo((groups[k] >= 0) == (counts[k] > 0),
                   "cluster planner omitted populated key");
    }
    AssertInfo(total == result.row_count,
               "cluster planner total row count mismatch");
    std::copy(groups.begin(), groups.end(), offsets);
}
}  // namespace

CStatus
BuildClusterGroups(const uint8_t* serialized,
                   int64_t size,
                   int32_t field_type,
                   const int64_t* input_counts,
                   int64_t count,
                   const char* type,
                   const char* params_json,
                   int64_t target,
                   int32_t* offsets) {
    try {
        AssertInfo(serialized && size > 0 &&
                       input_counts && count > 0 && count <= INT32_MAX &&
                       type && *type && offsets && target > 0 &&
                       target <= INT32_MAX,
                   "invalid cluster grouping arguments");
        const auto hdr = clustering::ParseCentroidsMCCN(serialized, static_cast<size_t>(size));
        AssertInfo(hdr.count == count,
                   "cluster counts and keys disagree");
        std::vector<uint64_t> counts(count);
        int64_t total = 0;
        for (int64_t i = 0; i < count; ++i) {
            AssertInfo(
                input_counts[i] >= 0 && input_counts[i] <= INT64_MAX - total,
                "invalid cluster row counts");
            counts[i] = input_counts[i];
            total += input_counts[i];
        }
        auto params = knowhere::Json::parse(params_json ? params_json : "{}");
        AssertInfo(params.is_object(), "cluster parameters must be an object");
        switch (static_cast<DataType>(field_type)) {
            case DataType::VECTOR_FLOAT:
                BuildTypedGroups<float>(
                    serialized, static_cast<size_t>(size), counts, type, params, target, offsets);
                break;
            case DataType::VECTOR_FLOAT16:
                BuildTypedGroups<knowhere::fp16>(
                    serialized, static_cast<size_t>(size), counts, type, params, target, offsets);
                break;
            case DataType::VECTOR_BFLOAT16:
                BuildTypedGroups<knowhere::bf16>(
                    serialized, static_cast<size_t>(size), counts, type, params, target, offsets);
                break;
            default:
                ThrowInfo(UnexpectedError,
                          "unsupported cluster grouping dtype");
        }
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}
