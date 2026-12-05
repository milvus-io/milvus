// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <cmath>
#include <memory>
#include <type_traits>

#include "common/EasyAssert.h"
#include "common/Types.h"
#include "knowhere/comp/cluster_data.h"
#include "knowhere/index/index_node.h"

namespace milvus::index {

inline bool
CanBuildClusterLayout(const knowhere::IndexNode* node, bool embedding_list) {
    return !embedding_list && node != nullptr && node->CanBuildClusterLayout();
}

template <typename T>
void
ValidateClusterData(const std::shared_ptr<const knowhere::ClusterData>& data,
                    int64_t rows,
                    bool nullable,
                    bool embedding_list) {
    if (!data) {
        return;
    }
    constexpr bool supported = std::is_same_v<T, float> ||
                               std::is_same_v<T, float16> ||
                               std::is_same_v<T, bfloat16>;
    if (!supported || nullable || embedding_list || rows < 0 ||
        data->cluster_ids.size() != rows ||
        data->cluster_distances.size() != rows) {
        ThrowInfo(DataFormatBroken, "cluster data does not match vector rows");
    }
    for (size_t i = 0; i < data->cluster_ids.size(); ++i) {
        if (data->cluster_ids[i] <= 0 ||
            !std::isfinite(data->cluster_distances[i]) ||
            data->cluster_distances[i] < 0) {
            ThrowInfo(DataFormatBroken, "invalid cluster data row {}", i);
        }
    }
}

}  // namespace milvus::index
