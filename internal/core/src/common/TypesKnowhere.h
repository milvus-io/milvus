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

#include "common/Types_fwd.h"
#include "knowhere/comp/index_param.h"

namespace milvus {

inline bool
IndexIsSparse(const IndexType& index_type) {
    return index_type == knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX ||
           index_type == knowhere::IndexEnum::INDEX_SPARSE_WAND;
}

inline bool
IsFloatVectorMetricType(const MetricType& metric_type) {
    return metric_type == knowhere::metric::L2 ||
           metric_type == knowhere::metric::IP ||
           metric_type == knowhere::metric::COSINE ||
           metric_type == knowhere::metric::BM25 ||
           metric_type == knowhere::metric::MAX_SIM ||
           metric_type == knowhere::metric::MAX_SIM_COSINE ||
           metric_type == knowhere::metric::MAX_SIM_IP ||
           metric_type == knowhere::metric::MAX_SIM_L2;
}

inline bool
IsBinaryVectorMetricType(const MetricType& metric_type) {
    return metric_type == knowhere::metric::HAMMING ||
           metric_type == knowhere::metric::JACCARD ||
           metric_type == knowhere::metric::SUPERSTRUCTURE ||
           metric_type == knowhere::metric::SUBSTRUCTURE ||
           metric_type == knowhere::metric::MHJACCARD ||
           metric_type == knowhere::metric::MAX_SIM_HAMMING ||
           metric_type == knowhere::metric::MAX_SIM_JACCARD;
}

inline bool
IsIntVectorMetricType(const MetricType& metric_type) {
    return metric_type == knowhere::metric::L2 ||
           metric_type == knowhere::metric::IP ||
           metric_type == knowhere::metric::COSINE ||
           metric_type == knowhere::metric::MAX_SIM ||
           metric_type == knowhere::metric::MAX_SIM_COSINE ||
           metric_type == knowhere::metric::MAX_SIM_IP ||
           metric_type == knowhere::metric::MAX_SIM_L2;
}

}  // namespace milvus
