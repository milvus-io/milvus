// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Copyright (C) 2019-2026 Zilliz. All rights reserved.

#pragma once

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <type_traits>

#include "common/EasyAssert.h"
#include "common/Types.h"
#include "knowhere/dataset.h"
#include "knowhere/operands.h"
#include "pb/clustering.pb.h"

namespace milvus::clustering {

template <typename T>
inline proto::clustering::ClusteringCentroidsStats
EncodeCentroids(const T* data, int64_t count, int64_t dim) {
    proto::clustering::ClusteringCentroidsStats stats;
    for (int64_t i = 0; i < count; ++i) {
        auto* key = stats.add_centroids();
        key->set_dim(dim);
        const auto* src = data + i * dim;
        if constexpr (std::is_same_v<T, float>) {
            key->mutable_float_vector()->mutable_data()->Add(src, src + dim);
        } else if constexpr (std::is_same_v<T, knowhere::fp16>) {
            key->set_float16_vector(src, dim * sizeof(T));
        } else {
            static_assert(std::is_same_v<T, knowhere::bf16>);
            key->set_bfloat16_vector(src, dim * sizeof(T));
        }
    }
    return stats;
}

template <typename T>
inline knowhere::DataSetPtr
BuildTypedCentroidDataset(
    const proto::clustering::ClusteringCentroidsStats& stats) {
    if (stats.centroids_size() == 0) {
        ThrowInfo(DataFormatBroken, "empty clustering centroid file");
    }
    const auto dim = stats.centroids(0).dim();
    if (dim <= 0 ||
        static_cast<uint64_t>(dim) > std::numeric_limits<size_t>::max() /
                                         sizeof(T) / stats.centroids_size()) {
        ThrowInfo(DataFormatBroken, "invalid clustering centroid dimensions");
    }
    for (const auto& key : stats.centroids()) {
        bool valid = key.dim() == dim;
        if constexpr (std::is_same_v<T, float>) {
            valid = valid && key.has_float_vector() &&
                    key.float_vector().data_size() == dim;
        } else if constexpr (std::is_same_v<T, knowhere::fp16>) {
            valid = valid && key.has_float16_vector() &&
                    key.float16_vector().size() == dim * sizeof(T);
        } else {
            static_assert(std::is_same_v<T, knowhere::bf16>);
            valid = valid && key.has_bfloat16_vector() &&
                    key.bfloat16_vector().size() == dim * sizeof(T);
        }
        if (!valid) {
            ThrowInfo(DataFormatBroken, "centroid dtype or shape mismatch");
        }
    }
    auto vectors = std::make_unique<T[]>(stats.centroids_size() * dim);
    for (int i = 0; i < stats.centroids_size(); ++i) {
        auto* dst = vectors.get() + i * dim;
        const auto& key = stats.centroids(i);
        if constexpr (std::is_same_v<T, float>) {
            std::copy(key.float_vector().data().begin(),
                      key.float_vector().data().end(),
                      dst);
        } else if constexpr (std::is_same_v<T, knowhere::fp16>) {
            std::memcpy(dst, key.float16_vector().data(), dim * sizeof(T));
        } else {
            static_assert(std::is_same_v<T, knowhere::bf16>);
            std::memcpy(dst, key.bfloat16_vector().data(), dim * sizeof(T));
        }
        for (int64_t j = 0; j < dim; ++j) {
            if (!std::isfinite(static_cast<float>(dst[j]))) {
                ThrowInfo(DataFormatBroken, "nonfinite clustering centroid");
            }
        }
    }
    return knowhere::GenResultDataSet(
        stats.centroids_size(), dim, std::move(vectors));
}

}  // namespace milvus::clustering
