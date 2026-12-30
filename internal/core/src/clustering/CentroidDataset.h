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

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>

#include "common/EasyAssert.h"
#include "knowhere/dataset.h"
#include "knowhere/operands.h"

namespace milvus::clustering {

// Convert K x Dim contiguous FP32 centroid coordinates (from centroids.parquet / K-Means training)
// into an owned Knowhere DataSet typed as T (float, knowhere::fp16, or knowhere::bf16).
template <typename T>
inline knowhere::DataSetPtr
BuildTypedCentroidDatasetFromFP32(const float* centroids_fp32,
                                  int64_t count,
                                  int64_t dim) {
    if (!centroids_fp32 || count <= 0 || dim <= 0 ||
        static_cast<uint64_t>(count) >
            std::numeric_limits<size_t>::max() / sizeof(T) / dim) {
        ThrowInfo(DataFormatBroken, "invalid centroid tensor geometry");
    }
    const size_t total_elems =
        static_cast<size_t>(count) * static_cast<size_t>(dim);
    auto vectors = std::make_unique<T[]>(total_elems);
    for (size_t i = 0; i < total_elems; ++i) {
        const float v = centroids_fp32[i];
        if (!std::isfinite(v)) {
            ThrowInfo(DataFormatBroken, "nonfinite clustering centroid");
        }
        vectors[i] = static_cast<T>(v);
        if (!std::isfinite(static_cast<float>(vectors[i]))) {
            ThrowInfo(DataFormatBroken,
                      "clustering centroid overflows target precision");
        }
    }
    return knowhere::GenResultDataSet(count, dim, std::move(vectors));
}

}  // namespace milvus::clustering
