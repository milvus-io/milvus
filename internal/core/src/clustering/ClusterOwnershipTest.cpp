// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <gtest/gtest.h>

#include <array>
#include <cstdlib>
#include <string>

#include "clustering/analyze_c.h"
#include "knowhere/operands.h"
#include "pb/clustering.pb.h"

#if defined(MILVUS_TEST_CLUSTER_BACKEND) && \
    !__has_include("knowhere/cluster/centroid_drift.h")
#error "MILVUS_TEST_CLUSTER_BACKEND requires knowhere/cluster/centroid_drift.h"
#endif

#ifndef MILVUS_TEST_CLUSTER_BACKEND_NAME
#define MILVUS_TEST_CLUSTER_BACKEND_NAME "UNREGISTERED_CLUSTER_BACKEND"
#endif

namespace milvus::clustering {
namespace {
template <typename T>
void
CheckOwnership(proto::schema::DataType type, const char* metric) {
    proto::clustering::ClusteringCentroidsStats stats;
    for (const auto& center : {std::array<T, 2>{T(1), T(0)},
                               std::array<T, 2>{T(0), T(1)},
                               std::array<T, 2>{T(0), T(0)}}) {
        auto key = stats.add_centroids();
        key->set_dim(2);
        if constexpr (std::is_same_v<T, float>) {
            key->mutable_float_vector()->mutable_data()->Add(center.begin(),
                                                             center.end());
        } else if constexpr (std::is_same_v<T, knowhere::fp16>) {
            key->set_float16_vector(center.data(), sizeof(center));
        } else {
            key->set_bfloat16_vector(center.data(), sizeof(center));
        }
    }
    auto bytes = stats.SerializeAsString();
    const auto* keys = reinterpret_cast<const uint8_t*>(bytes.data());
    // The backend stores unit or zero COSINE centers. Normalizing the short
    // first row changes its nearest center, while the last row is an exact tie.
    const std::array<T, 6> rows{T(0.125f), T(0), T(0), T(1), T(1), T(1)};
    const std::array<uint32_t, 3> owners{0, 0, 1};
    std::array<uint8_t, 3> hits{9, 9, 9};
    CClusterOwnership handle = nullptr;
    auto status = OpenClusterOwnership(
        &handle, keys, bytes.size(), type, metric, MILVUS_TEST_CLUSTER_BACKEND_NAME);
#if !defined(MILVUS_TEST_CLUSTER_BACKEND) || \
    !__has_include("knowhere/cluster/centroid_drift.h")
    EXPECT_EQ(status.error_code, 2003);
    EXPECT_EQ(handle, nullptr);
    if (status.error_code) {
        free(const_cast<char*>(status.error_msg));
    }
    return;
#endif
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    bytes.assign(bytes.size(), '\0');
    auto measure = [&](int64_t vectors_size) {
        return MeasureClusterOwnership(
            handle,
            reinterpret_cast<const uint8_t*>(rows.data()),
            vectors_size,
            owners.data(),
            owners.size(),
            hits.data());
    };
    status = measure(sizeof(rows));
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    const bool cosine = std::string(metric) == "COSINE";
    EXPECT_EQ(hits,
              (cosine ? std::array<uint8_t, 3>{1, 0, 1}
                      : std::array<uint8_t, 3>{0, 0, 1}));
    const std::array<uint32_t, 3> opposite{2, 1, 0};
    status =
        MeasureClusterOwnership(handle,
                                reinterpret_cast<const uint8_t*>(rows.data()),
                                sizeof(rows),
                                opposite.data(),
                                opposite.size(),
                                hits.data());
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    EXPECT_EQ(hits,
              (cosine ? std::array<uint8_t, 3>{0, 1, 1}
                      : std::array<uint8_t, 3>{1, 1, 1}));
    hits.fill(9);
    status = measure(sizeof(rows) - 1);
    ASSERT_NE(status.error_code, 0);
    free(const_cast<char*>(status.error_msg));
    EXPECT_EQ(hits, (std::array<uint8_t, 3>{9, 9, 9}));
    status = MeasureClusterOwnership(handle, nullptr, 0, nullptr, 0, nullptr);
    EXPECT_EQ(status.error_code, 0) << status.error_msg;
    EXPECT_EQ(DeleteClusterOwnership(handle).error_code, 0);
}
}  // namespace

TEST(ClusterAnalyzeTest, FrozenOwnershipUsesAllCentersAndCountsTies) {
    for (const char* metric : {"L2", "COSINE"}) {
        SCOPED_TRACE(metric);
        CheckOwnership<float>(proto::schema::FloatVector, metric);
        CheckOwnership<knowhere::fp16>(proto::schema::Float16Vector, metric);
        CheckOwnership<knowhere::bf16>(proto::schema::BFloat16Vector, metric);
    }
}
}  // namespace milvus::clustering
