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

#include <gtest/gtest.h>
#include <folly/CancellationToken.h>
#include <memory>

#include "clustering/head_index_c.h"
#include "common/Types.h"
#include "knowhere/operands.h"
#include "pb/clustering.pb.h"

namespace milvus::clustering {
namespace {
::testing::AssertionResult
CheckStatus(CStatus status) {
    if (status.error_code == 0) {
        return ::testing::AssertionSuccess();
    }
    auto failure = ::testing::AssertionFailure()
                   << status.error_code << ": " << status.error_msg;
    free(const_cast<char*>(status.error_msg));
    return failure;
}
template <typename T>
void
CheckHead(proto::schema::DataType dtype,
          const std::string& metric,
          const std::string& index_type = "FLAT") {
    proto::clustering::ClusterStatsSnapshot snapshot;
    snapshot.set_data_type(dtype);
    snapshot.set_dim(2);
    snapshot.set_metric_type(metric);
    snapshot.set_head_index_version(ClusterHeadCurrentVersion());
    (*snapshot.mutable_head_index_params())["index_type"] = index_type;
    (*snapshot.mutable_head_index_params())["nlist"] = "1";
    (*snapshot.mutable_head_index_params())["nprobe"] = "1";
    for (auto id : {11, 1001, 777777}) {
        snapshot.add_cluster_ids(id);
        snapshot.add_cluster_group_ids(19);
    }
    proto::clustering::ClusteringCentroidsStats centroids;
    std::vector<T> tensor{T(1), T(0), T(0), T(1), T(-1), T(0)};
    for (int i = 0; i < 3; ++i) {
        auto* key = centroids.add_centroids();
        key->set_dim(2);
        if constexpr (std::is_same_v<T, float>) {
            for (int d = 0; d < 2; ++d) {
                key->mutable_float_vector()->add_data(tensor[2 * i + d]);
            }
        } else if constexpr (std::is_same_v<T, knowhere::fp16>) {
            key->set_float16_vector(tensor.data() + 2 * i, 2 * sizeof(T));
        } else {
            key->set_bfloat16_vector(tensor.data() + 2 * i, 2 * sizeof(T));
        }
    }
    auto meta = snapshot.SerializeAsString(),
         keys = centroids.SerializeAsString();
    SCOPED_TRACE(snapshot.ShortDebugString());
    struct Collected {
        std::vector<std::string> names;
        std::vector<std::vector<uint8_t>> datas;
    } collected;
    ASSERT_TRUE(CheckStatus(BuildClusterHead(
        reinterpret_cast<const uint8_t*>(meta.data()),
        meta.size(),
        reinterpret_cast<const uint8_t*>(keys.data()),
        keys.size(),
        nullptr,
        reinterpret_cast<uintptr_t>(&collected),
        +[](uintptr_t user,
            const char* name,
            const uint8_t* data,
            uint64_t size) -> int {
            auto* out = reinterpret_cast<Collected*>(user);
            out->names.emplace_back(name);
            out->datas.emplace_back(data, data + size);
            return 1;
        })));
    ASSERT_FALSE(collected.names.empty());
    std::vector<const char*> c_names;
    std::vector<const uint8_t*> c_datas;
    std::vector<uint64_t> c_sizes;
    for (size_t i = 0; i < collected.names.size(); ++i) {
        c_names.push_back(collected.names[i].c_str());
        c_datas.push_back(collected.datas[i].data());
        c_sizes.push_back(collected.datas[i].size());
    }
    CClusterHead head = nullptr;
    ASSERT_TRUE(CheckStatus(
        LoadClusterHead(&head,
                        reinterpret_cast<const uint8_t*>(meta.data()),
                        meta.size(),
                        c_names.data(),
                        c_datas.data(),
                        c_sizes.data(),
                        c_names.size())));
    collected = {};
    ASSERT_NE(head, nullptr);
    int64_t labels[3];
    float distances[3];
    std::unique_ptr<void, decltype(&DeleteClusterHead)> owned(
        head, DeleteClusterHead);
    ASSERT_TRUE(CheckStatus(
        SearchClusterHead(head,
                          reinterpret_cast<const uint8_t*>(tensor.data()),
                          tensor.size() * sizeof(T),
                          3,
                          1,
                          labels,
                          distances,
                          nullptr)));
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(labels[i], i);
        EXPECT_NEAR(distances[i], metric == "L2" ? 0 : 1, 1e-5);
    }
    auto bad =
        SearchClusterHead(head,
                          reinterpret_cast<const uint8_t*>(tensor.data()),
                          1,
                          3,
                          1,
                          labels,
                          distances,
                          nullptr);
    EXPECT_FALSE(CheckStatus(bad));
    folly::CancellationSource source;
    source.requestCancellation();
    auto canceled =
        SearchClusterHead(head,
                          reinterpret_cast<const uint8_t*>(tensor.data()),
                          tensor.size() * sizeof(T),
                          3,
                          1,
                          labels,
                          distances,
                          &source);
    EXPECT_EQ(canceled.error_code, FollyCancel);
    EXPECT_FALSE(CheckStatus(canceled));
}
}  // namespace
TEST(ClusterHeadIndex, TypedBuildSerializeLoadProbe) {
    for (const auto& metric : {"L2", "COSINE", "IP"}) {
        CheckHead<float>(proto::schema::FloatVector, metric);
        CheckHead<knowhere::fp16>(proto::schema::Float16Vector, metric);
        CheckHead<knowhere::bf16>(proto::schema::BFloat16Vector, metric);
    }
}
TEST(ClusterHeadIndex, OrdinaryKnowhereIndexType) {
    CheckHead<float>(proto::schema::FloatVector, "L2", "IVF_FLAT");
    CheckHead<float>(proto::schema::FloatVector, "L2", "HNSW");
}
TEST(ClusterHeadIndex, AllowsUnfilledNegativeOnePadding) {
    proto::clustering::ClusterStatsSnapshot snapshot;
    snapshot.set_data_type(proto::schema::FloatVector);
    snapshot.set_dim(2);
    snapshot.set_metric_type("L2");
    snapshot.set_head_index_version(ClusterHeadCurrentVersion());
    (*snapshot.mutable_head_index_params())["index_type"] = "IVF_FLAT";
    (*snapshot.mutable_head_index_params())["nlist"] = "2";
    (*snapshot.mutable_head_index_params())["nprobe"] = "1";
    proto::clustering::ClusteringCentroidsStats centroids;
    constexpr int kHalf = 40;
    for (int i = 0; i < 2 * kHalf; ++i) {
        snapshot.add_cluster_ids(1000 + i);
        snapshot.add_cluster_group_ids(19);
        auto* key = centroids.add_centroids();
        key->set_dim(2);
        const float x = i < kHalf ? (100.0f + 0.01f * static_cast<float>(i))
                                  : (-100.0f - 0.01f * static_cast<float>(i));
        key->mutable_float_vector()->add_data(x);
        key->mutable_float_vector()->add_data(0.0f);
    }
    auto meta = snapshot.SerializeAsString();
    auto keys = centroids.SerializeAsString();
    struct Collected {
        std::vector<std::string> names;
        std::vector<std::vector<uint8_t>> datas;
    } collected;
    ASSERT_TRUE(CheckStatus(BuildClusterHead(
        reinterpret_cast<const uint8_t*>(meta.data()),
        meta.size(),
        reinterpret_cast<const uint8_t*>(keys.data()),
        keys.size(),
        nullptr,
        reinterpret_cast<uintptr_t>(&collected),
        +[](uintptr_t user,
            const char* name,
            const uint8_t* data,
            uint64_t size) -> int {
            auto* out = reinterpret_cast<Collected*>(user);
            out->names.emplace_back(name);
            out->datas.emplace_back(data, data + size);
            return 1;
        })));
    std::vector<const char*> c_names;
    std::vector<const uint8_t*> c_datas;
    std::vector<uint64_t> c_sizes;
    for (size_t i = 0; i < collected.names.size(); ++i) {
        c_names.push_back(collected.names[i].c_str());
        c_datas.push_back(collected.datas[i].data());
        c_sizes.push_back(collected.datas[i].size());
    }
    CClusterHead head = nullptr;
    ASSERT_TRUE(CheckStatus(
        LoadClusterHead(&head,
                        reinterpret_cast<const uint8_t*>(meta.data()),
                        meta.size(),
                        c_names.data(),
                        c_datas.data(),
                        c_sizes.data(),
                        c_names.size())));
    std::unique_ptr<void, decltype(&DeleteClusterHead)> owned(
        head, DeleteClusterHead);
    constexpr int kTopK = 50;
    std::vector<int64_t> labels(kTopK, -9);
    std::vector<float> distances(kTopK, 0.0f);
    float query[2] = {100.0f, 0.0f};
    ASSERT_TRUE(
        CheckStatus(SearchClusterHead(head,
                                      reinterpret_cast<const uint8_t*>(query),
                                      sizeof(query),
                                      1,
                                      kTopK,
                                      labels.data(),
                                      distances.data(),
                                      nullptr)));
    EXPECT_GE(labels[0], 0);
    EXPECT_LT(labels[0], kHalf);
    EXPECT_EQ(labels[kTopK - 1], -1);
}
}  // namespace milvus::clustering
