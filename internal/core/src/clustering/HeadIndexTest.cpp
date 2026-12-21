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
    auto* vec = snapshot.mutable_vector();
    vec->set_dim(2);
    vec->set_metric_type(metric);
    vec->set_head_index_version(ClusterHeadCurrentVersion());
    (*vec->mutable_head_index_params())["index_type"] = index_type;
    if (index_type == "IVF_FLAT") {
        (*vec->mutable_head_index_params())["nlist"] = "1";
        (*vec->mutable_head_index_params())["nprobe"] = "1";
    }
    vec->set_num_centroids(3);

    std::vector<float> fp32_centroids{1.0f, 0.0f, 0.0f, 1.0f, -1.0f, 0.0f};
    std::vector<T> queries{T(1), T(0), T(0), T(1), T(-1), T(0)};
    auto meta = snapshot.SerializeAsString();
    SCOPED_TRACE(snapshot.ShortDebugString());
    struct Collected {
        std::vector<std::string> names;
        std::vector<std::vector<uint8_t>> datas;
    } collected;
    ASSERT_TRUE(CheckStatus(BuildClusterHead(
        reinterpret_cast<const uint8_t*>(meta.data()),
        meta.size(),
        fp32_centroids.data(),
        static_cast<int64_t>(fp32_centroids.size()),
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
    std::unique_ptr<void, decltype(&DeleteClusterHead)> owned(
        head, DeleteClusterHead);

    int64_t labels[3];
    float distances[3];
    ASSERT_TRUE(CheckStatus(
        SearchClusterHead(head,
                          reinterpret_cast<const uint8_t*>(queries.data()),
                          queries.size() * sizeof(T),
                          3,
                          1,
                          nullptr,
                          0,
                          labels,
                          distances,
                          nullptr)));
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(labels[i], i);
        EXPECT_NEAR(distances[i], metric == "L2" ? 0 : 1, 1e-4);
    }

    // Mask slot 0 with disable_bitset (bit 0 = 1) -> query 0 must route to slot 1 instead of slot 0.
    const uint8_t mask = 0b001;
    ASSERT_TRUE(CheckStatus(
        SearchClusterHead(head,
                          reinterpret_cast<const uint8_t*>(queries.data()),
                          queries.size() * sizeof(T),
                          3,
                          1,
                          &mask,
                          3,
                          labels,
                          distances,
                          nullptr)));
    EXPECT_NE(labels[0], 0);
    EXPECT_EQ(labels[1], 1);
    EXPECT_EQ(labels[2], 2);

    folly::CancellationSource source;
    source.requestCancellation();
    auto canceled =
        SearchClusterHead(head,
                          reinterpret_cast<const uint8_t*>(queries.data()),
                          queries.size() * sizeof(T),
                          3,
                          1,
                          nullptr,
                          0,
                          labels,
                          distances,
                          &source);
    EXPECT_EQ(canceled.error_code, FollyCancel);
    EXPECT_FALSE(CheckStatus(canceled));
}
}  // namespace

TEST(ClusterHeadIndex, TypedBuildSerializeLoadAndBitsetMaskProbe) {
    for (const auto& metric : {"L2", "COSINE", "IP"}) {
        CheckHead<float>(proto::schema::FloatVector, metric);
        CheckHead<knowhere::fp16>(proto::schema::Float16Vector, metric);
        CheckHead<knowhere::bf16>(proto::schema::BFloat16Vector, metric);
    }
}

TEST(ClusterHeadIndex, OrdinaryKnowhereIndexTypeAndSingleCentroidFlatOverride) {
    CheckHead<float>(proto::schema::FloatVector, "L2", "IVF_FLAT");
    CheckHead<float>(proto::schema::FloatVector, "L2", "HNSW");

    // K == 1 configured with IVF_FLAT must auto-override to FLAT without parameter error.
    proto::clustering::ClusterStatsSnapshot snap1;
    snap1.set_data_type(proto::schema::FloatVector);
    auto* vec = snap1.mutable_vector();
    vec->set_dim(2);
    vec->set_metric_type("L2");
    vec->set_head_index_version(ClusterHeadCurrentVersion());
    (*vec->mutable_head_index_params())["index_type"] = "IVF_FLAT";
    (*vec->mutable_head_index_params())["nlist"] = "16";
    vec->set_num_centroids(1);
    auto meta = snap1.SerializeAsString();
    const float one_centroid[] = {0.5f, -0.5f};
    struct Collected {
        std::vector<std::string> names;
        std::vector<std::vector<uint8_t>> datas;
    } collected;
    ASSERT_TRUE(CheckStatus(BuildClusterHead(
        reinterpret_cast<const uint8_t*>(meta.data()),
        meta.size(),
        one_centroid,
        2,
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
}
}  // namespace milvus::clustering
