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

#include "clustering/analyze_c.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <vector>

#include "common/CGoCatch.h"
#include "common/EasyAssert.h"

#if __has_include("knowhere/cluster/centroid_drift.h")
#include "clustering/CentroidDataset.h"
#include "common/Utils.h"
#include "knowhere/cluster/cluster_factory.h"

namespace milvus::clustering {
namespace {

class Ownership {
 public:
    virtual ~Ownership() = default;

    virtual void
    Measure(const uint8_t* vectors,
            int64_t bytes,
            const uint32_t* owners,
            int64_t rows,
            uint8_t* hits) const = 0;
};

template <typename T>
class TypedOwnership final : public Ownership {
 public:
    TypedOwnership(const proto::clustering::ClusteringCentroidsStats& keys,
                   const char* metric,
                   const char* cluster_type) {
        if (!metric || !*metric) {
            ThrowInfo(DataFormatBroken, "empty ownership metric");
        }
        auto created =
            knowhere::ClusterFactory::Instance().Create<T>(cluster_type);
        if (!created.has_value()) {
            const auto code =
                created.error() == knowhere::Status::invalid_cluster_error
                    ? Unsupported
                    : KnowhereStatusToErrorCode(created.error());
            ThrowInfo(
                code, "cannot open ownership backend: {}", created.what());
        }
        node_ = std::move(created.value());
        auto data = BuildTypedCentroidDataset<T>(keys);
        const auto status = node_.SetCentroids(*data);
        if (status != knowhere::Status::success) {
            ThrowInfo(KnowhereStatusToErrorCode(status),
                      "cannot install ownership centroids");
        }
        spec_ = {static_cast<uint32_t>(data->GetRows()),
                 data->GetDim(),
                 knowhere::datatype_v<T>,
                 metric};
        // Optional operations can be absent on a registered legacy node.
        auto empty = knowhere::GenDataSet(0, spec_.dim, nullptr);
        const auto probe = node_.MeasureCentroidOwnership(*empty, {}, spec_);
        if (!probe.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(probe.error()),
                      "ownership unavailable: {}",
                      probe.what());
        }
    }

    void
    Measure(const uint8_t* vectors,
            int64_t bytes,
            const uint32_t* owners,
            int64_t rows,
            uint8_t* hits) const override {
        if (rows < 0 || bytes < 0 || (rows && (!vectors || !owners || !hits)) ||
            rows > std::numeric_limits<int64_t>::max() /
                       static_cast<int64_t>(sizeof(T)) / spec_.dim ||
            static_cast<uint64_t>(bytes) !=
                static_cast<uint64_t>(rows) * spec_.dim * sizeof(T)) {
            ThrowInfo(DataFormatBroken, "invalid ownership vector batch");
        }
        if (rows == 0) {
            return;
        }
        // The C caller supplies bytes with no alignment guarantee.
        std::vector<T> values(bytes / sizeof(T));
        std::memcpy(values.data(), vectors, bytes);
        std::vector<uint32_t> offsets(owners, owners + rows);
        auto data = knowhere::GenDataSet(rows, spec_.dim, values.data());
        auto result = node_.MeasureCentroidOwnership(*data, offsets, spec_);
        if (!result.has_value()) {
            // Rows and offsets are storage artifacts produced by the cluster,
            // so malformed inputs here indicate corrupt data on the worker.
            const auto code = result.error() == knowhere::Status::invalid_args
                                  ? DataFormatBroken
                                  : KnowhereStatusToErrorCode(result.error());
            ThrowInfo(code, "cannot measure ownership: {}", result.what());
        }
        const auto& values_out = result.value();
        if (values_out.size() != offsets.size() ||
            std::any_of(values_out.begin(), values_out.end(), [](uint8_t v) {
                return v > 1;
            })) {
            ThrowInfo(DataFormatBroken, "invalid ownership hits from engine");
        }
        std::copy(values_out.begin(), values_out.end(), hits);
    }

 private:
    knowhere::Cluster<knowhere::ClusterNode> node_;
    knowhere::CentroidDriftSpec spec_;
};

}  // namespace
}  // namespace milvus::clustering
#endif

CStatus
OpenClusterOwnership(CClusterOwnership* result,
                     const uint8_t* serialized_centroids,
                     int64_t centroids_size,
                     int32_t field_type,
                     const char* metric_type,
                     const char* cluster_type) {
    using namespace milvus;
    try {
        AssertInfo(result, "missing ownership result pointer");
        *result = nullptr;
#if __has_include("knowhere/cluster/centroid_drift.h")
        if (!serialized_centroids || centroids_size <= 0 ||
            centroids_size > INT32_MAX || !metric_type || !cluster_type) {
            ThrowInfo(DataFormatBroken, "invalid frozen ownership inputs");
        }
        proto::clustering::ClusteringCentroidsStats keys;
        if (!keys.ParseFromArray(serialized_centroids,
                                 static_cast<int>(centroids_size))) {
            ThrowInfo(DataFormatBroken, "invalid ownership centroid protobuf");
        }
        std::unique_ptr<clustering::Ownership> handle;
        switch (static_cast<DataType>(field_type)) {
            case DataType::VECTOR_FLOAT:
                handle = std::make_unique<clustering::TypedOwnership<float>>(
                    keys, metric_type, cluster_type);
                break;
            case DataType::VECTOR_FLOAT16:
                handle = std::make_unique<
                    clustering::TypedOwnership<knowhere::fp16>>(
                    keys, metric_type, cluster_type);
                break;
            case DataType::VECTOR_BFLOAT16:
                handle = std::make_unique<
                    clustering::TypedOwnership<knowhere::bf16>>(
                    keys, metric_type, cluster_type);
                break;
            default:
                ThrowInfo(Unsupported,
                          "unsupported ownership vector type {}",
                          field_type);
        }
        *result = handle.release();
        return CStatus{Success, ""};
#else
        return FailureCStatus(Unsupported,
                              "Knowhere centroid ownership is unavailable");
#endif
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
MeasureClusterOwnership(CClusterOwnership handle,
                        const uint8_t* vectors,
                        int64_t vectors_size,
                        const uint32_t* frozen_offsets,
                        int64_t rows,
                        uint8_t* hits) {
    using namespace milvus;
    try {
#if __has_include("knowhere/cluster/centroid_drift.h")
        AssertInfo(handle, "missing ownership handle");
        static_cast<const clustering::Ownership*>(handle)->Measure(
            vectors, vectors_size, frozen_offsets, rows, hits);
        return CStatus{Success, ""};
#else
        return FailureCStatus(Unsupported,
                              "Knowhere centroid ownership is unavailable");
#endif
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
DeleteClusterOwnership(CClusterOwnership handle) {
#if __has_include("knowhere/cluster/centroid_drift.h")
    delete static_cast<milvus::clustering::Ownership*>(handle);
#endif
    return CStatus{milvus::Success, ""};
}

const char*
TestClusterBackendName(void) {
#ifdef MILVUS_TEST_CLUSTER_BACKEND_NAME
    return MILVUS_TEST_CLUSTER_BACKEND_NAME;
#else
    return "";
#endif
}
