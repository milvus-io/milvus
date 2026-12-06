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

#include "common/CGoCatch.h"

#if __has_include("knowhere/cluster/centroid_drift.h")
#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "clustering/CentroidDataset.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "folly/CancellationToken.h"
#include "knowhere/cluster/cluster_factory.h"
#include "knowhere/comp/index_param.h"

namespace milvus::clustering {
namespace {

bool
NormalizeInPlace(std::vector<double>& vec) {
    double scale = 0.0;
    for (double v : vec) {
        if (!std::isfinite(v)) {
            ThrowInfo(UnexpectedError, "nonfinite centroid vector component");
        }
        scale = std::max(scale, std::abs(v));
    }
    if (scale <= 1e-12) {
        return false;
    }
    double sq = 0.0;
    for (double& v : vec) {
        v /= scale;
        sq += v * v;
    }
    const double norm = std::sqrt(sq);
    if (!(norm > 0.0) || !std::isfinite(norm)) {
        return false;
    }
    for (double& v : vec) {
        v /= norm;
    }
    return true;
}

class ClusterRefresh {
 public:
    virtual ~ClusterRefresh() = default;
    virtual void
    Accumulate(const uint8_t* vectors,
               int64_t bytes,
               const uint32_t* offsets,
               int64_t rows,
               const folly::CancellationToken& token) = 0;
    virtual void
    Finalize(const uint8_t* changed_mask,
             const int64_t* base_counts,
             int64_t count,
             uint8_t** output_mccn,
             int64_t* output_size,
             int64_t* next_counts,
             uint8_t& changed) const = 0;
};

template <typename T>
class TypedClusterRefresh final : public ClusterRefresh {
 public:
    TypedClusterRefresh(const uint8_t* mccn_bytes,
                        size_t mccn_size,
                        const char* metric,
                        const char* type)
        : metric_(metric) {
        auto created = knowhere::ClusterFactory::Instance().Create<T>(type);
        if (!created.has_value()) {
            const auto code =
                created.error() == knowhere::Status::invalid_cluster_error
                    ? Unsupported
                    : KnowhereStatusToErrorCode(created.error());
            ThrowInfo(
                code, "cannot open cluster refresh backend: {}", created.what());
        }
        node_ = std::move(created.value());
        auto centers = BuildTypedCentroidDatasetFromMCCN<T>(mccn_bytes, mccn_size);
        auto status = node_.SetCentroids(*centers);
        if (status != knowhere::Status::success) {
            ThrowInfo(KnowhereStatusToErrorCode(status),
                      "cannot set frozen cluster centroids");
        }
        count_ = centers->GetRows();
        dim_ = centers->GetDim();
        const auto* old = static_cast<const T*>(centers->GetTensor());
        old_.assign(old, old + static_cast<size_t>(count_) * static_cast<size_t>(dim_));

        spec_ = {static_cast<uint32_t>(count_),
                 dim_,
                 knowhere::datatype_v<T>,
                 metric_};
        auto empty = knowhere::GenDataSet(0, dim_, nullptr);
        auto initial = node_.AccumulateCentroidRows(*empty, {}, spec_);
        if (!initial.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(initial.error()),
                      "cluster refresh unavailable: {}",
                      initial.what());
        }
        partial_ = std::move(initial.value());
    }

    void
    Accumulate(const uint8_t* vectors,
               int64_t bytes,
               const uint32_t* offsets,
               int64_t rows,
               const folly::CancellationToken& token) override {
        if (rows < 0 || bytes < 0 || (rows && (!vectors || !offsets)) ||
            rows > std::numeric_limits<int64_t>::max() /
                       static_cast<int64_t>(sizeof(T)) / dim_ ||
            bytes != rows * dim_ * static_cast<int64_t>(sizeof(T))) {
            ThrowInfo(DataFormatBroken, "invalid cluster refresh batch shape");
        }
        if (rows == 0) {
            return;
        }
        for (int64_t i = 0; i < rows; ++i) {
            if (offsets[i] >= static_cast<uint32_t>(count_)) {
                ThrowInfo(DataFormatBroken,
                          "cluster refresh offset {} out of range {}",
                          offsets[i],
                          count_);
            }
        }
        std::vector<T> values(static_cast<size_t>(bytes) / sizeof(T));
        std::memcpy(values.data(), vectors, static_cast<size_t>(bytes));
        auto data = knowhere::GenDataSet(rows, dim_, values.data());
        auto batch = node_.AccumulateCentroidRows(
            *data, std::vector<uint32_t>(offsets, offsets + rows), spec_);
        if (!batch.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(batch.error()),
                      "cannot accumulate cluster refresh rows: {}",
                      batch.what());
        }
        auto merged = knowhere::MergeCentroidPartials(
            partial_, batch.value(), static_cast<uint32_t>(count_));
        if (!merged.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(merged.error()),
                      "cannot merge cluster refresh batch: {}",
                      merged.what());
        }
        if (token.isCancellationRequested()) {
            ThrowInfo(FollyCancel, "cluster refresh canceled");
        }
        partial_ = std::move(merged.value());
    }

    void
    Finalize(const uint8_t* changed_mask,
             const int64_t* base_counts,
             int64_t count,
             uint8_t** output_mccn,
             int64_t* output_size,
             int64_t* next_counts,
             uint8_t& changed) const override {
        if (!changed_mask || !base_counts || !next_counts || count != count_) {
            ThrowInfo(DataFormatBroken, "invalid cluster refresh finalize args");
        }
        const size_t dim = static_cast<size_t>(dim_);
        const bool is_cosine = (metric_ == knowhere::metric::COSINE);

        // Pure positive-only finalize:
        //   - Cold clusters (changed_mask[i] == 0) retain old_ centroid and base_counts[i] with 0 I/O.
        //   - Changed clusters with n > 0 surviving rows recompute mean in float64 (re-normalized
        //     for COSINE) and cast back to T; changed clusters with n == 0 keep old_ to avoid
        //     publishing zero/NaN centroids while still updating next_counts[i] = 0.
        std::vector<T> result = old_;
        for (int64_t i = 0; i < count; ++i) {
            if (base_counts[i] < 0) {
                ThrowInfo(DataFormatBroken, "negative base cluster count");
            }
            next_counts[i] = changed_mask[i] ? 0 : base_counts[i];
        }

        std::vector<double> work(dim);
        for (size_t idx = 0; idx < partial_.offsets.size(); ++idx) {
            const uint32_t off = partial_.offsets[idx];
            if (off >= static_cast<uint32_t>(count) || !changed_mask[off]) {
                continue;
            }
            const uint64_t n = partial_.counts[idx];
            if (n == 0) {
                continue;
            }
            next_counts[off] = static_cast<int64_t>(n);
            const double* sum_ptr = partial_.sums.data() + idx * dim;
            const double inv_n = 1.0 / static_cast<double>(n);
            for (size_t d = 0; d < dim; ++d) {
                work[d] = sum_ptr[d] * inv_n;
                if (!std::isfinite(work[d])) {
                    ThrowInfo(UnexpectedError, "nonfinite refreshed centroid mean");
                }
            }
            if (is_cosine) {
                if (!NormalizeInPlace(work)) {
                    // Degenerate cancellation in cosine sum: retain old valid centroid.
                    continue;
                }
            }
            T* dst = result.data() + static_cast<size_t>(off) * dim;
            for (size_t d = 0; d < dim; ++d) {
                const T casted = static_cast<T>(work[d]);
                if (!std::isfinite(static_cast<float>(casted))) {
                    ThrowInfo(UnexpectedError, "refreshed centroid overflow");
                }
                dst[d] = casted;
            }
        }

        changed =
            (std::memcmp(result.data(),
                         old_.data(),
                         result.size() * sizeof(T)) != 0)
                ? 1
                : 0;

        auto encoded =
            EncodeCentroidsMCCN(result.data(), count_, dim_, metric_);
        auto* buf = static_cast<uint8_t*>(std::malloc(encoded.size()));
        AssertInfo(buf != nullptr, "failed to allocate MCCN output buffer");
        std::memcpy(buf, encoded.data(), encoded.size());
        *output_mccn = buf;
        *output_size = static_cast<int64_t>(encoded.size());
    }

 private:
    std::string metric_;
    knowhere::Cluster<knowhere::ClusterNode> node_;
    knowhere::CentroidDriftSpec spec_;
    knowhere::CentroidPartial partial_;
    int64_t count_ = 0;
    int64_t dim_ = 0;
    std::vector<T> old_;
};

class ClusterAssigner {
 public:
    virtual ~ClusterAssigner() = default;
    virtual void
    Assign(const uint8_t* vectors,
           int64_t bytes,
           int64_t rows,
           uint32_t* offsets_out,
           float* distances_out,
           const folly::CancellationToken& token) = 0;
};

template <typename T>
class TypedClusterAssigner final : public ClusterAssigner {
 public:
    TypedClusterAssigner(const uint8_t* mccn_bytes,
                         size_t mccn_size,
                         const char* metric,
                         const char* type,
                         const char* params_json) {
        auto created = knowhere::ClusterFactory::Instance().Create<T>(type);
        if (!created.has_value()) {
            const auto code =
                created.error() == knowhere::Status::invalid_cluster_error
                    ? Unsupported
                    : KnowhereStatusToErrorCode(created.error());
            ThrowInfo(
                code, "cannot open cluster assigner backend: {}", created.what());
        }
        node_ = std::move(created.value());
        auto centers = BuildTypedCentroidDatasetFromMCCN<T>(mccn_bytes, mccn_size);
        auto status = node_.SetCentroids(*centers);
        if (status != knowhere::Status::success) {
            ThrowInfo(KnowhereStatusToErrorCode(status),
                      "cannot set assigner centroids");
        }
        count_ = centers->GetRows();
        dim_ = centers->GetDim();
        params_ = knowhere::Json::parse(
            (params_json && *params_json) ? params_json : "{}");
        AssertInfo(params_.is_object(), "cluster assigner params must be object");
        params_["metric_type"] = metric;
        params_["dim"] = dim_;
        params_["num_clusters"] = count_;
    }

    void
    Assign(const uint8_t* vectors,
           int64_t bytes,
           int64_t rows,
           uint32_t* offsets_out,
           float* distances_out,
           const folly::CancellationToken& token) override {
        if (rows < 0 || bytes < 0 ||
            (rows && (!vectors || !offsets_out || !distances_out)) ||
            rows > std::numeric_limits<int64_t>::max() /
                       static_cast<int64_t>(sizeof(T)) / dim_ ||
            bytes != rows * dim_ * static_cast<int64_t>(sizeof(T))) {
            ThrowInfo(DataFormatBroken, "invalid cluster assigner batch shape");
        }
        if (rows == 0) {
            return;
        }
        if (token.isCancellationRequested()) {
            ThrowInfo(FollyCancel, "cluster assignment canceled");
        }
        std::vector<T> values(static_cast<size_t>(bytes) / sizeof(T));
        std::memcpy(values.data(), vectors, static_cast<size_t>(bytes));
        auto dataset = knowhere::GenDataSet(rows, dim_, values.data());
        auto assigned = node_.AssignWithDistance(*dataset, params_);
        if (!assigned.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(assigned.error()),
                      "cluster assignment failed: {}",
                      assigned.what());
        }
        if (token.isCancellationRequested()) {
            ThrowInfo(FollyCancel, "cluster assignment canceled");
        }
        const auto& result = assigned.value();
        if (!(result && result->GetRows() == rows && result->GetIds() &&
              result->GetDistance())) {
            ThrowInfo(DataFormatBroken, "invalid cluster assignment result");
        }
        const auto* ids = result->GetIds();
        const auto* dists = result->GetDistance();
        for (int64_t i = 0; i < rows; ++i) {
            if (ids[i] < 0 || ids[i] >= count_) {
                ThrowInfo(DataFormatBroken,
                          "cluster assignment offset {} out of range {}",
                          ids[i],
                          count_);
            }
            if (!std::isfinite(dists[i]) || dists[i] < 0.0f) {
                ThrowInfo(DataFormatBroken,
                          "invalid cluster assignment distance");
            }
            offsets_out[i] = static_cast<uint32_t>(ids[i]);
            distances_out[i] = dists[i];
        }
    }

 private:
    knowhere::Cluster<knowhere::ClusterNode> node_;
    knowhere::Json params_;
    int64_t count_ = 0;
    int64_t dim_ = 0;
};

}  // namespace
}  // namespace milvus::clustering
#endif

CStatus
OpenClusterRefresh(CClusterRefresh* result,
                   const uint8_t* centroids_mccn,
                   int64_t size,
                   int32_t field_type,
                   const char* metric,
                   const char* cluster_type) {
    using namespace milvus;
    try {
        AssertInfo(result, "missing cluster refresh output");
        *result = nullptr;
#if __has_include("knowhere/cluster/centroid_drift.h")
        if (!centroids_mccn || size <= 0 || !metric || !*metric ||
            !cluster_type || !*cluster_type) {
            ThrowInfo(DataFormatBroken, "invalid cluster refresh arguments");
        }
        std::unique_ptr<clustering::ClusterRefresh> refresh;
        switch (static_cast<DataType>(field_type)) {
            case DataType::VECTOR_FLOAT:
                refresh = std::make_unique<
                    clustering::TypedClusterRefresh<float>>(
                    centroids_mccn, static_cast<size_t>(size), metric, cluster_type);
                break;
            case DataType::VECTOR_FLOAT16:
                refresh = std::make_unique<
                    clustering::TypedClusterRefresh<knowhere::fp16>>(
                    centroids_mccn, static_cast<size_t>(size), metric, cluster_type);
                break;
            case DataType::VECTOR_BFLOAT16:
                refresh = std::make_unique<
                    clustering::TypedClusterRefresh<knowhere::bf16>>(
                    centroids_mccn, static_cast<size_t>(size), metric, cluster_type);
                break;
            default:
                ThrowInfo(Unsupported,
                          "unsupported cluster refresh vector type {}",
                          field_type);
        }
        *result = refresh.release();
        return SuccessCStatus();
#else
        return FailureCStatus(Unsupported,
                              "Knowhere centroid refresh is unavailable");
#endif
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
AccumulateClusterRefresh(CClusterRefresh handle,
                         const uint8_t* vectors,
                         int64_t bytes,
                         const uint32_t* offsets,
                         int64_t rows,
                         void* cancellation_source) {
    using namespace milvus;
    try {
#if __has_include("knowhere/cluster/centroid_drift.h")
        AssertInfo(handle, "missing cluster refresh handle");
        folly::CancellationToken token;
        if (cancellation_source != nullptr) {
            token = static_cast<folly::CancellationSource*>(cancellation_source)
                        ->getToken();
            if (token.isCancellationRequested()) {
                ThrowInfo(FollyCancel, "cluster refresh canceled");
            }
        }
        static_cast<clustering::ClusterRefresh*>(handle)->Accumulate(
            vectors, bytes, offsets, rows, token);
        return SuccessCStatus();
#else
        return FailureCStatus(Unsupported,
                              "Knowhere centroid refresh is unavailable");
#endif
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
FinalizeClusterRefresh(CClusterRefresh handle,
                       const uint8_t* changed_mask,
                       const int64_t* base_counts,
                       int64_t count,
                       uint8_t** output_mccn,
                       int64_t* output_size,
                       int64_t* next_counts,
                       uint8_t* changed) {
    using namespace milvus;
    try {
#if __has_include("knowhere/cluster/centroid_drift.h")
        AssertInfo(handle && output_mccn && output_size && changed,
                   "missing cluster refresh finalizer outputs");
        *output_mccn = nullptr;
        *output_size = 0;
        static_cast<const clustering::ClusterRefresh*>(handle)->Finalize(
            changed_mask,
            base_counts,
            count,
            output_mccn,
            output_size,
            next_counts,
            *changed);
        return SuccessCStatus();
#else
        return FailureCStatus(Unsupported,
                              "Knowhere centroid refresh is unavailable");
#endif
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

void
DeleteClusterRefresh(CClusterRefresh handle) {
#if __has_include("knowhere/cluster/centroid_drift.h")
    delete static_cast<milvus::clustering::ClusterRefresh*>(handle);
#endif
}

CStatus
OpenClusterAssigner(CClusterAssigner* result,
                    const uint8_t* centroids_mccn,
                    int64_t size,
                    int32_t field_type,
                    const char* metric,
                    const char* cluster_type,
                    const char* params_json) {
    using namespace milvus;
    try {
        AssertInfo(result, "missing cluster assigner output");
        *result = nullptr;
#if __has_include("knowhere/cluster/centroid_drift.h")
        if (!centroids_mccn || size <= 0 || !metric || !*metric ||
            !cluster_type || !*cluster_type) {
            ThrowInfo(DataFormatBroken, "invalid cluster assigner arguments");
        }
        std::unique_ptr<clustering::ClusterAssigner> assigner;
        switch (static_cast<DataType>(field_type)) {
            case DataType::VECTOR_FLOAT:
                assigner = std::make_unique<
                    clustering::TypedClusterAssigner<float>>(
                    centroids_mccn,
                    static_cast<size_t>(size),
                    metric,
                    cluster_type,
                    params_json);
                break;
            case DataType::VECTOR_FLOAT16:
                assigner = std::make_unique<
                    clustering::TypedClusterAssigner<knowhere::fp16>>(
                    centroids_mccn,
                    static_cast<size_t>(size),
                    metric,
                    cluster_type,
                    params_json);
                break;
            case DataType::VECTOR_BFLOAT16:
                assigner = std::make_unique<
                    clustering::TypedClusterAssigner<knowhere::bf16>>(
                    centroids_mccn,
                    static_cast<size_t>(size),
                    metric,
                    cluster_type,
                    params_json);
                break;
            default:
                ThrowInfo(Unsupported,
                          "unsupported cluster assigner vector type {}",
                          field_type);
        }
        *result = assigner.release();
        return SuccessCStatus();
#else
        return FailureCStatus(Unsupported,
                              "Knowhere cluster assigner is unavailable");
#endif
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
AssignClusterVectors(CClusterAssigner handle,
                     const uint8_t* vectors,
                     int64_t bytes,
                     int64_t rows,
                     uint32_t* offsets_out,
                     float* distances_out,
                     void* cancellation_source) {
    using namespace milvus;
    try {
#if __has_include("knowhere/cluster/centroid_drift.h")
        AssertInfo(handle, "missing cluster assigner handle");
        folly::CancellationToken token;
        if (cancellation_source != nullptr) {
            token = static_cast<folly::CancellationSource*>(cancellation_source)
                        ->getToken();
            if (token.isCancellationRequested()) {
                ThrowInfo(FollyCancel, "cluster assignment canceled");
            }
        }
        static_cast<clustering::ClusterAssigner*>(handle)->Assign(
            vectors, bytes, rows, offsets_out, distances_out, token);
        return SuccessCStatus();
#else
        return FailureCStatus(Unsupported,
                              "Knowhere cluster assigner is unavailable");
#endif
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

void
DeleteClusterAssigner(CClusterAssigner handle) {
#if __has_include("knowhere/cluster/centroid_drift.h")
    delete static_cast<milvus::clustering::ClusterAssigner*>(handle);
#endif
}
