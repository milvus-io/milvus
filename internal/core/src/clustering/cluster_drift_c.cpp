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

#include "clustering/cluster_drift_c.h"

#include "common/CGoCatch.h"

#if __has_include("knowhere/cluster/centroid_drift.h")
#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <vector>

#include "clustering/CentroidDataset.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "folly/CancellationToken.h"
#include "knowhere/cluster/cluster_factory.h"

namespace milvus::clustering {
namespace {
class Drift {
 public:
    virtual ~Drift() = default;
    virtual void
    Accumulate(const uint8_t* vectors,
               int64_t bytes,
               const uint32_t* offsets,
               int64_t rows,
               const folly::CancellationToken& token) = 0;
    virtual const knowhere::CentroidPartial&
    Partial() const = 0;
    virtual void
    MergePartial(const uint32_t* offsets,
                 const uint64_t* counts,
                 const double* sums,
                 uint32_t buckets,
                 int64_t dim) = 0;
    virtual void
    Finalize(const int64_t* historical,
             int64_t count,
             milvus::ProtoLayout& output,
             uint8_t& changed) const = 0;
};

template <typename T>
class TypedDrift final : public Drift {
 public:
    TypedDrift(const proto::clustering::ClusteringCentroidsStats& keys,
               const char* metric,
               const char* type,
               uint32_t first,
               uint32_t buckets)
        : first_(first), buckets_(buckets) {
        auto created = knowhere::ClusterFactory::Instance().Create<T>(type);
        if (!created.has_value()) {
            const auto code =
                created.error() == knowhere::Status::invalid_cluster_error
                    ? Unsupported
                    : KnowhereStatusToErrorCode(created.error());
            ThrowInfo(
                code, "cannot open cluster drift backend: {}", created.what());
        }
        node_ = std::move(created.value());
        auto centers = BuildTypedCentroidDataset<T>(keys);
        auto status = node_.SetCentroids(*centers);
        if (status != knowhere::Status::success) {
            ThrowInfo(KnowhereStatusToErrorCode(status),
                      "cannot set frozen cluster drift centroids");
        }
        auto old = static_cast<const T*>(centers->GetTensor()) +
                   first_ * centers->GetDim();
        old_.assign(old, old + buckets_ * centers->GetDim());
        knowhere::CentroidDriftSpec spec{
            static_cast<uint32_t>(keys.centroids_size()),
            centers->GetDim(),
            knowhere::datatype_v<T>,
            metric};
        auto empty = knowhere::GenDataSet(0, spec.dim, nullptr);
        auto initial = node_.AccumulateCentroidRows(*empty, {}, spec);
        if (!initial.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(initial.error()),
                      "cluster drift unavailable: {}",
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
        const auto dim = partial_.spec.dim;
        if (rows < 0 || bytes < 0 || (rows && (!vectors || !offsets)) ||
            rows > std::numeric_limits<int64_t>::max() /
                       static_cast<int64_t>(sizeof(T)) / dim ||
            bytes != rows * dim * static_cast<int64_t>(sizeof(T))) {
            ThrowInfo(DataFormatBroken, "invalid cluster drift batch shape");
        }
        if (rows == 0) {
            return;
        }
        for (int64_t i = 0; i < rows; ++i) {
            if (offsets[i] < first_ || offsets[i] - first_ >= buckets_) {
                ThrowInfo(DataFormatBroken,
                          "cluster drift offset outside its shard");
            }
        }
        // The C byte slice may begin at an unaligned address.
        std::vector<T> values(bytes / sizeof(T));
        std::memcpy(values.data(), vectors, bytes);
        auto data = knowhere::GenDataSet(rows, dim, values.data());
        auto batch = node_.AccumulateCentroidRows(
            *data,
            std::vector<uint32_t>(offsets, offsets + rows),
            partial_.spec);
        if (!batch.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(batch.error()),
                      "cannot accumulate surviving L1 rows: {}",
                      batch.what());
        }
        auto merged =
            knowhere::MergeCentroidPartials(partial_, batch.value(), buckets_);
        if (!merged.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(merged.error()),
                      "cannot merge L1 batches: {}",
                      merged.what());
        }
        if (token.isCancellationRequested()) {
            ThrowInfo(FollyCancel, "cluster drift batch canceled");
        }
        partial_ = std::move(merged.value());
    }

    const knowhere::CentroidPartial&
    Partial() const override {
        return partial_;
    }

    void
    MergePartial(const uint32_t* offsets,
                 const uint64_t* counts,
                 const double* sums,
                 uint32_t buckets,
                 int64_t dim) override {
        if (dim != partial_.spec.dim || buckets > buckets_ ||
            (buckets > 0 && (!offsets || !counts || !sums))) {
            ThrowInfo(DataFormatBroken, "invalid cluster drift partial shape");
        }
        if (buckets == 0) {
            return;
        }
        knowhere::CentroidPartial incoming;
        incoming.spec = partial_.spec;
        incoming.offsets.assign(offsets, offsets + buckets);
        incoming.counts.assign(counts, counts + buckets);
        incoming.sums.assign(
            sums, sums + static_cast<size_t>(buckets) * static_cast<size_t>(dim));
        for (uint32_t off : incoming.offsets) {
            if (off < first_ || off - first_ >= buckets_) {
                ThrowInfo(DataFormatBroken,
                          "cluster drift partial offset outside its shard");
            }
        }
        auto merged =
            knowhere::MergeCentroidPartials(partial_, incoming, buckets_);
        if (!merged.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(merged.error()),
                      "cannot merge cluster drift partial: {}",
                      merged.what());
        }
        partial_ = std::move(merged.value());
    }

    void
    Finalize(const int64_t* historical,
             int64_t count,
             milvus::ProtoLayout& output,
             uint8_t& changed) const override {
        if (!historical || count != buckets_) {
            ThrowInfo(DataFormatBroken,
                      "invalid historical cluster shard count");
        }
        std::vector<uint64_t> n(count);
        for (int64_t i = 0; i < count; ++i) {
            if (historical[i] < 0) {
                ThrowInfo(DataFormatBroken, "negative historical L2 row count");
            }
            n[i] = static_cast<uint64_t>(historical[i]);
        }
        auto candidate = node_.FinalizeCentroidCandidate(first_, n, partial_);
        if (!candidate.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(candidate.error()),
                      "cannot finalize centroid shard: {}",
                      candidate.what());
        }
        const auto& data = candidate.value();
        AssertInfo(data && data->GetRows() == count &&
                       data->GetDim() == partial_.spec.dim && data->GetTensor(),
                   "invalid centroid candidate shape");
        const T* values = static_cast<const T*>(data->GetTensor());
        auto encoded = EncodeCentroids(values, count, partial_.spec.dim);
        AssertInfo(encoded.ByteSizeLong() <= INT32_MAX &&
                       output.SerializeAndHoldProto(encoded),
                   "cannot encode cluster drift candidate");
        changed =
            std::memcmp(values, old_.data(), old_.size() * sizeof(T)) != 0;
    }

 private:
    uint32_t first_, buckets_;
    knowhere::Cluster<knowhere::ClusterNode> node_;
    std::vector<T> old_;
    knowhere::CentroidPartial partial_;
};
}  // namespace
}  // namespace milvus::clustering
#endif

CStatus
OpenClusterDrift(CClusterDrift* result,
                 const uint8_t* centroids,
                 int64_t size,
                 int32_t field_type,
                 const char* metric,
                 const char* type,
                 uint32_t first,
                 uint32_t buckets) {
    using namespace milvus;
    try {
        AssertInfo(result, "missing cluster drift result pointer");
        *result = nullptr;
#if __has_include("knowhere/cluster/centroid_drift.h")
        proto::clustering::ClusteringCentroidsStats keys;
        if (!centroids || size <= 0 || size > INT32_MAX ||
            !keys.ParseFromArray(centroids, size) || !metric || !type ||
            buckets == 0 ||
            first >= static_cast<uint32_t>(keys.centroids_size()) ||
            buckets > static_cast<uint32_t>(keys.centroids_size()) - first) {
            ThrowInfo(DataFormatBroken, "invalid frozen cluster drift shard");
        }
        std::unique_ptr<clustering::Drift> handle;
        switch (static_cast<DataType>(field_type)) {
            case DataType::VECTOR_FLOAT:
                handle = std::make_unique<clustering::TypedDrift<float>>(
                    keys, metric, type, first, buckets);
                break;
            case DataType::VECTOR_FLOAT16:
                handle =
                    std::make_unique<clustering::TypedDrift<knowhere::fp16>>(
                        keys, metric, type, first, buckets);
                break;
            case DataType::VECTOR_BFLOAT16:
                handle =
                    std::make_unique<clustering::TypedDrift<knowhere::bf16>>(
                        keys, metric, type, first, buckets);
                break;
            default:
                ThrowInfo(Unsupported,
                          "unsupported cluster drift dtype {}",
                          field_type);
        }
        *result = handle.release();
        return SuccessCStatus();
#else
        return FailureCStatus(Unsupported,
                              "Knowhere centroid drift is unavailable");
#endif
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
AccumulateClusterDrift(CClusterDrift handle,
                       const uint8_t* vectors,
                       int64_t bytes,
                       const uint32_t* offsets,
                       int64_t rows,
                       void* cancellation_source) {
    using namespace milvus;
    try {
#if __has_include("knowhere/cluster/centroid_drift.h")
        AssertInfo(handle, "missing cluster drift handle");
        auto token =
            cancellation_source
                ? static_cast<folly::CancellationSource*>(cancellation_source)
                      ->getToken()
                : folly::CancellationToken{};
        if (token.isCancellationRequested()) {
            ThrowInfo(FollyCancel, "cluster drift batch canceled");
        }
        static_cast<clustering::Drift*>(handle)->Accumulate(
            vectors, bytes, offsets, rows, token);
        return SuccessCStatus();
#else
        return FailureCStatus(Unsupported,
                              "Knowhere centroid drift is unavailable");
#endif
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
GetClusterDriftPartialSize(CClusterDrift handle,
                           uint32_t* buckets,
                           int64_t* dim) {
    using namespace milvus;
    try {
#if __has_include("knowhere/cluster/centroid_drift.h")
        AssertInfo(handle && buckets && dim,
                   "missing cluster drift partial size arguments");
        const auto& partial =
            static_cast<const clustering::Drift*>(handle)->Partial();
        *buckets = static_cast<uint32_t>(partial.offsets.size());
        *dim = partial.spec.dim;
        return SuccessCStatus();
#else
        return FailureCStatus(Unsupported,
                              "Knowhere centroid drift is unavailable");
#endif
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
ReadClusterDriftPartial(CClusterDrift handle,
                        uint32_t* offsets,
                        uint64_t* counts,
                        double* sums,
                        uint32_t buckets,
                        int64_t dim) {
    using namespace milvus;
    try {
#if __has_include("knowhere/cluster/centroid_drift.h")
        AssertInfo(handle, "missing cluster drift handle");
        const auto& partial =
            static_cast<const clustering::Drift*>(handle)->Partial();
        AssertInfo(buckets == partial.offsets.size() &&
                       dim == partial.spec.dim &&
                       (buckets == 0 || (offsets && counts && sums)),
                   "mismatched cluster drift partial buffer");
        if (buckets > 0) {
            std::copy_n(partial.offsets.data(), buckets, offsets);
            std::copy_n(partial.counts.data(), buckets, counts);
            std::copy_n(partial.sums.data(),
                        static_cast<size_t>(buckets) * static_cast<size_t>(dim),
                        sums);
        }
        return SuccessCStatus();
#else
        return FailureCStatus(Unsupported,
                              "Knowhere centroid drift is unavailable");
#endif
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
MergeClusterDriftPartial(CClusterDrift handle,
                         const uint32_t* offsets,
                         const uint64_t* counts,
                         const double* sums,
                         uint32_t buckets,
                         int64_t dim) {
    using namespace milvus;
    try {
#if __has_include("knowhere/cluster/centroid_drift.h")
        AssertInfo(handle, "missing cluster drift handle");
        static_cast<clustering::Drift*>(handle)->MergePartial(
            offsets, counts, sums, buckets, dim);
        return SuccessCStatus();
#else
        return FailureCStatus(Unsupported,
                              "Knowhere centroid drift is unavailable");
#endif
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
FinalizeClusterDrift(CClusterDrift handle,
                     const int64_t* historical,
                     int64_t count,
                     ProtoLayoutInterface candidate,
                     uint8_t* changed) {
    using namespace milvus;
    try {
#if __has_include("knowhere/cluster/centroid_drift.h")
        AssertInfo(handle && candidate && changed,
                   "missing cluster drift output");
        static_cast<clustering::Drift*>(handle)->Finalize(
            historical,
            count,
            *reinterpret_cast<milvus::ProtoLayout*>(candidate),
            *changed);
        return SuccessCStatus();
#else
        return FailureCStatus(Unsupported,
                              "Knowhere centroid drift is unavailable");
#endif
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

void
DeleteClusterDrift(CClusterDrift handle) {
#if __has_include("knowhere/cluster/centroid_drift.h")
    delete static_cast<milvus::clustering::Drift*>(handle);
#endif
}
