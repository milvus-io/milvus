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
#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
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

class Drift {
 public:
    virtual ~Drift() = default;
    virtual void
    Accumulate(const uint8_t* vectors,
               int64_t bytes,
               const uint32_t* offsets,
               int64_t rows,
               bool is_negative,
               const folly::CancellationToken& token) = 0;
    virtual const knowhere::CentroidPartial&
    PosPartial() const = 0;
    virtual const knowhere::CentroidPartial&
    NegPartial() const = 0;
    virtual void
    MergePartial(const uint32_t* pos_offsets,
                 const uint64_t* pos_counts,
                 const double* pos_sums,
                 uint32_t pos_buckets,
                 const uint32_t* neg_offsets,
                 const uint64_t* neg_counts,
                 const double* neg_sums,
                 uint32_t neg_buckets,
                 int64_t dim) = 0;
    virtual void
    Finalize(const int64_t* historical,
             int64_t count,
             double min_survive_ratio,
             milvus::ProtoLayout& output,
             int64_t* next_counts,
             uint8_t* degraded_flags,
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
                   static_cast<size_t>(first_) * centers->GetDim();
        old_.assign(old, old + static_cast<size_t>(buckets_) * centers->GetDim());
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
        pos_partial_ = initial.value();
        neg_partial_ = std::move(initial.value());
    }

    void
    Accumulate(const uint8_t* vectors,
               int64_t bytes,
               const uint32_t* offsets,
               int64_t rows,
               bool is_negative,
               const folly::CancellationToken& token) override {
        const auto dim = pos_partial_.spec.dim;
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
        auto& target = is_negative ? neg_partial_ : pos_partial_;
        auto batch = node_.AccumulateCentroidRows(
            *data,
            std::vector<uint32_t>(offsets, offsets + rows),
            target.spec);
        if (!batch.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(batch.error()),
                      "cannot accumulate cluster drift rows: {}",
                      batch.what());
        }
        auto merged =
            knowhere::MergeCentroidPartials(target, batch.value(), buckets_);
        if (!merged.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(merged.error()),
                      "cannot merge cluster drift batch: {}",
                      merged.what());
        }
        if (token.isCancellationRequested()) {
            ThrowInfo(FollyCancel, "cluster drift batch canceled");
        }
        target = std::move(merged.value());
    }

    const knowhere::CentroidPartial&
    PosPartial() const override {
        return pos_partial_;
    }

    const knowhere::CentroidPartial&
    NegPartial() const override {
        return neg_partial_;
    }

    void
    MergePartial(const uint32_t* pos_offsets,
                 const uint64_t* pos_counts,
                 const double* pos_sums,
                 uint32_t pos_buckets,
                 const uint32_t* neg_offsets,
                 const uint64_t* neg_counts,
                 const double* neg_sums,
                 uint32_t neg_buckets,
                 int64_t dim) override {
        mergeOne(pos_partial_, pos_offsets, pos_counts, pos_sums, pos_buckets, dim);
        mergeOne(neg_partial_, neg_offsets, neg_counts, neg_sums, neg_buckets, dim);
    }

    void
    Finalize(const int64_t* historical,
             int64_t count,
             double min_survive_ratio,
             milvus::ProtoLayout& output,
             int64_t* next_counts,
             uint8_t* degraded_flags,
             uint8_t& changed) const override {
        if (!historical || !next_counts || !degraded_flags || count != buckets_) {
            ThrowInfo(DataFormatBroken,
                      "invalid historical cluster shard count");
        }
        if (!std::isfinite(min_survive_ratio) || min_survive_ratio < 0.0 ||
            min_survive_ratio > 1.0) {
            ThrowInfo(DataFormatBroken, "invalid min_survive_ratio");
        }
        const double alpha = (min_survive_ratio == 0.0) ? 0.5 : min_survive_ratio;
        const size_t dim = static_cast<size_t>(pos_partial_.spec.dim);
        const bool is_cosine = (pos_partial_.spec.metric == knowhere::metric::COSINE);

        for (int64_t i = 0; i < count; ++i) {
            if (historical[i] < 0) {
                ThrowInfo(DataFormatBroken, "negative historical L2 row count");
            }
            next_counts[i] = historical[i];
            degraded_flags[i] = 0;
        }

        std::vector<T> result = old_;
        std::vector<double> work(dim);

        size_t pi = 0;
        size_t ni = 0;
        const size_t p_len = pos_partial_.offsets.size();
        const size_t n_len = neg_partial_.offsets.size();

        while (pi < p_len || ni < n_len) {
            uint32_t offset = 0;
            bool has_pos = false;
            bool has_neg = false;
            if (pi < p_len && ni < n_len) {
                if (pos_partial_.offsets[pi] < neg_partial_.offsets[ni]) {
                    offset = pos_partial_.offsets[pi];
                    has_pos = true;
                } else if (neg_partial_.offsets[ni] < pos_partial_.offsets[pi]) {
                    offset = neg_partial_.offsets[ni];
                    has_neg = true;
                } else {
                    offset = pos_partial_.offsets[pi];
                    has_pos = true;
                    has_neg = true;
                }
            } else if (pi < p_len) {
                offset = pos_partial_.offsets[pi];
                has_pos = true;
            } else {
                offset = neg_partial_.offsets[ni];
                has_neg = true;
            }

            if (offset < first_ || offset - first_ >= buckets_) {
                ThrowInfo(DataFormatBroken,
                          "cluster drift finalize offset outside shard");
            }
            const size_t local = static_cast<size_t>(offset - first_);
            const uint64_t n = static_cast<uint64_t>(historical[local]);
            const uint64_t p = has_pos ? pos_partial_.counts[pi] : 0;
            const uint64_t d = has_neg ? neg_partial_.counts[ni] : 0;
            const double* p_sums =
                has_pos ? (pos_partial_.sums.data() + pi * dim) : nullptr;
            const double* n_sums =
                has_neg ? (neg_partial_.sums.data() + ni * dim) : nullptr;
            if (has_pos) {
                ++pi;
            }
            if (has_neg) {
                ++ni;
            }

            const uint64_t n_survive = (n > d) ? (n - d) : 0;
            if (p > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) -
                        n_survive) {
                ThrowInfo(UnexpectedError, "cluster bucket row count overflow");
            }
            const uint64_t n_next = n_survive + p;
            next_counts[local] = static_cast<int64_t>(n_next);

            bool write_centroid = false;
            if (n_survive == 0) {
                // Case 1: old rows completely deleted/migrated away.
                if (p > 0) {
                    const double inv_p = 1.0 / static_cast<double>(p);
                    for (size_t j = 0; j < dim; ++j) {
                        work[j] = is_cosine ? p_sums[j] : (p_sums[j] * inv_p);
                        if (!std::isfinite(work[j])) {
                            ThrowInfo(UnexpectedError,
                                      "nonfinite positive-only centroid mean");
                        }
                    }
                    write_centroid = !is_cosine || NormalizeInPlace(work);
                }
                // If p == 0 as well, bucket is empty: preserve old centroid bytes.
            } else {
                const bool safe_subtract =
                    (d == 0) ||
                    (static_cast<double>(n_survive) >=
                     alpha * static_cast<double>(n));
                auto apply_convex_fallback = [&]() -> bool {
                    degraded_flags[local] = 1;
                    const double inv_next = 1.0 / static_cast<double>(n_next);
                    for (size_t j = 0; j < dim; ++j) {
                        const double old_coord = static_cast<double>(
                            static_cast<float>(old_[local * dim + j]));
                        const double w = static_cast<double>(n_survive) *
                                             old_coord +
                                         (has_pos ? p_sums[j] : 0.0);
                        work[j] = is_cosine ? w : (w * inv_next);
                        if (!std::isfinite(work[j])) {
                            ThrowInfo(UnexpectedError,
                                      "nonfinite fallback centroid mean");
                        }
                    }
                    return !is_cosine || NormalizeInPlace(work);
                };

                if (safe_subtract) {
                    // Case 2: safe subtractive (or pure positive) update.
                    const double inv_next = 1.0 / static_cast<double>(n_next);
                    for (size_t j = 0; j < dim; ++j) {
                        const double old_coord = static_cast<double>(
                            static_cast<float>(old_[local * dim + j]));
                        const double w =
                            static_cast<double>(n) * old_coord -
                            (has_neg ? n_sums[j] : 0.0) +
                            (has_pos ? p_sums[j] : 0.0);
                        work[j] = is_cosine ? w : (w * inv_next);
                        if (!std::isfinite(work[j])) {
                            ThrowInfo(UnexpectedError,
                                      "nonfinite subtractive centroid mean");
                        }
                    }
                    if (!is_cosine) {
                        write_centroid = true;
                    } else if (NormalizeInPlace(work)) {
                        write_centroid = true;
                    } else if (d > 0) {
                        write_centroid = apply_convex_fallback();
                    }
                } else {
                    // Case 3: heavy deletion fallback to convex combination.
                    write_centroid = apply_convex_fallback();
                }
            }

            if (write_centroid) {
                for (size_t j = 0; j < dim; ++j) {
                    const T val(static_cast<float>(work[j]));
                    if (!std::isfinite(static_cast<float>(val))) {
                        ThrowInfo(UnexpectedError,
                                  "centroid coordinate outside dtype");
                    }
                    result[local * dim + j] = val;
                }
            }
        }

        auto encoded = EncodeCentroids(result.data(), count, pos_partial_.spec.dim);
        AssertInfo(encoded.ByteSizeLong() <= INT32_MAX &&
                       output.SerializeAndHoldProto(encoded),
                   "cannot encode cluster drift candidate");
        changed =
            std::memcmp(result.data(), old_.data(), old_.size() * sizeof(T)) != 0;
    }

 private:
    void
    mergeOne(knowhere::CentroidPartial& target,
             const uint32_t* offsets,
             const uint64_t* counts,
             const double* sums,
             uint32_t buckets,
             int64_t dim) {
        if (dim != target.spec.dim || buckets > buckets_ ||
            (buckets > 0 && (!offsets || !counts || !sums))) {
            ThrowInfo(DataFormatBroken, "invalid cluster drift partial shape");
        }
        if (buckets == 0) {
            return;
        }
        knowhere::CentroidPartial incoming;
        incoming.spec = target.spec;
        incoming.offsets.assign(offsets, offsets + buckets);
        incoming.counts.assign(counts, counts + buckets);
        incoming.sums.assign(
            sums,
            sums + static_cast<size_t>(buckets) * static_cast<size_t>(dim));
        for (uint32_t off : incoming.offsets) {
            if (off < first_ || off - first_ >= buckets_) {
                ThrowInfo(DataFormatBroken,
                          "cluster drift partial offset outside its shard");
            }
        }
        auto merged =
            knowhere::MergeCentroidPartials(target, incoming, buckets_);
        if (!merged.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(merged.error()),
                      "cannot merge cluster drift partial: {}",
                      merged.what());
        }
        target = std::move(merged.value());
    }

    uint32_t first_, buckets_;
    knowhere::Cluster<knowhere::ClusterNode> node_;
    std::vector<T> old_;
    knowhere::CentroidPartial pos_partial_;
    knowhere::CentroidPartial neg_partial_;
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
                       uint8_t is_negative,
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
            vectors, bytes, offsets, rows, is_negative != 0, token);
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
                           uint32_t* pos_buckets,
                           uint32_t* neg_buckets,
                           int64_t* dim) {
    using namespace milvus;
    try {
#if __has_include("knowhere/cluster/centroid_drift.h")
        AssertInfo(handle && pos_buckets && neg_buckets && dim,
                   "missing cluster drift partial size arguments");
        const auto* d = static_cast<const clustering::Drift*>(handle);
        *pos_buckets = static_cast<uint32_t>(d->PosPartial().offsets.size());
        *neg_buckets = static_cast<uint32_t>(d->NegPartial().offsets.size());
        *dim = d->PosPartial().spec.dim;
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
                        uint32_t* pos_offsets,
                        uint64_t* pos_counts,
                        double* pos_sums,
                        uint32_t pos_buckets,
                        uint32_t* neg_offsets,
                        uint64_t* neg_counts,
                        double* neg_sums,
                        uint32_t neg_buckets,
                        int64_t dim) {
    using namespace milvus;
    try {
#if __has_include("knowhere/cluster/centroid_drift.h")
        AssertInfo(handle, "missing cluster drift handle");
        const auto* d = static_cast<const clustering::Drift*>(handle);
        const auto& pos = d->PosPartial();
        const auto& neg = d->NegPartial();
        AssertInfo(pos_buckets == pos.offsets.size() &&
                       neg_buckets == neg.offsets.size() &&
                       dim == pos.spec.dim &&
                       (pos_buckets == 0 ||
                        (pos_offsets && pos_counts && pos_sums)) &&
                       (neg_buckets == 0 ||
                        (neg_offsets && neg_counts && neg_sums)),
                   "mismatched cluster drift partial buffer");
        if (pos_buckets > 0) {
            std::copy_n(pos.offsets.data(), pos_buckets, pos_offsets);
            std::copy_n(pos.counts.data(), pos_buckets, pos_counts);
            std::copy_n(
                pos.sums.data(),
                static_cast<size_t>(pos_buckets) * static_cast<size_t>(dim),
                pos_sums);
        }
        if (neg_buckets > 0) {
            std::copy_n(neg.offsets.data(), neg_buckets, neg_offsets);
            std::copy_n(neg.counts.data(), neg_buckets, neg_counts);
            std::copy_n(
                neg.sums.data(),
                static_cast<size_t>(neg_buckets) * static_cast<size_t>(dim),
                neg_sums);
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
                         const uint32_t* pos_offsets,
                         const uint64_t* pos_counts,
                         const double* pos_sums,
                         uint32_t pos_buckets,
                         const uint32_t* neg_offsets,
                         const uint64_t* neg_counts,
                         const double* neg_sums,
                         uint32_t neg_buckets,
                         int64_t dim) {
    using namespace milvus;
    try {
#if __has_include("knowhere/cluster/centroid_drift.h")
        AssertInfo(handle, "missing cluster drift handle");
        static_cast<clustering::Drift*>(handle)->MergePartial(pos_offsets,
                                                              pos_counts,
                                                              pos_sums,
                                                              pos_buckets,
                                                              neg_offsets,
                                                              neg_counts,
                                                              neg_sums,
                                                              neg_buckets,
                                                              dim);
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
                     double min_survive_ratio,
                     ProtoLayoutInterface candidate,
                     int64_t* next_counts,
                     uint8_t* degraded_flags,
                     uint8_t* changed) {
    using namespace milvus;
    try {
#if __has_include("knowhere/cluster/centroid_drift.h")
        AssertInfo(handle && candidate && next_counts && degraded_flags &&
                       changed,
                   "missing cluster drift output");
        static_cast<clustering::Drift*>(handle)->Finalize(
            historical,
            count,
            min_survive_ratio,
            *reinterpret_cast<milvus::ProtoLayout*>(candidate),
            next_counts,
            degraded_flags,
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
