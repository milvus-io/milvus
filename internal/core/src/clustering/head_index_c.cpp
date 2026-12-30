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

#include "clustering/head_index_c.h"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "clustering/CentroidDataset.h"
#include "common/CGoCatch.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "knowhere/bitsetview.h"
#include "knowhere/index/index_factory.h"
#include "knowhere/version.h"
#include "pb/clustering.pb.h"

namespace {
using namespace milvus;
using Snapshot = proto::clustering::ClusterStatsSnapshot;

folly::CancellationToken
HeadToken(void* source) {
    if (source == nullptr) {
        return {};
    }
    auto token = static_cast<folly::CancellationSource*>(source)->getToken();
    if (token.isCancellationRequested()) {
        ThrowInfo(FollyCancel, "cluster head operation canceled");
    }
    return token;
}

struct Head {
    knowhere::Index<knowhere::IndexNode> index;
    knowhere::Json config;
    std::string type;
    std::string metric;
    DataType dtype;
    int64_t rows;
    int64_t dim;
};

std::string
ToUpperASCII(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) {
        return static_cast<char>(std::toupper(c));
    });
    return s;
}

bool
IsMasked(const uint8_t* bits, int64_t idx) {
    return bits != nullptr && ((bits[idx / 8] >> (idx % 8)) & 1u) != 0;
}

float
ClampFiniteFloat(double v) {
    const double max_f = static_cast<double>(std::numeric_limits<float>::max());
    if (v > max_f) {
        return std::numeric_limits<float>::max();
    }
    if (v < -max_f) {
        return -std::numeric_limits<float>::max();
    }
    return static_cast<float>(v);
}

template <typename T>
void
ExactFP64FallbackForMissingRows(const Head* head,
                                const T* queries,
                                const std::vector<int64_t>& missing_rows,
                                const uint8_t* disable_bitset,
                                int64_t* labels,
                                float* distances) {
    std::vector<int64_t> unmasked_ids;
    unmasked_ids.reserve(static_cast<size_t>(head->rows));
    for (int64_t c = 0; c < head->rows; ++c) {
        if (!IsMasked(disable_bitset, c)) {
            unmasked_ids.push_back(c);
        }
    }
    AssertInfo(!unmasked_ids.empty(), "no unmasked centroids for fallback");
    if (!head->index.HasRawData(head->metric)) {
        ThrowInfo(UnexpectedError,
                  "cluster head topk=1 missed writable centroids and index "
                  "type {} has no raw data",
                  head->type);
    }
    auto id_ds = knowhere::GenIdsDataSet(
        static_cast<int64_t>(unmasked_ids.size()), unmasked_ids.data());
    auto retrieved = head->index.GetVectorByIds(id_ds);
    if (!retrieved.has_value()) {
        ThrowInfo(KnowhereStatusToErrorCode(retrieved.error()),
                  "cluster head fallback GetVectorByIds failed: {}",
                  retrieved.what());
    }
    const auto* centroids =
        static_cast<const T*>(retrieved.value()->GetTensor());
    AssertInfo(
        centroids != nullptr && retrieved.value()->GetRows() ==
                                    static_cast<int64_t>(unmasked_ids.size()),
        "invalid cluster head raw centroids tensor");

    const std::string metric_upper = ToUpperASCII(head->metric);
    const bool is_l2 = (metric_upper == "L2");
    const bool is_cosine = (metric_upper == "COSINE");
    const int64_t dim = head->dim;

    for (int64_t q : missing_rows) {
        const T* qvec = queries + q * dim;
        double q_norm_sq = 0.0;
        if (is_cosine) {
            for (int64_t d = 0; d < dim; ++d) {
                const double qv =
                    static_cast<double>(static_cast<float>(qvec[d]));
                q_norm_sq += qv * qv;
            }
        }
        const double q_norm = is_cosine ? std::sqrt(q_norm_sq) : 1.0;

        int64_t best_id = -1;
        double best_score = is_l2 ? std::numeric_limits<double>::infinity()
                                  : -std::numeric_limits<double>::infinity();

        for (size_t idx = 0; idx < unmasked_ids.size(); ++idx) {
            const T* cvec = centroids + static_cast<int64_t>(idx) * dim;
            double score = 0.0;
            if (is_l2) {
                for (int64_t d = 0; d < dim; ++d) {
                    const double diff =
                        static_cast<double>(static_cast<float>(qvec[d])) -
                        static_cast<double>(static_cast<float>(cvec[d]));
                    score += diff * diff;
                }
            } else if (is_cosine) {
                double dot = 0.0;
                double c_norm_sq = 0.0;
                for (int64_t d = 0; d < dim; ++d) {
                    const double qv =
                        static_cast<double>(static_cast<float>(qvec[d]));
                    const double cv =
                        static_cast<double>(static_cast<float>(cvec[d]));
                    dot += qv * cv;
                    c_norm_sq += cv * cv;
                }
                const double denom = q_norm * std::sqrt(c_norm_sq);
                score =
                    (denom > 0.0 && std::isfinite(denom)) ? (dot / denom) : 0.0;
            } else {
                for (int64_t d = 0; d < dim; ++d) {
                    score += static_cast<double>(static_cast<float>(qvec[d])) *
                             static_cast<double>(static_cast<float>(cvec[d]));
                }
            }
            const bool better = best_id < 0 || (is_l2 ? (score < best_score)
                                                      : (score > best_score));
            if (better) {
                best_id = unmasked_ids[idx];
                best_score = score;
            }
        }
        AssertInfo(best_id >= 0 && best_id < head->rows,
                   "cluster head FP64 fallback failed to select centroid");
        labels[q] = best_id;
        distances[q] = ClampFiniteFloat(best_score);
    }
}

bool
HasUnmaskedBit(const uint8_t* bits, int64_t n) {
    if (bits == nullptr || n <= 0) {
        return n > 0;
    }
    const int64_t full_bytes = n / 8;
    for (int64_t i = 0; i < full_bytes; ++i) {
        if (bits[i] != 0xFF) {
            return true;
        }
    }
    const int rem = static_cast<int>(n % 8);
    if (rem > 0) {
        const uint8_t mask = static_cast<uint8_t>((1u << rem) - 1u);
        if ((bits[full_bytes] & mask) != mask) {
            return true;
        }
    }
    return false;
}

Snapshot
ParseSnapshot(const uint8_t* bytes, uint64_t size) {
    Snapshot snapshot;
    AssertInfo(bytes && size <= std::numeric_limits<int>::max() &&
                   snapshot.ParseFromArray(bytes, static_cast<int>(size)),
               "invalid cluster head snapshot");
    AssertInfo(snapshot.has_vector(), "cluster head requires vector snapshot");
    const auto& vec = snapshot.vector();
    AssertInfo(vec.dim() > 0 && vec.num_centroids() > 0 &&
                   !vec.metric_type().empty() && vec.head_index_version() > 0 &&
                   knowhere::Version::VersionSupport(
                       knowhere::Version(vec.head_index_version())),
               "invalid cluster head shape, metric or version");
    return snapshot;
}

template <class F>
decltype(auto)
WithHeadType(DataType type, F&& f) {
    switch (type) {
        case DataType::VECTOR_FLOAT:
            return f.template operator()<knowhere::fp32>();
        case DataType::VECTOR_FLOAT16:
            return f.template operator()<knowhere::fp16>();
        case DataType::VECTOR_BFLOAT16:
            return f.template operator()<knowhere::bf16>();
        default:
            ThrowInfo(DataTypeInvalid, "unsupported cluster head dtype");
    }
}

std::unique_ptr<Head>
Create(const Snapshot& snapshot) {
    const auto& vec = snapshot.vector();
    std::string type;
    knowhere::Json config;
    for (const auto& [key, value] : vec.head_index_params()) {
        config[key] = value;
        if (key == "index_type") {
            type = value;
        }
        AssertInfo(key != "metric_type" || value == vec.metric_type(),
                   "head metric conflicts with snapshot");
    }
    AssertInfo(!type.empty(), "missing cluster head index type");
    // K == 1 automatically forces FLAT to avoid IVF/HNSW parameter underflow.
    if (vec.num_centroids() == 1 && type != "FLAT") {
        knowhere::Json flat_cfg;
        flat_cfg["index_type"] = "FLAT";
        config = std::move(flat_cfg);
        type = "FLAT";
    }
    config.erase("disable_fallback_brute_force");
    config["dim"] = vec.dim();
    config["metric_type"] = vec.metric_type();
    auto dtype = static_cast<DataType>(snapshot.data_type());
    return WithHeadType(dtype, [&]<typename T>() {
        auto index = knowhere::IndexFactory::Instance().Create<T>(
            type, vec.head_index_version());
        if (!index.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(index.error()),
                      "cannot create cluster head: {}",
                      index.what());
        }
        return std::make_unique<Head>(
            Head{std::move(index.value()),
                 std::move(config),
                 type,
                 vec.metric_type(),
                 dtype,
                 static_cast<int64_t>(vec.num_centroids()),
                 vec.dim()});
    });
}
}  // namespace

int32_t
ClusterHeadCurrentVersion() {
    return knowhere::Version::GetCurrentVersion().VersionNumber();
}

CStatus
BuildClusterHead(const uint8_t* snapshot,
                 uint64_t snapshot_size,
                 const float* centroids_fp32,
                 int64_t centroid_floats,
                 void* cancellation_source,
                 uintptr_t user,
                 CClusterHeadWriter writer) {
    using namespace milvus;
    try {
        AssertInfo(writer != nullptr, "missing head file writer");
        OpContext ctx(HeadToken(cancellation_source));
        auto head = Create(ParseSnapshot(snapshot, snapshot_size));
        AssertInfo(
            centroids_fp32 != nullptr &&
                head->rows <= std::numeric_limits<int64_t>::max() / head->dim &&
                centroid_floats == head->rows * head->dim,
            "head centroids do not match snapshot shape");
        auto dataset = WithHeadType(head->dtype, [&]<typename T>() {
            return clustering::BuildTypedCentroidDatasetFromFP32<T>(
                centroids_fp32, head->rows, head->dim);
        });
        auto status = head->index.Build(dataset, head->config, true, {}, &ctx);
        if (status != knowhere::Status::success) {
            ThrowInfo(KnowhereBuildStatusToErrorCode(status),
                      "cluster head build failed: {}",
                      static_cast<int>(status));
        }
        knowhere::BinarySet binary;
        if (ctx.cancellation_token.isCancellationRequested()) {
            ThrowInfo(FollyCancel, "cluster head build canceled");
        }
        status = head->index.Serialize(binary);
        if (status != knowhere::Status::success) {
            ThrowInfo(KnowhereBuildStatusToErrorCode(status),
                      "cluster head serialization failed: {}",
                      static_cast<int>(status));
        }
        AssertInfo(!binary.binary_map_.empty(), "empty serialized head");
        for (const auto& [name, blob] : binary.binary_map_) {
            AssertInfo(!name.empty() && name != "." && name != ".." &&
                           name.find('/') == std::string::npos &&
                           name.find('\\') == std::string::npos && blob &&
                           blob->data && blob->size > 0,
                       "invalid cluster head file");
            if (!writer(user,
                        name.c_str(),
                        blob->data.get(),
                        static_cast<uint64_t>(blob->size))) {
                ThrowInfo(FollyCancel, "cluster head file write aborted");
            }
        }
        return SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
LoadClusterHead(CClusterHead* output,
                const uint8_t* snapshot,
                uint64_t snapshot_size,
                const char* const* file_names,
                const uint8_t* const* file_datas,
                const uint64_t* file_sizes,
                size_t file_count) {
    using namespace milvus;
    try {
        AssertInfo(output != nullptr, "missing head output");
        *output = nullptr;
        auto head = Create(ParseSnapshot(snapshot, snapshot_size));
        AssertInfo(file_count > 0 && file_names && file_datas && file_sizes,
                   "invalid cluster head file inventory");
        knowhere::BinarySet binary;
        for (size_t i = 0; i < file_count; ++i) {
            AssertInfo(
                file_names[i] && file_datas[i] && file_sizes[i] > 0 &&
                    file_sizes[i] <= static_cast<uint64_t>(
                                         std::numeric_limits<int64_t>::max()),
                "empty or oversized cluster head file");
            std::string name(file_names[i]);
            AssertInfo(!name.empty() && !binary.Contains(name),
                       "invalid or duplicate cluster head file");
            auto bytes = std::shared_ptr<uint8_t[]>(new uint8_t[file_sizes[i]]);
            std::memcpy(bytes.get(), file_datas[i], file_sizes[i]);
            binary.Append(name, std::move(bytes), file_sizes[i]);
        }
        auto status = head->index.Deserialize(binary, head->config);
        if (status != knowhere::Status::success) {
            ThrowInfo(KnowhereStatusToErrorCode(status),
                      "cluster head load failed: {}",
                      static_cast<int>(status));
        }
        AssertInfo(
            head->index.Count() == head->rows && head->index.Dim() == head->dim,
            "loaded cluster head shape does not match snapshot");
        *output = head.release();
        return SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

void
DeleteClusterHead(CClusterHead head) {
    delete static_cast<Head*>(head);
}

CStatus
SearchClusterHead(CClusterHead handle,
                  const uint8_t* queries,
                  uint64_t query_bytes,
                  int64_t nq,
                  int64_t topk,
                  const uint8_t* disable_bitset,
                  uint64_t disable_bitset_bits,
                  int64_t* labels,
                  float* distances,
                  void* cancellation_source) {
    using namespace milvus;
    try {
        auto* head = static_cast<Head*>(handle);
        OpContext ctx(HeadToken(cancellation_source));
        AssertInfo(head && queries && labels && distances && nq > 0 &&
                       topk > 0 && topk <= head->rows &&
                       nq <= std::numeric_limits<int64_t>::max() /
                                 sizeof(int64_t) / topk,
                   "invalid cluster head query");
        knowhere::BitsetView bitset;
        if (disable_bitset != nullptr || disable_bitset_bits != 0) {
            AssertInfo(
                disable_bitset != nullptr &&
                    disable_bitset_bits == static_cast<uint64_t>(head->rows),
                "invalid cluster head disable_bitset length");
            bitset = knowhere::BitsetView(
                disable_bitset, static_cast<size_t>(disable_bitset_bits));
        }
        auto dataset = WithHeadType(head->dtype, [&]<typename T>() {
            AssertInfo(static_cast<uint64_t>(nq) <=
                               std::numeric_limits<int64_t>::max() / sizeof(T) /
                                   head->dim &&
                           query_bytes == static_cast<uint64_t>(nq) *
                                              head->dim * sizeof(T),
                       "cluster head query tensor shape mismatch");
            size_t count = query_bytes / sizeof(T);
            auto values = std::make_unique<T[]>(count);
            std::memcpy(values.get(), queries, query_bytes);
            for (size_t i = 0; i < count; ++i) {
                AssertInfo(std::isfinite(static_cast<float>(values[i])),
                           "nonfinite cluster head query");
            }
            return knowhere::GenResultDataSet(nq, head->dim, std::move(values));
        });
        auto config = head->config;
        config["k"] = topk;
        auto result = head->index.Search(dataset, config, bitset, &ctx);
        if (!result.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(result.error()),
                      "cluster head probe failed: {}",
                      result.what());
        }
        AssertInfo(result.value()->GetRows() == nq &&
                       result.value()->GetDim() == topk &&
                       result.value()->GetIds() &&
                       result.value()->GetDistance(),
                   "invalid cluster head result shape");
        std::copy_n(result.value()->GetIds(), nq * topk, labels);
        std::copy_n(result.value()->GetDistance(), nq * topk, distances);

        if (topk == 1 && HasUnmaskedBit(disable_bitset, head->rows)) {
            std::vector<int64_t> missing_rows;
            for (int64_t q = 0; q < nq; ++q) {
                if (labels[q] == -1) {
                    missing_rows.push_back(q);
                }
            }
            if (!missing_rows.empty()) {
                const std::string upper_type = ToUpperASCII(head->type);
                const bool can_retry_probe =
                    upper_type.find("IVF") != std::string::npos ||
                    upper_type.find("SCANN") != std::string::npos;
                if (can_retry_probe) {
                    auto sub_dataset =
                        WithHeadType(head->dtype, [&]<typename T>() {
                            const auto* all_q =
                                static_cast<const T*>(dataset->GetTensor());
                            const int64_t sub_nq =
                                static_cast<int64_t>(missing_rows.size());
                            auto sub_vals = std::make_unique<T[]>(
                                static_cast<size_t>(sub_nq * head->dim));
                            for (int64_t i = 0; i < sub_nq; ++i) {
                                std::memcpy(
                                    sub_vals.get() + i * head->dim,
                                    all_q + missing_rows[i] * head->dim,
                                    static_cast<size_t>(head->dim) * sizeof(T));
                            }
                            return knowhere::GenResultDataSet(
                                sub_nq, head->dim, std::move(sub_vals));
                        });
                    auto retry_cfg = config;
                    retry_cfg["nprobe"] = std::min<int64_t>(head->rows, 65536);
                    if (upper_type.find("SCANN") != std::string::npos) {
                        retry_cfg["reorder_k"] = head->rows;
                    }
                    auto retry = head->index.Search(
                        sub_dataset, retry_cfg, bitset, &ctx);
                    if (!retry.has_value()) {
                        ThrowInfo(KnowhereStatusToErrorCode(retry.error()),
                                  "cluster head retry probe failed: {}",
                                  retry.what());
                    }
                    const int64_t sub_nq =
                        static_cast<int64_t>(missing_rows.size());
                    AssertInfo(retry.value()->GetRows() == sub_nq &&
                                   retry.value()->GetDim() == 1 &&
                                   retry.value()->GetIds() &&
                                   retry.value()->GetDistance(),
                               "invalid cluster head retry result shape");
                    std::vector<int64_t> still_missing;
                    for (int64_t i = 0; i < sub_nq; ++i) {
                        const int64_t q = missing_rows[i];
                        const int64_t id = retry.value()->GetIds()[i];
                        if (id >= 0) {
                            labels[q] = id;
                            distances[q] = retry.value()->GetDistance()[i];
                        } else {
                            still_missing.push_back(q);
                        }
                    }
                    missing_rows = std::move(still_missing);
                }
                if (!missing_rows.empty()) {
                    WithHeadType(head->dtype, [&]<typename T>() {
                        ExactFP64FallbackForMissingRows<T>(
                            head,
                            static_cast<const T*>(dataset->GetTensor()),
                            missing_rows,
                            disable_bitset,
                            labels,
                            distances);
                    });
                }
            }
            for (int64_t q = 0; q < nq; ++q) {
                AssertInfo(labels[q] >= 0 && labels[q] < head->rows &&
                               std::isfinite(distances[q]),
                           "cluster head topk=1 returned invalid slot despite "
                           "unmasked centroids");
            }
        }

        for (int64_t i = 0; i < nq * topk; ++i) {
            const auto id = labels[i];
            if (id == -1) {
                continue;
            }
            AssertInfo(
                id >= 0 && id < head->rows && std::isfinite(distances[i]),
                "invalid cluster head hit");
        }
        return SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}
