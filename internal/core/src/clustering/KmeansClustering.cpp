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

#include "clustering/KmeansClustering.h"

#include <algorithm>
#include <cstdint>
#include <ctime>
#include <limits>
#include <numeric>
#include <random>
#include <unordered_map>
#include <utility>

#include "common/FastMem.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "fmt/core.h"
#include "folly/ScopeGuard.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/futures/Future.h"

#include "knowhere/cluster/cluster.h"
#include "knowhere/cluster/cluster_factory.h"
#include "knowhere/cluster/cluster_node.h"
#include "knowhere/comp/time_recorder.h"
#include "knowhere/config.h"
#include "knowhere/expected.h"
#include "log/Log.h"
#include "pb/schema.pb.h"
#include "storage/ThreadPools.h"
#include "storage/Util.h"

namespace milvus::clustering {

KmeansClustering::KmeansClustering(
    const storage::FileManagerContext& file_manager_context)
    : file_manager_context_(file_manager_context) {
    file_manager_ =
        std::make_unique<storage::MemFileManagerImpl>(file_manager_context);
    AssertInfo(file_manager_ != nullptr, "create file manager failed!");
    int64_t collection_id = file_manager_context.fieldDataMeta.collection_id;
    int64_t partition_id = file_manager_context.fieldDataMeta.partition_id;
    msg_header_ = fmt::format(
        "collection: {}, partition: {} ", collection_id, partition_id);
}

// Training reads a prefix and assignment reads the remaining rows. Validate
// each batch before passing a view to either consumer.
template <typename T, typename Consumer>
void
KmeansClustering::ReadSegment(const Segment& segment,
                              int64_t dim,
                              int64_t offset,
                              int64_t rows,
                              Consumer&& consume) {
    if (rows == 0 && segment.rows > 0) {
        // A fully sampled segment was already checked during training.
        return;
    }
    const int64_t row_bytes = dim * sizeof(T);
    const bool read_to_end = offset + rows == segment.rows;
    int64_t delivered = 0;
    int64_t skip = segment.manifest.empty() ? offset : 0;
    auto visit = [&](FieldDataPtr field) {
        const int64_t bytes = field->DataSize();
        AssertInfo(bytes % row_bytes == 0 && field->get_dim() == dim,
                   "Invalid vector shape in segment {}",
                   segment.id);
        const auto available = bytes / row_bytes;
        const auto start = std::min(skip, available);
        skip -= start;
        if (read_to_end && available - start > rows - delivered) {
            ThrowInfo(ErrorCode::FileReadFailed,
                      "Analyze segment {} contains more than {} rows",
                      segment.id,
                      segment.rows);
        }
        const auto count = std::min(rows - delivered, available - start);
        if (count > 0) {
            const auto* data = reinterpret_cast<const T*>(field->Data());
            consume(data + start * dim, count);
            delivered += count;
        }
    };

    if (!segment.manifest.empty()) {
        const auto& meta = file_manager_context_.fieldDataMeta;
        storage::IterateFieldDataFromManifest(
            segment.manifest,
            file_manager_context_.loon_ffi_properties,
            meta,
            static_cast<DataType>(meta.field_schema.data_type()),
            dim,
            static_cast<DataType>(meta.field_schema.element_type()),
            std::nullopt,
            visit,
            read_batch_bytes_,
            // The range reader truncates batches at max_rows. Probe one
            // extra row at the declared end, including an empty segment.
            read_to_end ? rows + 1 : rows,
            offset);
    } else {
        // V1 has no row-range API. Skip the sampled prefix across binlogs.
        const auto slice_size = std::max<int64_t>(1, FILE_SLICE_SIZE.load());
        const auto batch = std::max<size_t>(1, read_batch_bytes_ / slice_size);
        const auto& files = segment.files;
        for (size_t i = 0;
             i < files.size() && (read_to_end || delivered < rows);
             i += batch) {
            Config config;
            config[INSERT_FILES_KEY] = std::vector<std::string>(
                files.begin() + i,
                files.begin() + std::min(files.size(), i + batch));
            auto fields = file_manager_->CacheRawDataToMemory(config);
            for (auto& field : fields) {
                visit(std::move(field));
                if (!read_to_end && delivered == rows) {
                    break;
                }
            }
        }
    }
    if (delivered != rows) {
        ThrowInfo(ErrorCode::FileReadFailed,
                  "Analyze segment {} expected {} rows at offset {}, got {}",
                  segment.id,
                  rows,
                  offset,
                  delivered);
    }
}

template <typename T>
milvus::proto::clustering::ClusteringCentroidsStats
KmeansClustering::CentroidsToPB(const T* centroids,
                                const int64_t num_clusters,
                                const int64_t dim) {
    milvus::proto::clustering::ClusteringCentroidsStats stats;
    for (auto i = 0; i < num_clusters; i++) {
        milvus::proto::schema::VectorField* vector_field =
            stats.add_centroids();
        vector_field->set_dim(dim);
        milvus::proto::schema::FloatArray* float_array =
            vector_field->mutable_float_vector();
        for (auto j = 0; j < dim; j++) {
            float_array->add_data(float(centroids[i * dim + j]));
        }
    }
    return stats;
}

template <typename T>
bool
KmeansClustering::IsDataSkew(
    const milvus::proto::clustering::AnalyzeInfo& config,
    const int64_t dim,
    std::vector<int64_t>& num_in_each_centroid) {
    auto min_cluster_ratio = config.min_cluster_ratio();
    auto max_cluster_ratio = config.max_cluster_ratio();
    auto max_cluster_size = config.max_cluster_size();
    std::sort(num_in_each_centroid.begin(), num_in_each_centroid.end());
    const auto avg_size = std::accumulate(num_in_each_centroid.begin(),
                                          num_in_each_centroid.end(),
                                          int64_t{0}) /
                          (num_in_each_centroid.size());
    if (num_in_each_centroid.front() <= min_cluster_ratio * avg_size) {
        LOG_INFO(msg_header_ + "minimum cluster too small: {}, avg: {}",
                 num_in_each_centroid.front(),
                 avg_size);
        return true;
    }
    if (num_in_each_centroid.back() >= max_cluster_ratio * avg_size) {
        LOG_INFO(msg_header_ + "maximum cluster too large: {}, avg: {}",
                 num_in_each_centroid.back(),
                 avg_size);
        return true;
    }
    if (num_in_each_centroid.back() * dim * sizeof(T) >= max_cluster_size) {
        LOG_INFO(msg_header_ + "maximum cluster size too large: {}B",
                 num_in_each_centroid.back() * dim * sizeof(T));
        return true;
    }
    return false;
}

template <typename T>
void
KmeansClustering::AssignAndUpload(
    knowhere::Cluster<knowhere::ClusterNode>& cluster_node,
    const milvus::proto::clustering::AnalyzeInfo& config,
    const std::vector<Segment>& segments,
    std::span<const uint32_t> sample_mapping) {
    const auto dim = config.dim();
    const auto num_clusters = config.num_clusters();
    auto& pool =
        milvus::ThreadPools::GetExecutor(milvus::ThreadPoolPriority::MIDDLE);
    auto manager = file_manager_->GetChunkManager();
    struct Upload {
        std::string path;
        folly::SemiFuture<folly::Unit> future;
        bool written = false;
    };
    std::vector<Upload> uploads;
    uploads.reserve(segments.size() + 1);
    // Drain outstanding writes on any read, assignment or upload failure.
    // Only remove objects whose writes completed successfully.
    auto rollback = folly::makeGuard([&] {
        for (auto& upload : uploads) {
            try {
                if (upload.future.valid()) {
                    upload.written =
                        std::move(upload.future).getTry().hasValue();
                }
                if (upload.written) {
                    manager->Remove(upload.path);
                }
            } catch (const std::exception& e) {
                LOG_WARN(msg_header_ + "failed to roll back {}: {}",
                         upload.path,
                         e.what());
            }
        }
    });
    auto submit = [&](const std::string& path, const auto& message) {
        std::string encoded;
        AssertInfo(message.SerializeToString(&encoded),
                   "Cannot serialize clustering result {}",
                   path);
        const int64_t size = encoded.size();
        uploads.push_back(
            {path,
             folly::via(&pool,
                        [manager, path, data = std::move(encoded)]() mutable {
                            manager->Write(
                                path,
                                reinterpret_cast<uint8_t*>(data.data()),
                                data.size());
                        })
                 .semi()});
        return size;
    };
    ClusteringResultMeta result;
    result.centroid_path =
        GetRemoteCentroidsObjectPrefix() + "/" + std::string(CENTROIDS_NAME);
    {
        auto centroids = cluster_node.GetCentroids();
        if (!centroids.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(centroids.error()),
                      "failed to get centroids: {}: {}",
                      KnowhereStatusString(centroids.error()),
                      centroids.what());
        }
        // Knowhere returns an owning copy. Release it after serialization.
        result.centroid_file_size =
            submit(result.centroid_path,
                   CentroidsToPB<T>(
                       static_cast<const T*>(centroids.value()->GetTensor()),
                       num_clusters,
                       dim));
    }

    std::vector<int64_t> totals(num_clusters, 0);
    for (const auto& segment : segments) {
        milvus::proto::clustering::ClusteringCentroidIdMappingStats stats;
        auto* mapping = stats.mutable_centroid_id_mapping();
        mapping->Resize(static_cast<int>(segment.rows), 0);
        if (segment.sample_rows > 0) {
            std::copy_n(sample_mapping.data(),
                        segment.sample_rows,
                        mapping->mutable_data());
            sample_mapping = sample_mapping.subspan(segment.sample_rows);
        }
        auto offset = segment.sample_rows;
        ReadSegment<T>(
            segment,
            dim,
            offset,
            segment.rows - offset,
            [&](const T* vectors, int64_t rows) {
                auto dataset = GenDataset(rows, dim, vectors);
                auto assigned = cluster_node.Assign(*dataset);
                if (!assigned.has_value()) {
                    ThrowInfo(KnowhereStatusToErrorCode(assigned.error()),
                              "failed to kmeans assign: {}: {}",
                              KnowhereStatusString(assigned.error()),
                              assigned.what());
                }
                AssertInfo(assigned.value()->GetRows() == rows,
                           "Analyze assignment size mismatch for segment {}",
                           segment.id);
                const auto* ids =
                    static_cast<const uint32_t*>(assigned.value()->GetTensor());
                std::copy_n(ids, rows, mapping->mutable_data() + offset);
                offset += rows;
            });
        auto* counts = stats.mutable_num_in_centroid();
        counts->Resize(static_cast<int>(num_clusters), 0);
        for (const auto id : *mapping) {
            AssertInfo(id < num_clusters, "Invalid centroid id {}", id);
            ++(*counts)[id];
            ++totals[id];
        }
        auto path = GetRemoteCentroidIdMappingObjectPrefix(segment.id) + "/" +
                    std::string(OFFSET_MAPPING_NAME);
        result.id_mappings[path] = submit(path, stats);
    }
    for (auto& upload : uploads) {
        std::move(upload.future).get();
        upload.written = true;
    }
    if (IsDataSkew<T>(config, dim, totals)) {
        throw SegcoreError(ErrorCode::ClusterSkip,
                           "data skew! skip clustering");
    }
    cluster_result_ = std::move(result);
    is_runned_ = true;
    rollback.dismiss();
}

template <typename T>
void
KmeansClustering::Run(const milvus::proto::clustering::AnalyzeInfo& config) {
    is_runned_ = false;
    auto num_clusters = config.num_clusters();
    AssertInfo(
        num_clusters > 0 && num_clusters <= std::numeric_limits<int>::max(),
        "invalid number of clusters: {}",
        num_clusters);
    auto train_size = config.train_size();
    AssertInfo(train_size > 0, "train size must larger than 0");
    auto dim = config.dim();
    AssertInfo(dim > 0 && dim <= std::numeric_limits<int>::max(),
               "invalid dimension: {}",
               dim);
    auto min_cluster_ratio = config.min_cluster_ratio();
    AssertInfo(min_cluster_ratio > 0 && min_cluster_ratio < 1,
               "min cluster ratio must larger than 0, less than 1");
    auto max_cluster_ratio = config.max_cluster_ratio();
    AssertInfo(max_cluster_ratio > 1, "max cluster ratio must larger than 1");
    auto max_cluster_size = config.max_cluster_size();
    AssertInfo(max_cluster_size > 0, "max cluster size must larger than 0");

    auto cluster_node_obj =
        knowhere::ClusterFactory::Instance().Create<T>(KMEANS_CLUSTER);
    knowhere::Cluster<knowhere::ClusterNode> cluster_node;
    if (cluster_node_obj.has_value()) {
        cluster_node = std::move(cluster_node_obj.value());
    } else {
        auto err = cluster_node_obj.error();
        if (err == knowhere::Status::invalid_cluster_error) {
            throw SegcoreError(ErrorCode::ClusterSkip, cluster_node_obj.what());
        }
        throw SegcoreError(ErrorCode::KnowhereError, cluster_node_obj.what());
    }

    // Protobuf can populate the maps in a different shared library with a
    // different hash seed. Iterate them once and join by ID in a local map.
    std::unordered_map<int64_t, Segment> sources;
    sources.reserve(config.num_rows().size());
    for (const auto& [id, path] : config.manifest_paths()) {
        if (!path.empty()) {
            sources[id].manifest = path;
        }
    }
    for (const auto& [id, logs] : config.insert_files()) {
        auto& segment = sources[id];
        if (segment.manifest.empty()) {
            const auto& paths = logs.insert_files();
            segment.files.assign(paths.begin(), paths.end());
            storage::SortBinlogPaths(segment.files);
        }
    }

    int64_t data_num = 0;
    std::vector<Segment> segments;
    segments.reserve(config.num_rows().size());
    for (const auto& [id, rows] : config.num_rows()) {
        AssertInfo(rows >= 0 && rows <= std::numeric_limits<int>::max(),
                   "invalid row count {} for segment {}",
                   rows,
                   id);
        auto source = sources.find(id);
        AssertInfo(source != sources.end(),
                   "segment id {} has neither insert files nor manifest",
                   id);
        auto& segment = source->second;
        segment.id = id;
        segment.rows = rows;
        data_num += rows;
        segments.emplace_back(std::move(segment));
    }
    const int64_t row_bytes = dim * sizeof(T);
    const auto train_num = std::min(data_num, train_size / row_bytes);
    if (train_num < num_clusters) {
        LOG_WARN(msg_header_ +
                     "kmeans train num: {} less than num_clusters: {}, skip "
                     "clustering",
                 train_num,
                 num_clusters);
        throw SegcoreError(ErrorCode::ClusterSkip,
                           "sample data num less than num clusters");
    }

    const auto train_size_final = train_num * row_bytes;
    const auto read_basis =
        std::max(train_size_final, config.min_task_memory());
    read_batch_bytes_ = std::max<int64_t>(
        1, read_basis / std::max<int64_t>(1, config.read_batch_count()));
    knowhere::TimeRecorder rc(msg_header_ + "kmeans clustering",
                              2 /* log level: info */);
    LOG_INFO(msg_header_ + "pull and sample {}GB data out of {}GB data",
             train_size_final / 1024.0 / 1024.0 / 1024.0,
             data_num / 1024.0 / 1024.0 / 1024.0 * row_bytes);
    auto buf = std::make_unique<uint8_t[]>(train_size_final);
    // Keep both passes in the same order so sampled ids can be consumed
    // sequentially, including a partial final training segment.
    if (train_num < data_num) {
        std::mt19937 rng(static_cast<unsigned int>(std::time(nullptr)));
        std::shuffle(segments.begin(), segments.end(), rng);
    } else {
        std::sort(
            segments.begin(),
            segments.end(),
            [](const Segment& a, const Segment& b) { return a.id < b.id; });
    }
    int64_t sampled = 0;
    for (auto& segment : segments) {
        if (segment.rows == 0) {
            continue;  // Assignment checks empty segments too.
        }
        segment.sample_rows = std::min(segment.rows, train_num - sampled);
        ReadSegment<T>(
            segment,
            dim,
            0,
            segment.sample_rows,
            [&](const T* vectors, int64_t rows) {
                milvus::fastmem::FastMemcpy(
                    buf.get() + sampled * row_bytes, vectors, rows * row_bytes);
                sampled += rows;
            });
        if (sampled == train_num) {
            break;
        }
    }
    rc.RecordSection("sample done");

    auto dataset = GenDataset(train_num, dim, buf.get());

    LOG_INFO(msg_header_ + "train data num: {}, dim: {}, num_clusters: {}",
             train_num,
             dim,
             num_clusters);
    knowhere::Json train_conf;
    train_conf[NUM_CLUSTERS] = num_clusters;
    auto res = cluster_node.Train(*dataset, train_conf);
    if (!res.has_value()) {
        ThrowInfo(KnowhereStatusToErrorCode(res.error()),
                  "failed to kmeans train: {}: {}",
                  KnowhereStatusString(res.error()),
                  res.what());
    }
    AssertInfo(res.value()->GetRows() == train_num,
               "Analyze training mapping size mismatch");
    rc.RecordSection("clustering train done");
    dataset.reset();
    buf.reset();

    AssignAndUpload<T>(cluster_node,
                       config,
                       segments,
                       {static_cast<const uint32_t*>(res.value()->GetTensor()),
                        static_cast<size_t>(train_num)});
    rc.RecordSection("clustering result upload done");
    rc.ElapseFromBegin("clustering done");
}

template void
KmeansClustering::Run<float>(
    const milvus::proto::clustering::AnalyzeInfo& config);

}  // namespace milvus::clustering
