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

#include <string.h>
#include <algorithm>

#include "common/FastMem.h"
#include <cstdint>
#include <ctime>
#include <numeric>
#include <random>
#include <utility>

#include "clustering/KmeansClustering.h"
#include "storage/Util.h"
#include "storage/loon_ffi/property_singleton.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "fmt/core.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/futures/Future.h"
#include "storage/ThreadPools.h"
#include "glog/logging.h"
#include "knowhere/cluster/cluster.h"
#include "knowhere/cluster/cluster_factory.h"
#include "knowhere/cluster/cluster_node.h"
#include "knowhere/comp/time_recorder.h"
#include "knowhere/config.h"
#include "knowhere/expected.h"
#include "log/Log.h"
#include "nlohmann/json.hpp"
#include "pb/schema.pb.h"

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

// Copy field-data byte payloads into buf up to the train-size budget,
// advancing offset and releasing each source as it is consumed. Shared by
// FetchDataFiles (V1) and FetchSegmentViaManifest (V3); returns bytes copied,
// stopping once the budget is reached.
static int64_t
CopyFieldDatasToBuf(uint8_t* buf,
                    const int64_t expected_train_size,
                    std::vector<FieldDataPtr>& field_datas,
                    int64_t& offset) {
    int64_t fetched = 0;
    for (auto& data : field_datas) {
        int64_t size =
            std::min(expected_train_size - offset, int64_t(data->Size()));
        if (size <= 0) {
            break;
        }
        fetched += size;
        milvus::fastmem::FastMemcpy(buf + offset, data->Data(), size);
        offset += size;
        data.reset();
    }
    return fetched;
}

template <typename T>
void
KmeansClustering::FetchDataFiles(uint8_t* buf,
                                 const int64_t expected_train_size,
                                 const int64_t expected_remote_file_size,
                                 const std::vector<std::string>& files,
                                 const int64_t dim,
                                 int64_t& offset) {
    // CacheRawDataToMemory mostly used as pull files from one segment
    // So we could assume memory is always enough for theses cases
    // But in clustering when we sample train data, first pre-allocate the large buffer(size controlled by config) for future knowhere usage
    // And we will have tmp memory usage at pulling stage, pull file(tmp memory) + memcpy to pre-allocated buffer, limit the batch here
    auto batch = size_t(DEFAULT_FIELD_MAX_MEMORY_LIMIT / FILE_SLICE_SIZE);
    int64_t fetched_file_size = 0;

    for (size_t i = 0; i < files.size(); i += batch) {
        size_t start = i;
        size_t end = std::min(files.size(), i + batch);
        std::vector<std::string> group_files(files.begin() + start,
                                             files.begin() + end);
        Config config;
        config[INSERT_FILES_KEY] = group_files;
        auto field_datas = file_manager_->CacheRawDataToMemory(config);
        fetched_file_size +=
            CopyFieldDatasToBuf(buf, expected_train_size, field_datas, offset);
        if (offset >= expected_train_size) {
            break;
        }
    }
    if (offset < expected_train_size &&
        !(fetched_file_size == expected_remote_file_size)) {
        ThrowInfo(ErrorCode::FileReadFailed,
                  "file size inconsistent, expected: {}, actual: {}",
                  expected_remote_file_size,
                  fetched_file_size);
    }
}

KmeansClustering::SampleRanges
KmeansClustering::PlanTrainingSamples(
    const std::vector<int64_t>& segment_ids,
    const std::map<int64_t, int64_t>& num_rows,
    int64_t train_rows,
    bool random_sample) {
    auto order = segment_ids;
    if (random_sample) {
        std::mt19937 rng(static_cast<unsigned int>(std::time(nullptr)));
        std::shuffle(order.begin(), order.end(), rng);
    }
    SampleRanges samples;
    int64_t offset = 0;
    for (const auto segment_id : order) {
        const auto rows =
            std::min(num_rows.at(segment_id), train_rows - offset);
        if (rows > 0) {
            samples.emplace(segment_id, SampleRange{rows, offset});
            offset += rows;
        }
        if (offset == train_rows) {
            break;
        }
    }
    return samples;
}

template <typename T>
void
KmeansClustering::ReadTrainingSamples(
    const SampleRanges& samples,
    const std::map<int64_t, std::vector<std::string>>& insert_files,
    const std::map<int64_t, int64_t>& num_rows,
    const std::map<int64_t, std::string>& manifest_paths,
    const Config& config,
    int64_t dim,
    uint8_t* destination) {
    const int64_t row_bytes = dim * sizeof(T);
    std::vector<SampleRanges::const_iterator> order;
    for (auto it = samples.begin(); it != samples.end(); ++it) {
        order.push_back(it);
    }
    std::sort(order.begin(), order.end(), [](auto a, auto b) {
        return a->second.offset < b->second.offset;
    });
    int64_t training_rows = 0;
    for (const auto it : order) {
        training_rows += it->second.rows;
    }
    constexpr int64_t kReadRounds = 4;
    const int64_t read_buffer_bytes = std::max<int64_t>(
        4LL << 20,
        std::min<int64_t>(DEFAULT_FIELD_MAX_MEMORY_LIMIT,
                          (training_rows * row_bytes) / kReadRounds));
    for (const auto it : order) {
        const auto& [segment_id, sample] = *it;
        const auto mit = manifest_paths.find(segment_id);
        if (mit != manifest_paths.end() && !mit->second.empty()) {
            const auto data_type = static_cast<DataType>(
                file_manager_context_.fieldDataMeta.field_schema.data_type());
            const auto element_type = static_cast<DataType>(
                file_manager_context_.fieldDataMeta.field_schema
                    .element_type());
            int64_t copied = 0;
            const int64_t expected = sample.rows * row_bytes;
            uint8_t* target = destination + sample.offset * row_bytes;
            storage::IterateFieldDataFromManifest(
                mit->second,
                file_manager_context_.loon_ffi_properties,
                file_manager_context_.fieldDataMeta,
                data_type,
                dim,
                element_type,
                std::nullopt,
                [&](FieldDataPtr field) {
                    const int64_t size = std::min(
                        expected - copied, static_cast<int64_t>(field->Size()));
                    if (size > 0) {
                        milvus::fastmem::FastMemcpy(
                            target + copied, field->Data(), size);
                        copied += size;
                    }
                    field.reset();
                },
                read_buffer_bytes,
                static_cast<size_t>(sample.rows),
                0);
            AssertInfo(copied == expected,
                       "Analyze vector sample size mismatch: expected {}, "
                       "actual {}",
                       expected,
                       copied);
            continue;
        }
        auto files = insert_files.at(segment_id);
        storage::SortBinlogPaths(files);
        int64_t dest_offset = sample.offset * row_bytes;
        const int64_t expected_bytes = sample.rows * row_bytes;
        FetchDataFiles<T>(destination,
                          dest_offset + expected_bytes,
                          expected_bytes,
                          files,
                          dim,
                          dest_offset);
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

std::vector<milvus::proto::clustering::ClusteringCentroidIdMappingStats>
KmeansClustering::CentroidIdMappingToPB(
    const uint32_t* centroid_id_mapping,
    const std::vector<int64_t>& segment_ids,
    const int64_t trained_segments_num,
    const std::map<int64_t, int64_t>& num_row_map,
    const int64_t num_clusters) {
    auto compute_num_in_centroid = [&](const uint32_t* centroid_id_mapping,
                                       uint64_t start,
                                       uint64_t end) -> std::vector<int64_t> {
        std::vector<int64_t> num_vectors(num_clusters, 0);
        for (uint64_t i = start; i < end; ++i) {
            num_vectors[centroid_id_mapping[i]]++;
        }
        return num_vectors;
    };
    std::vector<milvus::proto::clustering::ClusteringCentroidIdMappingStats>
        stats_arr;
    stats_arr.reserve(trained_segments_num);
    int64_t cur_offset = 0;
    for (auto i = 0; i < trained_segments_num; i++) {
        milvus::proto::clustering::ClusteringCentroidIdMappingStats stats;
        auto num_offset = num_row_map.at(segment_ids[i]);
        for (auto j = 0; j < num_offset; j++) {
            stats.add_centroid_id_mapping(centroid_id_mapping[cur_offset + j]);
        }
        auto num_vectors = compute_num_in_centroid(
            centroid_id_mapping, cur_offset, cur_offset + num_offset);
        for (uint64_t j = 0; j < num_clusters; j++) {
            stats.add_num_in_centroid(num_vectors[j]);
        }
        cur_offset += num_offset;
        stats_arr.emplace_back(std::move(stats));
    }
    return stats_arr;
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
    size_t avg_size =
        std::accumulate(
            num_in_each_centroid.begin(), num_in_each_centroid.end(), 0) /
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
KmeansClustering::StreamingAssignandUpload(
    knowhere::Cluster<knowhere::ClusterNode>& cluster_node,
    const milvus::proto::clustering::AnalyzeInfo& config,
    const milvus::proto::clustering::ClusteringCentroidsStats& centroid_stats,
    const std::vector<int64_t>& segment_ids,
    const std::map<int64_t, std::vector<std::string>>& insert_files,
    const std::map<int64_t, int64_t>& num_rows,
    const std::map<int64_t, std::string>& manifest_paths,
    const Config& base_config,
    const int64_t dim,
    const int64_t num_clusters,
    const SampleRanges& samples,
    const uint32_t* sample_mapping) {
    std::vector<folly::SemiFuture<folly::Unit>> upload_futures;
    auto drain_uploads = folly::makeGuard([&] {
        for (auto& fut : upload_futures) {
            if (fut.valid()) {
                std::move(fut).wait();
            }
        }
    });
    auto& upload_pool =
        milvus::ThreadPools::GetExecutor(milvus::ThreadPoolPriority::MIDDLE);
    auto submitResult = [&](const std::string& path, const auto& message) {
        std::string encoded;
        AssertInfo(message.SerializeToString(&encoded),
                   "Cannot serialize clustering result {}",
                   path);
        const int64_t size = static_cast<int64_t>(encoded.size());
        upload_futures.push_back(folly::via(
            &upload_pool,
            [manager = file_manager_->GetChunkManager(),
             path,
             data = std::move(encoded)]() mutable {
                manager->Write(
                    path,
                    reinterpret_cast<uint8_t*>(data.data()),
                    data.size());
            }));
        return size;
    };

    auto centroid_path =
        GetRemoteCentroidsObjectPrefix() + "/" + std::string(CENTROIDS_NAME);
    const auto centroid_bytes = submitResult(centroid_path, centroid_stats);
    std::unordered_map<std::string, int64_t> remote_paths_to_size;
    std::vector<int64_t> num_vectors_each_centroid(num_clusters, 0);
    auto publish = [&](int64_t segment_id, const auto& mapping) {
        for (int64_t j = 0; j < num_clusters; ++j) {
            num_vectors_each_centroid[j] += mapping.num_in_centroid(j);
        }
        auto path = GetRemoteCentroidIdMappingObjectPrefix(segment_id) + "/" +
                    std::string(OFFSET_MAPPING_NAME);
        remote_paths_to_size[path] = submitResult(path, mapping);
    };

    auto assign = [&](const T* vectors, int64_t rows, uint32_t* mapping) {
        auto dataset = GenDataset(rows, dim, vectors);
        dataset->SetIsOwner(false);
        auto result = cluster_node.Assign(*dataset);
        if (!result.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(result.error()),
                      fmt::format("failed to kmeans assign: {}: {}",
                                  KnowhereStatusString(result.error()),
                                  result.what()));
        }
        result.value()->SetIsOwner(true);
        const auto* ids =
            static_cast<const uint32_t*>(result.value()->GetTensor());
        std::copy_n(ids, rows, mapping);
    };

    const int64_t assign_buffer_bytes = std::max<int64_t>(
        4LL << 20, DEFAULT_FIELD_MAX_MEMORY_LIMIT / 4);
    const int64_t row_bytes = dim * sizeof(T);
    for (const auto segment_id : segment_ids) {
        const auto rows = num_rows.at(segment_id);
        std::vector<uint32_t> mapping(rows);
        int64_t prefix_rows = 0;
        if (sample_mapping != nullptr) {
            if (const auto it = samples.find(segment_id); it != samples.end()) {
                prefix_rows = it->second.rows;
                std::copy_n(sample_mapping + it->second.offset,
                            prefix_rows,
                            mapping.data());
            }
        }
        if (const auto remaining = rows - prefix_rows; remaining > 0) {
            const auto mit = manifest_paths.find(segment_id);
            if (mit != manifest_paths.end() && !mit->second.empty()) {
                const auto data_type = static_cast<DataType>(
                    file_manager_context_.fieldDataMeta.field_schema
                        .data_type());
                const auto element_type = static_cast<DataType>(
                    file_manager_context_.fieldDataMeta.field_schema
                        .element_type());
                int64_t offset = prefix_rows;
                int64_t assigned_rows = 0;
                storage::IterateFieldDataFromManifest(
                    mit->second,
                    file_manager_context_.loon_ffi_properties,
                    file_manager_context_.fieldDataMeta,
                    data_type,
                    dim,
                    element_type,
                    std::nullopt,
                    [&](FieldDataPtr field) {
                        const int64_t count = std::min(
                            remaining - assigned_rows,
                            static_cast<int64_t>(field->Size() / row_bytes));
                        if (count > 0) {
                            assign(reinterpret_cast<const T*>(field->Data()),
                                   count,
                                   mapping.data() + offset);
                            offset += count;
                            assigned_rows += count;
                        }
                        field.reset();
                    },
                    assign_buffer_bytes,
                    static_cast<size_t>(remaining),
                    static_cast<size_t>(prefix_rows));
                AssertInfo(assigned_rows == remaining,
                           "Analyze assign vector count mismatch: "
                           "expected {}, actual {}",
                           remaining,
                           assigned_rows);
            } else {
                auto files = insert_files.at(segment_id);
                storage::SortBinlogPaths(files);
                const auto batch_files = std::max<size_t>(
                    1, size_t(assign_buffer_bytes / FILE_SLICE_SIZE));
                int64_t skip_rows = prefix_rows;
                int64_t assigned_rows = 0;
                int64_t offset = prefix_rows;
                for (size_t i = 0; i < files.size(); i += batch_files) {
                    const size_t end =
                        std::min(files.size(), i + batch_files);
                    Config file_config;
                    file_config[INSERT_FILES_KEY] = std::vector<std::string>(
                        files.begin() + i, files.begin() + end);
                    auto field_datas =
                        file_manager_->CacheRawDataToMemory(file_config);
                    for (auto& data : field_datas) {
                        const int64_t total =
                            static_cast<int64_t>(data->Size() / row_bytes);
                        if (skip_rows >= total) {
                            skip_rows -= total;
                            data.reset();
                            continue;
                        }
                        const int64_t count = total - skip_rows;
                        const auto* ptr =
                            reinterpret_cast<const T*>(data->Data()) +
                            skip_rows * dim;
                        skip_rows = 0;
                        assign(ptr, count, mapping.data() + offset);
                        offset += count;
                        assigned_rows += count;
                        data.reset();
                    }
                }
                AssertInfo(assigned_rows == remaining,
                           "Analyze assign V1 vector count mismatch: "
                           "expected {}, actual {}",
                           remaining,
                           assigned_rows);
            }
        }

        auto mapping_stats = CentroidIdMappingToPB(
            mapping.data(), {segment_id}, 1, num_rows, num_clusters);
        publish(segment_id, mapping_stats.front());
    }
    auto upload_results = folly::collectAll(std::move(upload_futures)).get();
    drain_uploads.dismiss();
    for (const auto& res : upload_results) {
        if (res.hasException()) {
            res.exception().throw_exception();
        }
    }
    cluster_result_.centroid_path = std::move(centroid_path);
    cluster_result_.centroid_file_size = centroid_bytes;
    if (IsDataSkew<T>(config, dim, num_vectors_each_centroid)) {
        LOG_INFO(msg_header_ + "data skew! skip clustering");
        // skip clustering, nothing takes affect
        throw SegcoreError(ErrorCode::ClusterSkip,
                           "data skew! skip clustering");
    }
    LOG_INFO(msg_header_ + "upload cluster id mapping file done");
    cluster_result_.id_mappings = std::move(remote_paths_to_size);
    is_runned_ = true;
}

template <typename T>
void
KmeansClustering::Run(const milvus::proto::clustering::AnalyzeInfo& config) {
    std::map<int64_t, std::vector<std::string>> insert_files;
    for (const auto& pair : config.insert_files()) {
        std::vector<std::string> segment_files(
            pair.second.insert_files().begin(),
            pair.second.insert_files().end());
        insert_files[pair.first] = std::move(segment_files);
    }

    std::map<int64_t, std::string> manifest_paths(
        config.manifest_paths().begin(), config.manifest_paths().end());

    // Prepared once, mirroring indexbuilder's get_config(). SEGMENT_MANIFEST_KEY
    // is stamped per manifest segment when reading ranges. element_type is
    // DataType::NONE for FloatVector; the manifest reader only consults it for
    // array/vector-array types, so NONE is correct here.
    Config base_config;
    base_config[STORAGE_VERSION_KEY] = int64_t(STORAGE_V3);
    base_config[DATA_TYPE_KEY] =
        static_cast<DataType>(config.field_schema().data_type());
    base_config[ELEMENT_TYPE_KEY] =
        static_cast<DataType>(config.field_schema().element_type());
    base_config[DIM_KEY] = config.dim();

    std::map<int64_t, int64_t> num_rows(config.num_rows().begin(),
                                        config.num_rows().end());
    auto num_clusters = config.num_clusters();
    AssertInfo(num_clusters > 0, "num clusters must larger than 0");
    auto train_size = config.train_size();
    AssertInfo(train_size > 0, "train size must larger than 0");
    auto dim = config.dim();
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

    size_t data_num = 0;
    std::vector<int64_t> segment_ids;
    for (auto& [segment_id, num_row_each_segment] : num_rows) {
        data_num += num_row_each_segment;
        segment_ids.emplace_back(segment_id);
        AssertInfo(insert_files.find(segment_id) != insert_files.end() ||
                       manifest_paths.find(segment_id) != manifest_paths.end(),
                   "segment id {} has neither insert files nor manifest",
                   segment_id);
    }
    size_t data_size = data_num * dim * sizeof(T);
    size_t train_num = train_size / sizeof(T) / dim;
    bool random_sample = true;
    // make train num equal to data num
    if (train_num >= data_num) {
        train_num = data_num;
        random_sample =
            false;  // all data are used for training, no need to random sampling
    }
    if (train_num < num_clusters) {
        LOG_WARN(msg_header_ +
                     "kmeans train num: {} less than num_clusters: {}, skip "
                     "clustering",
                 train_num,
                 num_clusters);
        throw SegcoreError(ErrorCode::ClusterSkip,
                           "sample data num less than num clusters");
    }

    size_t train_size_final = train_num * dim * sizeof(T);
    knowhere::TimeRecorder rc(msg_header_ + "kmeans clustering",
                              2 /* log level: info */);
    // if data_num larger than max_train_size, we need to sample to make train data fits in memory
    // otherwise just load all the data for kmeans training
    LOG_INFO(msg_header_ + "pull and sample {}GB data out of {}GB data",
             train_size_final / 1024.0 / 1024.0 / 1024.0,
             data_size / 1024.0 / 1024.0 / 1024.0);
    auto buf = std::make_unique<uint8_t[]>(train_size_final);
    auto samples =
        PlanTrainingSamples(segment_ids, num_rows, train_num, random_sample);
    ReadTrainingSamples<T>(samples,
                           insert_files,
                           num_rows,
                           manifest_paths,
                           base_config,
                           dim,
                           buf.get());
    rc.RecordSection("sample done");

    auto dataset = GenDataset(train_num, dim, buf.get());
    dataset->SetIsOwner(false);

    LOG_INFO(msg_header_ + "train data num: {}, dim: {}, num_clusters: {}",
             train_num,
             dim,
             num_clusters);
    knowhere::Json train_conf;
    train_conf[NUM_CLUSTERS] = num_clusters;
    // inside knowhere, we will record each kmeans iteration duration
    // return id mapping
    auto res = cluster_node.Train(*dataset, train_conf);
    if (!res.has_value()) {
        ThrowInfo(KnowhereStatusToErrorCode(res.error()),
                  fmt::format("failed to kmeans train: {}: {}",
                              KnowhereStatusString(res.error()),
                              res.what()));
    }
    res.value()->SetIsOwner(true);
    rc.RecordSection("clustering train done");
    dataset.reset();
    buf.reset();

    auto centroid_id_mapping =
        reinterpret_cast<const uint32_t*>(res.value()->GetTensor());

    auto centroids_res = cluster_node.GetCentroids();
    if (!centroids_res.has_value()) {
        ThrowInfo(KnowhereStatusToErrorCode(centroids_res.error()),
                  fmt::format("failed to get centroids: {}: {}",
                              KnowhereStatusString(centroids_res.error()),
                              centroids_res.what()));
    }
    // centroids owned by cluster_node
    centroids_res.value()->SetIsOwner(false);
    auto centroids =
        reinterpret_cast<const T*>(centroids_res.value()->GetTensor());

    auto centroid_stats = CentroidsToPB<T>(centroids, num_clusters, dim);
    // upload
    StreamingAssignandUpload<T>(cluster_node,
                                config,
                                centroid_stats,
                                segment_ids,
                                insert_files,
                                num_rows,
                                manifest_paths,
                                base_config,
                                dim,
                                num_clusters,
                                samples,
                                centroid_id_mapping);
    rc.RecordSection("clustering result upload done");
    rc.ElapseFromBegin("clustering done");
}

template void
KmeansClustering::ReadTrainingSamples<float>(
    const SampleRanges& samples,
    const std::map<int64_t, std::vector<std::string>>& insert_files,
    const std::map<int64_t, int64_t>& num_rows,
    const std::map<int64_t, std::string>& manifest_paths,
    const Config& config,
    int64_t dim,
    uint8_t* destination);

template void
KmeansClustering::StreamingAssignandUpload<float>(
    knowhere::Cluster<knowhere::ClusterNode>& cluster_node,
    const milvus::proto::clustering::AnalyzeInfo& config,
    const milvus::proto::clustering::ClusteringCentroidsStats& centroid_stats,
    const std::vector<int64_t>& segment_ids,
    const std::map<int64_t, std::vector<std::string>>& insert_files,
    const std::map<int64_t, int64_t>& num_rows,
    const std::map<int64_t, std::string>& manifest_paths,
    const Config& base_config,
    const int64_t dim,
    const int64_t num_clusters,
    const SampleRanges& samples,
    const uint32_t* sample_mapping);

template void
KmeansClustering::FetchDataFiles<float>(uint8_t* buf,
                                        const int64_t expected_train_size,
                                        const int64_t expected_remote_file_size,
                                        const std::vector<std::string>& files,
                                        const int64_t dim,
                                        int64_t& offset);

template void
KmeansClustering::Run<float>(
    const milvus::proto::clustering::AnalyzeInfo& config);

template milvus::proto::clustering::ClusteringCentroidsStats
KmeansClustering::CentroidsToPB<float>(const float* centroids,
                                       const int64_t num_clusters,
                                       const int64_t dim);
template bool
KmeansClustering::IsDataSkew<float>(
    const milvus::proto::clustering::AnalyzeInfo& config,
    const int64_t dim,
    std::vector<int64_t>& num_in_each_centroid);

}  // namespace milvus::clustering
