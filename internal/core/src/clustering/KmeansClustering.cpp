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
#include "clustering/TrainingSample.h"
#include "clustering/file_utils.h"
#include <cctype>
#include <cmath>
#include <fstream>
#include <istream>
#include <limits>
#include <optional>
#include <sstream>
#include "common/Common.h"
#include "common/Consts.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "fmt/core.h"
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
#include "storage/Util.h"

namespace milvus::clustering {

KmeansClustering::KmeansClustering(
    const storage::FileManagerContext& file_manager_context)
    : context_(file_manager_context) {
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
    }
    if (!(fetched_file_size == expected_remote_file_size)) {
        ThrowInfo(ErrorCode::FileReadFailed,
                  "file size inconsistent, expected: {}, actual: {}",
                  expected_remote_file_size,
                  fetched_file_size);
    }
}

template <typename T>
void
KmeansClustering::FetchSegmentViaManifest(
    uint8_t* buf,
    const int64_t expected_train_size,
    const int64_t expected_remote_file_size,
    const std::string& manifest_path,
    const Config& base_config,
    int64_t& offset) {
    // base_config already carries STORAGE_VERSION/DATA_TYPE/ELEMENT_TYPE/DIM
    // (built once in Run, mirroring index_c.cpp get_config). Only the manifest
    // varies per segment.
    Config config = base_config;
    config[SEGMENT_MANIFEST_KEY] = manifest_path;
    auto field_datas = file_manager_->CacheRawDataToMemory(config);
    int64_t fetched =
        CopyFieldDatasToBuf(buf, expected_train_size, field_datas, offset);
    if (!(fetched == expected_remote_file_size)) {
        ThrowInfo(ErrorCode::FileReadFailed,
                  "file size inconsistent, expected: {}, actual: {}",
                  expected_remote_file_size,
                  fetched);
    }
}

template <typename T>
void
KmeansClustering::SampleTrainData(
    const std::vector<int64_t>& segment_ids,
    const std::map<int64_t, std::vector<std::string>>& segment_file_paths,
    const std::map<int64_t, int64_t>& segment_num_rows,
    const std::map<int64_t, std::string>& manifest_paths,
    const Config& base_config,
    const int64_t expected_train_size,
    const int64_t dim,
    const bool random_sample,
    uint8_t* buf) {
    int64_t offset = 0;

    // One segment-level sampling loop covers both cases:
    //   random_sample == false -> read every segment fully, in declaration
    //     order, so the training id-mapping maps back to segments in order
    //     (Run sets trained_segments_num = all; no re-read in the assign stage).
    //   random_sample == true  -> shuffle segments and read whole segments
    //     until the train-size budget is hit (the last one is truncated). The
    //     training id-mapping is discarded (trained_segments_num = 0) and
    //     StreamingAssignandUpload re-reads every segment to assign.
    // Per segment, a V3 segment (non-empty manifest) is read via
    // FetchSegmentViaManifest, a V1 segment via FetchDataFiles. `expected` is
    // min(full_segment, remaining_budget) so the size assert inside those
    // readers holds for BOTH a whole read and a truncated last read, and still
    // fires on an empty/short read (fetched = 0 != expected).
    std::vector<int64_t> order(segment_ids.begin(), segment_ids.end());
    if (random_sample) {
        std::mt19937 rng(static_cast<unsigned int>(std::time(nullptr)));
        std::shuffle(order.begin(), order.end(), rng);
    }

    for (auto cur_segment_id : order) {
        if (offset >= expected_train_size) {
            break;
        }
        int64_t full = segment_num_rows.at(cur_segment_id) * dim * sizeof(T);
        int64_t expected = std::min(full, expected_train_size - offset);

        auto mit = manifest_paths.find(cur_segment_id);
        if (mit != manifest_paths.end() && !mit->second.empty()) {
            FetchSegmentViaManifest<T>(buf,
                                       expected_train_size,
                                       expected,
                                       mit->second,
                                       base_config,
                                       offset);
            continue;
        }
        std::vector<std::string> files = segment_file_paths.at(cur_segment_id);
        std::sort(files.begin(),
                  files.end(),
                  [](const std::string& a, const std::string& b) {
                      return std::stol(a.substr(a.find_last_of("/") + 1)) <
                             std::stol(b.substr(b.find_last_of("/") + 1));
                  });
        FetchDataFiles<T>(
            buf, expected_train_size, expected, files, dim, offset);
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
    const std::vector<
        milvus::proto::clustering::ClusteringCentroidIdMappingStats>&
        id_mapping_stats,
    const std::vector<int64_t>& segment_ids,
    const std::map<int64_t, std::vector<std::string>>& insert_files,
    const std::map<int64_t, int64_t>& num_rows,
    const std::map<int64_t, std::string>& manifest_paths,
    const Config& base_config,
    const int64_t dim,
    const int64_t trained_segments_num,
    const int64_t num_clusters) {
    auto byte_size = centroid_stats.ByteSizeLong();
    std::unique_ptr<uint8_t[]> data = std::make_unique<uint8_t[]>(byte_size);
    centroid_stats.SerializeToArray(data.get(), byte_size);
    std::unordered_map<std::string, int64_t> remote_paths_to_size;
    LOG_INFO(msg_header_ + "start upload cluster centroids file");
    auto centroid_remote_path =
        GetRemoteCentroidsObjectPrefix() + "/" + std::string(CENTROIDS_NAME);
    AddClusteringResultFiles(file_manager_->GetChunkManager().get(),
                             data.get(),
                             byte_size,
                             centroid_remote_path,
                             remote_paths_to_size);
    cluster_result_.centroid_path = std::move(centroid_remote_path);
    cluster_result_.centroid_file_size =
        remote_paths_to_size.at(cluster_result_.centroid_path);
    remote_paths_to_size.clear();
    LOG_INFO(msg_header_ + "upload cluster centroids file done");

    LOG_INFO(msg_header_ + "start upload cluster id mapping file");
    std::vector<int64_t> num_vectors_each_centroid(num_clusters, 0);

    auto serializeIdMappingAndUpload = [&](const int64_t segment_id,
                                           const milvus::proto::clustering::
                                               ClusteringCentroidIdMappingStats&
                                                   id_mapping_pb) {
        auto byte_size = id_mapping_pb.ByteSizeLong();
        std::unique_ptr<uint8_t[]> data =
            std::make_unique<uint8_t[]>(byte_size);
        id_mapping_pb.SerializeToArray(data.get(), byte_size);
        AddClusteringResultFiles(
            file_manager_->GetChunkManager().get(),
            data.get(),
            byte_size,
            GetRemoteCentroidIdMappingObjectPrefix(segment_id) + "/" +
                std::string(OFFSET_MAPPING_NAME),
            remote_paths_to_size);
        LOG_INFO(
            msg_header_ +
                "upload segment {} cluster id mapping file with size {} B done",
            segment_id,
            byte_size);
    };

    for (size_t i = 0; i < segment_ids.size(); i++) {
        int64_t segment_id = segment_ids[i];
        // id mapping has been computed, just upload to remote
        if (i < trained_segments_num) {
            serializeIdMappingAndUpload(segment_id, id_mapping_stats[i]);
            for (int64_t j = 0; j < num_clusters; ++j) {
                num_vectors_each_centroid[j] +=
                    id_mapping_stats[i].num_in_centroid(j);
            }
        } else {  // streaming download raw data, assign id mapping, then upload
            int64_t num_row = num_rows.at(segment_id);
            std::unique_ptr<T[]> buf = std::make_unique<T[]>(num_row * dim);
            int64_t offset = 0;
            int64_t expected = num_row * dim * sizeof(T);
            auto mit = manifest_paths.find(segment_id);
            if (mit != manifest_paths.end() && !mit->second.empty()) {
                FetchSegmentViaManifest<T>(
                    reinterpret_cast<uint8_t*>(buf.get()),
                    INT64_MAX,
                    expected,
                    mit->second,
                    base_config,
                    offset);
            } else {
                FetchDataFiles<T>(reinterpret_cast<uint8_t*>(buf.get()),
                                  INT64_MAX,
                                  expected,
                                  insert_files.at(segment_id),
                                  dim,
                                  offset);
            }
            auto dataset = GenDataset(num_row, dim, buf.release());
            dataset->SetIsOwner(true);
            auto res = cluster_node.Assign(*dataset);
            if (!res.has_value()) {
                ThrowInfo(KnowhereStatusToErrorCode(res.error()),
                          fmt::format("failed to kmeans assign: {}: {}",
                                      KnowhereStatusString(res.error()),
                                      res.what()));
            }
            res.value()->SetIsOwner(true);
            auto id_mapping =
                reinterpret_cast<const uint32_t*>(res.value()->GetTensor());

            auto id_mapping_pb = CentroidIdMappingToPB(
                id_mapping, {segment_id}, 1, num_rows, num_clusters)[0];
            for (int64_t j = 0; j < num_clusters; ++j) {
                num_vectors_each_centroid[j] +=
                    id_mapping_pb.num_in_centroid(j);
            }
            serializeIdMappingAndUpload(segment_id, id_mapping_pb);
        }
    }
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
    // is stamped per segment by FetchSegmentViaManifest, because analyze is
    // multi-segment while an index build job covers a single segment.
    // element_type is DataType::NONE for FloatVector; the manifest reader only
    // consults it for array/vector-array types, so NONE is correct here.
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
    size_t trained_segments_num = 0;

    size_t data_size = data_num * dim * sizeof(T);
    size_t train_num = train_size / sizeof(T) / dim;
    bool random_sample = true;
    // make train num equal to data num
    if (train_num >= data_num) {
        train_num = data_num;
        random_sample =
            false;  // all data are used for training, no need to random sampling
        trained_segments_num = segment_ids.size();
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
    SampleTrainData<T>(segment_ids,
                       insert_files,
                       num_rows,
                       manifest_paths,
                       base_config,
                       train_size_final,
                       dim,
                       random_sample,
                       buf.get());
    rc.RecordSection("sample done");

    auto dataset = GenDataset(train_num, dim, buf.release());
    dataset->SetIsOwner(true);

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
    dataset.reset();  // release train data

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
    auto id_mapping_stats = CentroidIdMappingToPB(centroid_id_mapping,
                                                  segment_ids,
                                                  trained_segments_num,
                                                  num_rows,
                                                  num_clusters);
    // upload
    StreamingAssignandUpload<T>(cluster_node,
                                config,
                                centroid_stats,
                                id_mapping_stats,
                                segment_ids,
                                insert_files,
                                num_rows,
                                manifest_paths,
                                base_config,
                                dim,
                                trained_segments_num,
                                num_clusters);
    rc.RecordSection("clustering result upload done");
    rc.ElapseFromBegin("clustering done");
}

template void
KmeansClustering::StreamingAssignandUpload<float>(
    knowhere::Cluster<knowhere::ClusterNode>& cluster_node,
    const milvus::proto::clustering::AnalyzeInfo& config,
    const milvus::proto::clustering::ClusteringCentroidsStats& centroid_stats,
    const std::vector<
        milvus::proto::clustering::ClusteringCentroidIdMappingStats>&
        id_mapping_stats,
    const std::vector<int64_t>& segment_ids,
    const std::map<int64_t, std::vector<std::string>>& insert_files,
    const std::map<int64_t, int64_t>& num_rows,
    const std::map<int64_t, std::string>& manifest_paths,
    const Config& base_config,
    const int64_t dim,
    const int64_t trained_segments_num,
    const int64_t num_clusters);

template void
KmeansClustering::FetchDataFiles<float>(uint8_t* buf,
                                        const int64_t expected_train_size,
                                        const int64_t expected_remote_file_size,
                                        const std::vector<std::string>& files,
                                        const int64_t dim,
                                        int64_t& offset);

template void
KmeansClustering::FetchSegmentViaManifest<float>(
    uint8_t* buf,
    const int64_t expected_train_size,
    const int64_t expected_remote_file_size,
    const std::string& manifest_path,
    const Config& base_config,
    int64_t& offset);

template void
KmeansClustering::SampleTrainData<float>(
    const std::vector<int64_t>& segment_ids,
    const std::map<int64_t, std::vector<std::string>>& segment_file_paths,
    const std::map<int64_t, int64_t>& segment_num_rows,
    const std::map<int64_t, std::string>& manifest_paths,
    const Config& base_config,
    const int64_t expected_train_size,
    const int64_t dim,
    const bool random_sample,
    uint8_t* buf);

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

namespace {
bool
IsCosineMetricName(const std::string& metric) {
    if (metric.size() != 6) {
        return false;
    }
    std::string upper = metric;
    for (char& ch : upper) {
        ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
    }
    return upper == "COSINE";
}

std::optional<uint64_t>
ReadCgroupUint64File(const char* path) {
    std::ifstream f(path);
    if (!f.is_open()) {
        return std::nullopt;
    }
    std::string token;
    if (!(f >> token) || token.empty() || token == "max") {
        return std::nullopt;
    }
    size_t pos = 0;
    try {
        const uint64_t v = std::stoull(token, &pos, 10);
        if (pos == token.size()) {
            return v;
        }
    } catch (...) {
    }
    return std::nullopt;
}

uint64_t
QueryHostAvailableMemoryBytes() {
    std::ifstream meminfo("/proc/meminfo");
    const uint64_t host_avail = ParseProcMeminfoAvailableBytes(meminfo);
    return IntersectHostAndCgroupAvailableBytes(
        host_avail,
        ReadCgroupUint64File("/sys/fs/cgroup/memory.max"),
        ReadCgroupUint64File("/sys/fs/cgroup/memory.current"),
        ReadCgroupUint64File("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
        ReadCgroupUint64File("/sys/fs/cgroup/memory/memory.usage_in_bytes"));
}
}  // namespace

uint64_t
ParseProcMeminfoAvailableBytes(std::istream& meminfo) {
    std::string line;
    while (std::getline(meminfo, line)) {
        std::istringstream iss(line);
        std::string key;
        uint64_t kb = 0;
        if ((iss >> key >> kb) && key == "MemAvailable:") {
            return kb <= (std::numeric_limits<uint64_t>::max() / 1024ULL)
                       ? (kb * 1024ULL)
                       : std::numeric_limits<uint64_t>::max();
        }
    }
    return 0;
}

uint64_t
IntersectHostAndCgroupAvailableBytes(uint64_t host_avail_bytes,
                                     std::optional<uint64_t> cgroup_v2_max,
                                     std::optional<uint64_t> cgroup_v2_current,
                                     std::optional<uint64_t> cgroup_v1_limit,
                                     std::optional<uint64_t> cgroup_v1_usage) {
    constexpr uint64_t kCgroupUnlimitedThreshold = 1ULL << 62;
    uint64_t avail = host_avail_bytes;
    const auto apply_cgroup = [&](std::optional<uint64_t> limit,
                                  std::optional<uint64_t> usage) {
        if (!limit.has_value() || *limit == 0 ||
            *limit >= kCgroupUnlimitedThreshold) {
            return;
        }
        const uint64_t used = usage.value_or(0ULL);
        const uint64_t cg_avail = (used < *limit) ? (*limit - used) : 1ULL;
        avail = (avail > 0) ? std::min(avail, cg_avail) : cg_avail;
    };
    apply_cgroup(cgroup_v2_max, cgroup_v2_current);
    apply_cgroup(cgroup_v1_limit, cgroup_v1_usage);
    return avail;
}

AnalyzeMemoryBudgetPlan
ComputeAnalyzeMemoryBudget(uint64_t mem_budget_bytes,
                           int64_t dim,
                           size_t elem_bytes,
                           int64_t requested_clusters,
                           int64_t desired_samples) {
    requested_clusters = std::max<int64_t>(1, requested_clusters);
    desired_samples = std::max<int64_t>(1, desired_samples);
    if (mem_budget_bytes == 0 || dim <= 0) {
        return {0, requested_clusters, desired_samples};
    }
    // 85% usable workspace without uint64_t multiplication overflow.
    const uint64_t usable_budget_bytes =
        std::max<uint64_t>(1ULL,
                           (mem_budget_bytes / 100ULL) * 85ULL +
                               ((mem_budget_bytes % 100ULL) * 85ULL) / 100ULL);
    // Knowhere FaissKmeansClusterNode::Train simultaneously holds up to 3 FP32 centroid
    // buffers (`clustering.centroids`, `assign_index`, `best_centroids`).
    const uint64_t per_centroid_bytes =
        3ULL * static_cast<uint64_t>(dim) * sizeof(float);
    int64_t capped_clusters = requested_clusters;
    if (per_centroid_bytes > 0) {
        const uint64_t max_k_u64 = std::max<uint64_t>(
            1ULL, (usable_budget_bytes / 2ULL) / per_centroid_bytes);
        const int64_t k_cap =
            max_k_u64 >
                    static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
                ? std::numeric_limits<int64_t>::max()
                : static_cast<int64_t>(max_k_u64);
        capped_clusters =
            std::max<int64_t>(1, std::min<int64_t>(requested_clusters, k_cap));
    }
    const uint64_t k_u64 = static_cast<uint64_t>(capped_clusters);
    const uint64_t centroid_workspace_bytes =
        (per_centroid_bytes > 0 &&
         k_u64 > std::numeric_limits<uint64_t>::max() / per_centroid_bytes)
            ? std::numeric_limits<uint64_t>::max()
            : (k_u64 * per_centroid_bytes);
    const uint64_t sample_budget_bytes =
        (usable_budget_bytes > centroid_workspace_bytes)
            ? (usable_budget_bytes - centroid_workspace_bytes)
            : 1ULL;
    const uint64_t live_row_bytes =
        static_cast<uint64_t>(dim) *
            (static_cast<uint64_t>(elem_bytes) + sizeof(float)) +
        2ULL * sizeof(uint32_t);
    const uint64_t mem_cap_u64 = std::max<uint64_t>(
        1ULL, sample_budget_bytes / std::max<uint64_t>(1ULL, live_row_bytes));
    const int64_t mem_cap_rows =
        mem_cap_u64 > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
            ? std::numeric_limits<int64_t>::max()
            : static_cast<int64_t>(mem_cap_u64);
    const int64_t capped_samples =
        std::max<int64_t>(1, std::min<int64_t>(desired_samples, mem_cap_rows));
    return {usable_budget_bytes, capped_clusters, capped_samples};
}

void
KmeansClustering::CheckInitCanceled(
    const folly::CancellationToken& canceled) const {
    if (canceled.isCancellationRequested()) {
        ThrowInfo(FollyCancel, "Analyze canceled");
    }
}

void
KmeansClustering::PrepareInitInputs(
    const milvus::proto::clustering::AnalyzeInfo& info,
    const folly::CancellationToken& canceled) {
    init_inputs_.clear();
    int64_t total_rows = 0;
    for (const auto& [id, rows] : info.num_rows()) {
        CheckInitCanceled(canceled);
        if (id <= 0 || rows < 0 || rows > INT64_MAX - total_rows) {
            ThrowInfo(DataFormatBroken, "invalid Analyze segment row count");
        }
        if (!init_inputs_.emplace(id, InitSegmentInput{rows}).second) {
            ThrowInfo(DataFormatBroken,
                      "duplicate Analyze segment row count for {}",
                      id);
        }
        total_rows += rows;
    }
    auto claim = [&](int64_t id,
                     InitSegmentInput::Source source) -> InitSegmentInput& {
        CheckInitCanceled(canceled);
        const auto found = init_inputs_.find(id);
        if (found == init_inputs_.end() ||
            found->second.source != InitSegmentInput::Source::Missing) {
            ThrowInfo(DataFormatBroken,
                      "orphan or duplicate Analyze source for segment {}",
                      id);
        }
        found->second.source = source;
        return found->second;
    };
    for (const auto& [id, files] : info.insert_files()) {
        auto& input = claim(id, InitSegmentInput::Source::Binlog);
        input.paths.assign(files.insert_files().begin(),
                           files.insert_files().end());
    }
    for (const auto& [id, files] : info.packed_insert_files()) {
        auto& input = claim(id, InitSegmentInput::Source::Packed);
        input.paths.assign(files.insert_files().begin(),
                           files.insert_files().end());
    }
    for (const auto& [id, path] : info.manifest_paths()) {
        auto& input = claim(id, InitSegmentInput::Source::Manifest);
        input.manifest = path;
    }
    for (const auto& [id, input] : init_inputs_) {
        if (input.source == InitSegmentInput::Source::Missing ||
            (input.source == InitSegmentInput::Source::Manifest
                 ? input.manifest.empty()
                 : input.rows > 0 && input.paths.empty())) {
            ThrowInfo(
                DataFormatBroken, "missing Analyze source for segment {}", id);
        }
    }
    if (init_inputs_.empty()) {
        ThrowInfo(DataFormatBroken, "Analyze has no input segments");
    }
}

void
KmeansClustering::VisitInitSegment(
    const milvus::proto::clustering::AnalyzeInfo& info,
    int64_t segment_id,
    const folly::CancellationToken& canceled,
    const std::function<void(const FieldDataPtr&)>& consume) {
    CheckInitCanceled(canceled);
    int64_t seen = 0;
    const auto& input = init_inputs_.at(segment_id);
    const auto expected = input.rows;
    const bool allow_nullable = info.field_schema().nullable();
    auto visitor = [&](FieldDataPtr data) {
        CheckInitCanceled(canceled);
        if (!data || (!allow_nullable && data->IsNullable()) ||
            data->get_data_type() !=
                static_cast<DataType>(info.field_schema().data_type()) ||
            data->get_dim() != info.dim() ||
            data->get_num_rows() > expected - seen) {
            ThrowInfo(DataFormatBroken, "invalid Analyze source row batch");
        }
        seen += data->get_num_rows();
        consume(data);
    };
    AssertInfo(input.source == InitSegmentInput::Source::Binlog,
               "VisitInitSegment expects raw binlog source");
    auto paths = input.paths;
    storage::SortByPath(paths);
    for (const auto& path : paths) {
        CheckInitCanceled(canceled);
        Config read;
        read[INSERT_FILES_KEY] = std::vector<std::string>{path};
        auto data = file_manager_->CacheRawDataToMemory(read);
        for (auto& field : data) {
            visitor(std::move(field));
        }
    }
    if (seen != expected) {
        ThrowInfo(DataFormatBroken,
                  "Analyze segment {} has {} rows, expected {}",
                  segment_id,
                  seen,
                  expected);
    }
}

void
KmeansClustering::RunClusterStatsInit(
    const milvus::proto::clustering::AnalyzeInfo& info,
    folly::CancellationToken canceled) {
    init_num_centroids_ = 0;
    init_dim_ = 0;
    init_centroids_fp32_.clear();
    init_group_offsets_.clear();
    CheckInitCanceled(canceled);
    if (info.dim() <= 0 || info.dim() > INT32_MAX || info.num_clusters() <= 0 ||
        info.num_clusters() > INT32_MAX || info.cluster_type().empty() ||
        info.max_normal_groups() <= 0) {
        ThrowInfo(DataFormatBroken, "invalid Analyze shape or cluster backend");
    }
    const auto dtype = static_cast<DataType>(info.field_schema().data_type());
    if (dtype != DataType::VECTOR_FLOAT && dtype != DataType::VECTOR_FLOAT16 &&
        dtype != DataType::VECTOR_BFLOAT16) {
        ThrowInfo(Unsupported, "unsupported Analyze vector type");
    }
    PrepareInitInputs(info, canceled);
    switch (dtype) {
        case DataType::VECTOR_FLOAT:
            RunClusterStatsInitTyped<float>(info, canceled);
            break;
        case DataType::VECTOR_FLOAT16:
            RunClusterStatsInitTyped<knowhere::fp16>(info, canceled);
            break;
        case DataType::VECTOR_BFLOAT16:
            RunClusterStatsInitTyped<knowhere::bf16>(info, canceled);
            break;
        default:
            ThrowInfo(Unsupported, "unsupported Analyze vector type");
    }
}

template <typename T>
void
KmeansClustering::RunClusterStatsInitTyped(
    const milvus::proto::clustering::AnalyzeInfo& info,
    const folly::CancellationToken& canceled) {
    const auto dim = info.dim();
    init_dim_ = dim;
    constexpr int64_t batch_rows = kAnalyzeBatchRows;
    auto created =
        knowhere::ClusterFactory::Instance().Create<T>(info.cluster_type());
    if (!created.has_value()) {
        const auto code =
            created.error() == knowhere::Status::invalid_cluster_error
                ? Unsupported
                : KnowhereStatusToErrorCode(created.error());
        ThrowInfo(code, "cannot create Analyze cluster: {}", created.what());
    }
    auto node = std::move(created.value());
    knowhere::Json params;
    for (const auto& [key, value] : info.cluster_params()) {
        params[key] = value;
    }

    int64_t rows = 0;
    for (const auto& [id, input] : init_inputs_) {
        rows += input.rows;
    }
    if (rows == 0) {
        return;
    }
    const int64_t requested_clusters =
        std::min<int64_t>(info.num_clusters(), rows);
    const double sample_ratio =
        info.train_sample_ratio() > 0.0 ? info.train_sample_ratio() : 0.10;
    int64_t samples =
        TrainingSampleRows(rows, requested_clusters, sample_ratio);

    // Enforce 80% free-memory cap across ALL simultaneously live training allocations:
    // - Milvus `training` buffer: dim * sizeof(T)
    // - Knowhere `DecodeWorkingVectors` internal FP32 buffer: dim * sizeof(float)
    // - Knowhere per-row assignment ID arrays (`ids` + `best_ids`): 2 * sizeof(uint32_t)
    // - Knowhere live centroid matrices (`centroids`, `assign_index`, `best_centroids`): 3 * k * dim * sizeof(float)
    // Plus reserve 15% workspace margin for batch scratch.
    uint64_t mem_budget_bytes = 0;
    if (info.train_size() > 0) {
        mem_budget_bytes = static_cast<uint64_t>(info.train_size());
    } else {
        const uint64_t host_avail = QueryHostAvailableMemoryBytes();
        if (host_avail > 0) {
            mem_budget_bytes =
                std::max<uint64_t>(1ULL,
                                   (host_avail / 5ULL) * 4ULL +
                                       ((host_avail % 5ULL) * 4ULL) / 5ULL);
        }
    }
    const auto budget_plan = ComputeAnalyzeMemoryBudget(
        mem_budget_bytes, dim, sizeof(T), requested_clusters, samples);
    const int64_t effective_requested_clusters = budget_plan.max_clusters;
    samples = budget_plan.max_samples;

    if (static_cast<uint64_t>(samples) >
        std::vector<T>().max_size() / static_cast<uint64_t>(dim)) {
        ThrowInfo(DataFormatBroken,
                  "Analyze sample shape exceeds addressable vector size");
    }
    std::vector<T> training(static_cast<size_t>(samples * dim));
    std::mt19937_64 rng(0);
    auto seed = params.find("random_state");
    if (seed != params.end()) {
        try {
            rng.seed(std::stoull(seed->get<std::string>()));
        } catch (const std::exception&) {
            ThrowInfo(DataFormatBroken, "invalid frozen Analyze random seed");
        }
    }
    std::vector<TrainingSegment> segments;
    segments.reserve(init_inputs_.size());
    for (const auto& [id, input] : init_inputs_) {
        TrainingSegment source{id, input.rows, {}, input.manifest};
        if (input.source == InitSegmentInput::Source::Packed) {
            source.packed_files = input.paths;
            storage::SortBinlogPaths(source.packed_files);
        }
        segments.push_back(std::move(source));
    }

    const auto dtype = static_cast<DataType>(info.field_schema().data_type());
    const int64_t row_bytes = GetDataTypeSize(dtype, static_cast<int>(dim));
    const auto io = ReadTrainingBlocks(
        context_,
        info.field_schema().fieldid(),
        dtype,
        static_cast<int>(dim),
        info.field_schema().nullable(),
        segments,
        samples,
        rng,
        reinterpret_cast<uint8_t*>(training.data()),
        [&] { CheckInitCanceled(canceled); },
        [&](int64_t id, const TrainingBatchVisitor& consume) {
            VisitInitSegment(info, id, canceled, [&](const FieldDataPtr& data) {
                const int64_t logical_n = data->get_num_rows();
                const auto* raw = static_cast<const uint8_t*>(data->Data());
                if (!data->IsNullable()) {
                    consume(logical_n, [&](int64_t r) -> const uint8_t* {
                        return raw + r * row_bytes;
                    });
                    return;
                }
                std::vector<int64_t> logical_to_phys(logical_n, -1);
                int64_t phys_cursor = 0;
                for (int64_t r = 0; r < logical_n; ++r) {
                    if (data->is_valid(r)) {
                        logical_to_phys[r] = phys_cursor++;
                    }
                }
                consume(logical_n, [&](int64_t r) -> const uint8_t* {
                    const int64_t p = logical_to_phys[r];
                    return p < 0 ? nullptr : (raw + p * row_bytes);
                });
            });
        });

    // Enforce std::isfinite across ALL metrics (L2 / IP / COSINE) and skip COSINE exact-zero vectors.
    const bool is_cosine = IsCosineMetricName(info.metric_type());
    int64_t valid_samples = io.valid_rows_sampled;
    int64_t write_idx = 0;
    for (int64_t r = 0; r < valid_samples; ++r) {
        const T* vec = training.data() + r * dim;
        float max_abs = 0.0f;
        for (int64_t d = 0; d < dim; ++d) {
            const float fv = static_cast<float>(vec[d]);
            if (!std::isfinite(fv)) {
                ThrowInfo(DataFormatBroken,
                          "nonfinite vector coordinate in Analyze sample");
            }
            const float av = std::fabs(fv);
            if (av > max_abs) {
                max_abs = av;
            }
        }
        if (is_cosine && max_abs == 0.0f) {
            continue;
        }
        T* dst = training.data() + write_idx * dim;
        if (is_cosine && max_abs < 1e-12f) {
            // Rescale tiny/subnormal nonzero vectors via max_abs in double precision
            // so single-precision FP32 squaring inside FAISS never underflows ||v||_2 to 0.
            double scaled_sq = 0.0;
            const double inv_max = 1.0 / static_cast<double>(max_abs);
            for (int64_t d = 0; d < dim; ++d) {
                const double sv =
                    static_cast<double>(static_cast<float>(vec[d])) * inv_max;
                scaled_sq += sv * sv;
            }
            const double scale_to_unit = inv_max / std::sqrt(scaled_sq);
            for (int64_t d = 0; d < dim; ++d) {
                const float unit_v = static_cast<float>(
                    static_cast<double>(static_cast<float>(vec[d])) *
                    scale_to_unit);
                dst[d] = static_cast<T>(unit_v);
            }
        } else if (write_idx != r) {
            std::copy_n(vec, dim, dst);
        }
        ++write_idx;
    }
    valid_samples = write_idx;

    LOG_INFO(
        "Analyze {} training: {} input rows, {} sampled ({} valid geometric "
        "vectors, ratio={}); "
        "read {} of {} blocks ({} physical rows)",
        info.buildid(),
        rows,
        samples,
        valid_samples,
        sample_ratio,
        io.blocks_read,
        io.blocks,
        io.rows_read);

    if (valid_samples == 0) {
        return;
    }

    const int64_t k_eff =
        std::min<int64_t>(effective_requested_clusters, valid_samples);
    params["metric_type"] = info.metric_type();
    params["dim"] = dim;
    params["num_clusters"] = k_eff;

    auto dataset = knowhere::GenDataSet(valid_samples, dim, training.data());
    CheckInitCanceled(canceled);
    auto trained = node.Train(*dataset, params);
    CheckInitCanceled(canceled);
    if (!trained.has_value()) {
        ThrowInfo(KnowhereStatusToErrorCode(trained.error()),
                  "Analyze training failed: {}",
                  trained.what());
    }
    auto result = node.GetCentroids();
    if (!result.has_value()) {
        ThrowInfo(KnowhereStatusToErrorCode(result.error()),
                  "Analyze keys unavailable: {}",
                  result.what());
    }
    auto keys = std::move(result.value());
    if (!(keys && keys->GetRows() == k_eff && keys->GetDim() == dim &&
          keys->GetTensor())) {
        ThrowInfo(DataFormatBroken, "invalid Analyze trained key shape");
    }
    std::vector<int64_t> counts(static_cast<size_t>(k_eff), 0);
    const auto& trained_ds = trained.value();
    if (trained_ds && trained_ds->GetRows() == valid_samples &&
        trained_ds->GetTensor() != nullptr) {
        const auto* train_ids =
            static_cast<const uint32_t*>(trained_ds->GetTensor());
        for (int64_t r = 0; r < valid_samples; ++r) {
            const uint32_t key = train_ids[r];
            if (static_cast<int64_t>(key) >= k_eff) {
                ThrowInfo(DataFormatBroken,
                          "Analyze training assignment key out of range");
            }
            ++counts[static_cast<size_t>(key)];
        }
    } else {
        for (int64_t cursor = 0; cursor < valid_samples; cursor += batch_rows) {
            CheckInitCanceled(canceled);
            const int64_t n = std::min(batch_rows, valid_samples - cursor);
            auto assign_ds =
                knowhere::GenDataSet(n, dim, training.data() + cursor * dim);
            auto assigned = node.Assign(*assign_ds, params);
            if (!assigned.has_value()) {
                ThrowInfo(KnowhereStatusToErrorCode(assigned.error()),
                          "Analyze sample assignment failed: {}",
                          assigned.what());
            }
            const auto& res = assigned.value();
            if (!(res && res->GetRows() == n && res->GetTensor() != nullptr)) {
                ThrowInfo(DataFormatBroken, "invalid Analyze assignment shape");
            }
            const auto* assign_ids =
                static_cast<const uint32_t*>(res->GetTensor());
            for (int64_t r = 0; r < n; ++r) {
                const uint32_t key = assign_ids[r];
                if (static_cast<int64_t>(key) >= k_eff) {
                    ThrowInfo(DataFormatBroken,
                              "Analyze assignment key out of range");
                }
                ++counts[static_cast<size_t>(key)];
            }
        }
    }
    trained.value().reset();

    // Release sample buffer before BuildCompactionPlan.
    std::vector<T>().swap(training);

    const double scale =
        (samples > 0 && rows > samples)
            ? static_cast<double>(rows) / static_cast<double>(samples)
            : 1.0;
    std::vector<uint64_t> plan_counts(static_cast<size_t>(k_eff), 0ULL);
    uint64_t total_scaled = 0;
    int64_t non_empty_clusters = 0;
    for (int64_t k = 0; k < k_eff; ++k) {
        uint64_t c = 0ULL;
        if (counts[static_cast<size_t>(k)] > 0) {
            ++non_empty_clusters;
            c = static_cast<uint64_t>(std::max<int64_t>(
                1,
                static_cast<int64_t>(
                    std::llround(counts[static_cast<size_t>(k)] * scale))));
        }
        plan_counts[static_cast<size_t>(k)] = c;
        total_scaled += c;
    }
    AssertInfo(non_empty_clusters > 0,
               "Analyze produced zero non-empty clusters");

    const uint64_t normal_cap =
        static_cast<uint64_t>(std::max<int32_t>(1, info.max_normal_groups()));
    const uint64_t base_max_rows =
        static_cast<uint64_t>(std::max<int64_t>(1, info.compaction_max_rows()));
    const uint64_t ceil_per_group =
        (total_scaled + normal_cap - 1ULL) / normal_cap;
    const uint64_t effective_max_rows = std::max<uint64_t>(
        1ULL,
        std::min<uint64_t>(static_cast<uint64_t>(INT32_MAX),
                           std::max(base_max_rows, ceil_per_group)));

    knowhere::Json plan_params = params;
    plan_params.erase("max_groups");
    plan_params["dim"] = dim;
    plan_params["num_clusters"] = plan_counts.size();
    plan_params["compaction_max_rows"] = effective_max_rows;

    CheckInitCanceled(canceled);
    auto planned = node.BuildCompactionPlan(plan_counts, plan_params);
    if (!planned.has_value()) {
        ThrowInfo(KnowhereStatusToErrorCode(planned.error()),
                  "Analyze BuildCompactionPlan failed: {}",
                  planned.what());
    }

    struct GroupBucket {
        uint64_t rows = 0;
        uint32_t min_cid = UINT32_MAX;
        std::vector<uint32_t> centroids;
    };
    std::vector<GroupBucket> buckets;
    buckets.reserve(planned.value().centroid_groups.size());
    std::vector<bool> seen_centroid(static_cast<size_t>(k_eff), false);
    for (const auto& g : planned.value().centroid_groups) {
        AssertInfo(!g.centroids.empty(),
                   "empty group returned by BuildCompactionPlan");
        GroupBucket b;
        b.centroids.reserve(g.centroids.size());
        for (uint32_t cid : g.centroids) {
            AssertInfo(
                cid < static_cast<uint32_t>(k_eff) && !seen_centroid[cid],
                "invalid or duplicate centroid in BuildCompactionPlan");
            seen_centroid[cid] = true;
            if (counts[cid] > 0) {
                b.centroids.push_back(cid);
                b.rows += plan_counts[cid];
                b.min_cid = std::min(b.min_cid, cid);
            }
        }
        if (!b.centroids.empty()) {
            buckets.push_back(std::move(b));
        }
    }
    for (int64_t k = 0; k < k_eff; ++k) {
        if (counts[static_cast<size_t>(k)] > 0) {
            AssertInfo(seen_centroid[static_cast<size_t>(k)],
                       "BuildCompactionPlan omitted non-empty centroid {}",
                       k);
        }
    }
    AssertInfo(!buckets.empty(),
               "BuildCompactionPlan returned zero non-empty groups");

    // Deterministically merge smallest-row groups if indivisible oversized buckets pushed count > normal_cap.
    while (buckets.size() > normal_cap && buckets.size() >= 2) {
        auto cmp = [](const GroupBucket& a, const GroupBucket& b) {
            if (a.rows != b.rows) {
                return a.rows < b.rows;
            }
            return a.min_cid < b.min_cid;
        };
        std::sort(buckets.begin(), buckets.end(), cmp);
        buckets[0].rows += buckets[1].rows;
        buckets[0].min_cid = std::min(buckets[0].min_cid, buckets[1].min_cid);
        buckets[0].centroids.insert(buckets[0].centroids.end(),
                                    buckets[1].centroids.begin(),
                                    buckets[1].centroids.end());
        buckets.erase(buckets.begin() + 1);
    }
    std::sort(buckets.begin(),
              buckets.end(),
              [](const GroupBucket& a, const GroupBucket& b) {
                  return a.min_cid < b.min_cid;
              });

    // Compact surviving non-empty clusters to dense [0, surviving_k) per Doc-02 §2.3.2.
    std::vector<int64_t> surviving_cids;
    surviving_cids.reserve(static_cast<size_t>(non_empty_clusters));
    std::vector<int32_t> old_to_new(static_cast<size_t>(k_eff), -1);
    for (int64_t k = 0; k < k_eff; ++k) {
        if (counts[static_cast<size_t>(k)] > 0) {
            old_to_new[static_cast<size_t>(k)] =
                static_cast<int32_t>(surviving_cids.size());
            surviving_cids.push_back(k);
        }
    }
    const int64_t surviving_k = static_cast<int64_t>(surviving_cids.size());

    init_group_offsets_.assign(static_cast<size_t>(surviving_k), -1);
    for (size_t gi = 0; gi < buckets.size(); ++gi) {
        for (uint32_t old_cid : buckets[gi].centroids) {
            const int32_t new_cid = old_to_new[old_cid];
            AssertInfo(
                new_cid >= 0 && static_cast<int64_t>(new_cid) < surviving_k,
                "unmapped surviving centroid {}",
                old_cid);
            init_group_offsets_[static_cast<size_t>(new_cid)] =
                static_cast<int32_t>(gi);
        }
    }
    for (int64_t nk = 0; nk < surviving_k; ++nk) {
        AssertInfo(init_group_offsets_[static_cast<size_t>(nk)] >= 0,
                   "surviving centroid {} missing group offset",
                   nk);
    }

    const auto* raw_keys = static_cast<const T*>(keys->GetTensor());
    init_centroids_fp32_.resize(static_cast<size_t>(surviving_k * dim));
    for (int64_t nk = 0; nk < surviving_k; ++nk) {
        const int64_t old_k = surviving_cids[static_cast<size_t>(nk)];
        for (int64_t d = 0; d < dim; ++d) {
            const float fv = static_cast<float>(raw_keys[old_k * dim + d]);
            if (!std::isfinite(fv)) {
                ThrowInfo(DataFormatBroken,
                          "nonfinite trained centroid coordinate");
            }
            init_centroids_fp32_[static_cast<size_t>(nk * dim + d)] = fv;
        }
    }
    init_num_centroids_ = surviving_k;
}

}  // namespace milvus::clustering
