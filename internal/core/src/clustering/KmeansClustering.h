// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// for additional information regarding copyright ownership.
// The ASF licenses this file under the Apache License, Version 2.0
// ("License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
#pragma once
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "boost/filesystem/path.hpp"
#include "clustering/DatasetIterator.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "knowhere/cluster/cluster.h"
#include "knowhere/cluster/cluster_node.h"
#include "pb/clustering.pb.h"
#include "storage/MemFileManagerImpl.h"

namespace milvus::clustering {

// K-means always runs on float. Clustering keys of other vector types
// (float16, bfloat16, int8) are converted to float as they are read, so a
// buffer of raw T bytes becomes kFloatScale<T> times larger.
template <typename T>
inline constexpr size_t kFloatScale = sizeof(float) / sizeof(T);

// after clustering result uploaded, return result meta for golang usage
struct ClusteringResultMeta {
    std::string centroid_path;   // centroid result path
    int64_t centroid_file_size;  // centroid result size
    std::unordered_map<std::string, int64_t>
        id_mappings;  // id mapping result path/size for each segment
};

class KmeansClustering {
 public:
    explicit KmeansClustering(
        const storage::FileManagerContext& file_manager_context =
            storage::FileManagerContext());

    // every time is a brand new kmeans training
    template <typename T>
    void
    Run(const milvus::proto::clustering::AnalyzeInfo& config);

    // should never be called before run
    //
    // Returns a reference, not a copy, and that is load-bearing: the cgo
    // boundary (GetAnalyzeResultMeta) hands the caller raw char* pointers into
    // this struct's std::string members. A by-value return would make those
    // pointers reference a local copy that is destroyed on return, so Go would
    // read freed memory. The pointers stay valid for as long as this
    // KmeansClustering object lives, which the Go side owns until DeleteAnalyze.
    const ClusteringResultMeta&
    GetClusteringResultMeta() {
        if (!is_runned_) {
            throw SegcoreError(
                ErrorCode::UnexpectedError,
                "clustering result is not ready before kmeans run");
        }
        return cluster_result_;
    }

    inline std::string
    GetRemoteCentroidsObjectPrefix() const {
        auto index_meta_ = file_manager_->GetIndexMeta();
        auto field_meta_ = file_manager_->GetFieldDataMeta();
        boost::filesystem::path prefix =
            file_manager_->GetChunkManager()->GetRootPath();
        boost::filesystem::path path = std::string(ANALYZE_ROOT_PATH);
        boost::filesystem::path path1 =
            std::to_string(index_meta_.build_id) + "/" +
            std::to_string(index_meta_.index_version) + "/" +
            std::to_string(field_meta_.collection_id) + "/" +
            std::to_string(field_meta_.partition_id) + "/" +
            std::to_string(field_meta_.field_id);
        return (prefix / path / path1).string();
    }

    inline std::string
    GetRemoteCentroidIdMappingObjectPrefix(int64_t segment_id) const {
        auto index_meta_ = file_manager_->GetIndexMeta();
        auto field_meta_ = file_manager_->GetFieldDataMeta();
        boost::filesystem::path prefix =
            file_manager_->GetChunkManager()->GetRootPath();
        boost::filesystem::path path = std::string(ANALYZE_ROOT_PATH);
        boost::filesystem::path path1 =
            std::to_string(index_meta_.build_id) + "/" +
            std::to_string(index_meta_.index_version) + "/" +
            std::to_string(field_meta_.collection_id) + "/" +
            std::to_string(field_meta_.partition_id) + "/" +
            std::to_string(field_meta_.field_id) + "/" +
            std::to_string(segment_id);
        return (prefix / path / path1).string();
    }

    ~KmeansClustering() = default;

 private:
    // Restore previously trained centroids into Knowhere/FAISS
    // runtime state so assignment can run without Train().
    template <typename T>
    void
    RestoreCentroids(
        knowhere::Cluster<knowhere::ClusterNode>& cluster_node,
        const milvus::proto::clustering::ClusteringCentroidsStats& centroids_pb,
        const int64_t& dim,
        int64_t& num_clusters);

    template <typename T>
    void
    StreamingAssignandUpload(
        knowhere::Cluster<knowhere::ClusterNode>& cluster_node,
        const milvus::proto::clustering::AnalyzeInfo& config,
        const milvus::proto::clustering::ClusteringCentroidsStats&
            centroid_stats,
        const std::vector<
            milvus::proto::clustering::ClusteringCentroidIdMappingStats>&
            id_mapping_stats,
        const std::vector<int64_t>& segment_ids,
        const std::map<int64_t, std::vector<std::string>>& insert_files,
        const std::map<int64_t, int64_t>& num_rows,
        const int64_t dim,
        const int64_t trained_segments_num,
        const int64_t num_clusters,
        const std::map<std::string, int64_t>& file_sizes_map,
        const std::map<int64_t, std::string>& manifest_paths,
        bool assign_only);

    template <typename T>
    size_t
    FetchDataFiles(uint8_t* buf, const DatasetPart& part);

    // transform centroids result to PB format for future usage of golang side
    template <typename T>
    milvus::proto::clustering::ClusteringCentroidsStats
    CentroidsToPB(const T* centroids,
                  const int64_t num_clusters,
                  const int64_t dim);

    // transform flattened id mapping result to several PB files by each segment for future usage of golang side
    std::vector<milvus::proto::clustering::ClusteringCentroidIdMappingStats>
    CentroidIdMappingToPB(const uint32_t* centroid_id_mapping,
                          const std::vector<int64_t>& segment_ids,
                          const int64_t trained_segments_num,
                          const std::map<int64_t, int64_t>& num_row_map,
                          const int64_t num_clusters);

    template <typename T>
    bool
    IsDataSkew(const milvus::proto::clustering::AnalyzeInfo& config,
               const int64_t dim,
               std::vector<int64_t>& num_in_each_centroid);

    std::unique_ptr<storage::MemFileManagerImpl> file_manager_;
    ClusteringResultMeta cluster_result_;
    bool is_runned_ = false;
    std::string msg_header_;
};

using KmeansClusteringPtr = std::unique_ptr<KmeansClustering>;
}  // namespace milvus::clustering
