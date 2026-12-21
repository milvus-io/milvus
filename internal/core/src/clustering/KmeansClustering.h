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

#pragma once

#include <stdint.h>
#include <memory>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include "boost/filesystem/path.hpp"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "knowhere/cluster/cluster.h"
#include "knowhere/cluster/cluster_node.h"
#include "pb/clustering.pb.h"
#include "storage/ChunkManager.h"
#include "storage/FileManager.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/Types.h"
#include "storage/Util.h"

namespace milvus::clustering {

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
    struct Segment {
        int64_t id;
        int64_t rows;
        std::string manifest;
        std::vector<std::string> files;
        int64_t sample_rows = 0;
    };

    template <typename T, typename Consumer>
    void
    ReadSegment(const Segment& segment,
                int64_t dim,
                int64_t offset,
                int64_t rows,
                Consumer&& consume);

    // transform centroids result to PB format for future usage of golang side
    template <typename T>
    milvus::proto::clustering::ClusteringCentroidsStats
    CentroidsToPB(const T* centroids,
                  const int64_t num_clusters,
                  const int64_t dim);

    template <typename T>
    bool
    IsDataSkew(const milvus::proto::clustering::AnalyzeInfo& config,
               const int64_t dim,
               std::vector<int64_t>& num_in_each_centroid);

    template <typename T>
    void
    AssignAndUpload(knowhere::Cluster<knowhere::ClusterNode>& cluster_node,
                    const milvus::proto::clustering::AnalyzeInfo& config,
                    const std::vector<Segment>& segments,
                    std::span<const uint32_t> sample_mapping);

    const storage::FileManagerContext file_manager_context_;
    int64_t read_batch_bytes_ = 0;
    std::unique_ptr<storage::MemFileManagerImpl> file_manager_;
    ClusteringResultMeta cluster_result_;
    bool is_runned_ = false;
    std::string msg_header_;
};

using KmeansClusteringPtr = std::unique_ptr<KmeansClustering>;
}  // namespace milvus::clustering
