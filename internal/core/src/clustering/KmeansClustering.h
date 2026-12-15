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
#include <istream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "boost/filesystem/path.hpp"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "folly/CancellationToken.h"
#include "knowhere/cluster/cluster.h"
#include "knowhere/cluster/cluster_node.h"
#include "pb/clustering.pb.h"
#include "storage/ChunkManager.h"
#include "storage/FileManager.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/Types.h"

namespace milvus::clustering {

struct AnalyzeMemoryBudgetPlan {
    uint64_t usable_budget_bytes = 0;
    int64_t max_clusters = 0;
    int64_t max_samples = 0;
};

uint64_t
ParseProcMeminfoAvailableBytes(std::istream& meminfo);

uint64_t
IntersectHostAndCgroupAvailableBytes(uint64_t host_avail_bytes,
                                     std::optional<uint64_t> cgroup_v2_max,
                                     std::optional<uint64_t> cgroup_v2_current,
                                     std::optional<uint64_t> cgroup_v1_limit,
                                     std::optional<uint64_t> cgroup_v1_usage);

AnalyzeMemoryBudgetPlan
ComputeAnalyzeMemoryBudget(uint64_t mem_budget_bytes,
                           int64_t dim,
                           size_t elem_bytes,
                           int64_t requested_clusters,
                           int64_t desired_samples);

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

    // Single-CGO Cluster Index V=1 initialization:
    // V1/V2/V3 streaming sample -> Train -> GetCentroids -> BuildCompactionPlan (<= max_normal_groups).
    void
    RunClusterStatsInit(const milvus::proto::clustering::AnalyzeInfo& info,
                        folly::CancellationToken canceled = {});

    int64_t
    NumTrainedCentroids() const {
        return init_num_centroids_;
    }

    int64_t
    TrainedDim() const {
        return init_dim_;
    }

    const std::vector<float>&
    TrainedCentroidsFP32() const {
        return init_centroids_fp32_;
    }

    const std::vector<int32_t>&
    TrainedGroupOffsets() const {
        return init_group_offsets_;
    }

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
        const std::map<int64_t, std::string>& manifest_paths,
        const Config& base_config,
        const int64_t dim,
        const int64_t trained_segments_num,
        const int64_t num_clusters);

    template <typename T>
    void
    FetchDataFiles(uint8_t* buf,
                   const int64_t expected_train_size,
                   const int64_t expected_remote_file_size,
                   const std::vector<std::string>& files,
                   const int64_t dim,
                   int64_t& offset);

    // StorageV3 sibling of FetchDataFiles: reads a whole segment through its
    // manifest instead of a list of insert log files.
    template <typename T>
    void
    FetchSegmentViaManifest(uint8_t* buf,
                            const int64_t expected_train_size,
                            const int64_t expected_remote_file_size,
                            const std::string& manifest_path,
                            const Config& base_config,
                            int64_t& offset);

    // given all possible segments, sample data to buffer
    template <typename T>
    void
    SampleTrainData(
        const std::vector<int64_t>& segment_ids,
        const std::map<int64_t, std::vector<std::string>>& segment_file_paths,
        const std::map<int64_t, int64_t>& segment_num_rows,
        const std::map<int64_t, std::string>& manifest_paths,
        const Config& base_config,
        const int64_t expected_train_size,
        const int64_t dim,
        const bool random_sample,
        uint8_t* buf);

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

    struct InitSegmentInput {
        enum class Source { Missing, Binlog, Packed, Manifest };
        int64_t rows = 0;
        Source source = Source::Missing;
        std::vector<std::string> paths;
        std::string manifest;
    };

    void
    CheckInitCanceled(const folly::CancellationToken& canceled) const;

    void
    PrepareInitInputs(const milvus::proto::clustering::AnalyzeInfo& info,
                      const folly::CancellationToken& canceled);

    void
    VisitInitSegment(const milvus::proto::clustering::AnalyzeInfo& info,
                     int64_t segment_id,
                     const folly::CancellationToken& canceled,
                     const std::function<void(const FieldDataPtr&)>& consume);

    template <typename T>
    void
    RunClusterStatsInitTyped(const milvus::proto::clustering::AnalyzeInfo& info,
                             const folly::CancellationToken& canceled);

    storage::FileManagerContext context_;
    std::unique_ptr<storage::MemFileManagerImpl> file_manager_;
    ClusteringResultMeta cluster_result_;
    bool is_runned_ = false;
    std::string msg_header_;

    std::map<int64_t, InitSegmentInput> init_inputs_;
    int64_t init_num_centroids_ = 0;
    int64_t init_dim_ = 0;
    std::vector<float> init_centroids_fp32_;
    std::vector<int32_t> init_group_offsets_;
};

using KmeansClusteringPtr = std::unique_ptr<KmeansClustering>;
}  // namespace milvus::clustering
