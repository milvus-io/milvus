// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>

#include "storage/ChunkManager.h"
#include <vector>
#include "storage/ChunkManager.h"
#include "pb/clustering.pb.h"

namespace milvus::clustering {

static void
AddClusteringResultFiles(milvus::storage::ChunkManager* remote_chunk_manager,
                         const uint8_t* data,
                         const int64_t data_size,
                         const std::string& remote_prefix,
                         std::unordered_map<std::string, int64_t>& map) {
    remote_chunk_manager->Write(
        remote_prefix, const_cast<uint8_t*>(data), data_size);
    map[remote_prefix] = data_size;
}

/**
 * loads a previously saved centroid protobuf file from MinIO,
 * accessed through the ChunkManager, parses it, and returns it as a 
 * ClusteringCentroidsStats object.
 * ChunkManager is Milvus's storage abstraction.
 * Protocol Buffers (Protobuf) is a binary serialization format -
 * way to convert a C++ object into a compact sequence of bytes.
 * StreamingAssignandUpload - saved the centroids with: 
 *        centroid_stats.SerializeToArray(data.get(), byte_size);
 * So to return them: ParseFromArray()
 * Input: centroid_path  path of the centroid file in MinIO/S3.
 * Output: A ClusteringCentroidsStats protobuf containing all centroids.
 */
inline milvus::proto::clustering::ClusteringCentroidsStats
LoadCentroids(const std::shared_ptr<storage::ChunkManager>& chunk_manager,
              const std::string& centroid_path) {
    AssertInfo(chunk_manager->Exist(centroid_path), "centroid file not found");
    size_t file_size = chunk_manager->Size(centroid_path);
    AssertInfo(file_size > 0, "centroid file is empty");
    std::vector<uint8_t> buffer(file_size);
    chunk_manager->Read(centroid_path, buffer.data(), file_size);
    milvus::proto::clustering::ClusteringCentroidsStats stats;
    AssertInfo(stats.ParseFromArray(buffer.data(), file_size),
               "failed to parse centroid protobuf");
    return stats;
}

/**
 * This function is a test/helper utility that loads a protobuf file (centroid-to-id mapping) from storage 
 * and deserializes it into a C++ object.
 */
inline milvus::proto::clustering::ClusteringCentroidIdMappingStats
LoadCentroidIdMapping(
    const std::shared_ptr<storage::ChunkManager>& chunk_manager,
    const std::string& mapping_path) {
    AssertInfo(chunk_manager->Exist(mapping_path), "mapping file not found");
    size_t file_size = chunk_manager->Size(mapping_path);
    AssertInfo(file_size > 0, "mapping file is empty");
    std::vector<uint8_t> buffer(file_size);
    chunk_manager->Read(mapping_path, buffer.data(), file_size);
    milvus::proto::clustering::ClusteringCentroidIdMappingStats stats;
    AssertInfo(stats.ParseFromArray(buffer.data(), file_size),
               "failed to parse mapping protobuf");
    return stats;
}

}  // namespace milvus::clustering
