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

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "common/Types.h"
#include "storage/artifact/FileSink.h"
#include "storage/artifact/LoadOptions.h"
#include "common/resource_c.h"
#include "storage/FileManager.h"
#include "cachinglayer/LoadingOverhead.h"
#include "folly/coro/Task.h"

namespace milvus::storage {
class V1RemoteSource;
struct EntryMeta;
}

namespace milvus::index {

struct PackedIndexSource;

// Admission reserve for resident scalar reader metadata, charged once per index.
inline constexpr uint64_t kScalarIndexFixedResidentBytes = 2 * 1024;

bool
CanUseIndexRawDataForField(DataType field_type, bool has_raw_data);

LoadResourceRequest
IndexLoadResource(DataType field_type,
                  DataType element_type,
                  IndexVersion index_version,
                  uint64_t index_size_in_bytes,
                  const std::map<std::string, std::string>& index_params,
                  bool mmap_enable,
                  int64_t num_rows,
                  int64_t dim,
                  std::optional<bool> encrypted = std::nullopt);

LoadResourceRequest
ScalarIndexLoadResource(DataType field_type,
                        IndexVersion index_version,
                        uint64_t index_size_in_bytes,
                        const std::map<std::string, std::string>& index_params,
                        bool mmap_enable,
                        int64_t num_rows,
                        std::optional<bool> encrypted = std::nullopt);

struct ScalarIndexLoadResources {
    LoadResourceRequest request;
    std::optional<cachinglayer::LoadingOverheadConfig> overhead;
    // Admitted scratch included in request.max_*_cost, excluding resident bytes.
    cachinglayer::ResourceUsage shared_overhead;
};

// Bounded packed read scratch, in bytes: total work and largest admitted task.
// Used by both whole-index admission and reader/sidecar budget partitioning.
struct PackedEntryReadScratch {
    uint64_t total_bytes;
    uint64_t max_task_bytes;
};
PackedEntryReadScratch
EstimatePackedEntryReadScratch(const storage::EntryMeta& entry,
                               bool use_async_load,
                               bool may_write_files);

// Borrow an opened legacy source so inspection can be reused by its first load.
// The caller binds token/priority and keeps the source alive through the task.
folly::coro::Task<LoadResourceRequest>
LegacyScalarIndexLoadResourceAsync(
    DataType field_type,
    uint64_t index_size,
    const std::map<std::string, std::string>& index_params,
    bool mmap_enable,
    int64_t num_rows,
    storage::V1RemoteSource& source);

// Inspect only eagerly loaded vector entries on the caller's bound source.
folly::coro::Task<LoadResourceRequest>
LegacyVectorFileLoadResourceAsync(LoadResourceRequest request,
                                  bool disk_family,
                                  const storage::LoadOptions& options,
                                  storage::V1RemoteSource& source);

// op_ctx is borrowed only through metadata inspection; estimates retain no context.
ScalarIndexLoadResources
ScalarIndexFileLoadResource(
    DataType field_type,
    uint64_t index_size,
    const std::map<std::string, std::string>& index_params,
    bool mmap_enable,
    int64_t num_rows,
    const std::vector<std::string>& index_files,
    const storage::FileManagerContext& context,
    storage::ArtifactStorageNamespace storage_namespace =
        storage::ArtifactStorageNamespace::Index,
    milvus::OpContext* op_ctx = nullptr);

/**
 * @brief Estimate packed scalar loading resources from inspected metadata.
 * @param source Borrowed source. Native Avocet reads a bounded format header;
 * legacy estimates use only the already-inspected directory and metadata.
 * @param use_async_load Pinned loading mode used by the caller.
 * @param op_ctx Borrowed during native header inspection; never retained.
 * @note Native results reserve only the outer host storage. The engine admits
 * its own component pages, cache metadata and loading scratch separately.
 */
ScalarIndexLoadResources
PackedScalarIndexLoadResource(
    DataType field_type,
    uint64_t index_size,
    const std::map<std::string, std::string>& index_params,
    bool mmap_enable,
    int64_t num_rows,
    const std::vector<std::string>& index_files,
    const PackedIndexSource& source,
    bool use_async_load,
    milvus::OpContext* op_ctx = nullptr);

// Await native header inspection on the caller's executor. All referenced inputs
// and op_ctx are borrowed until task completion; legacy estimates perform no IO.
folly::coro::Task<ScalarIndexLoadResources>
PackedScalarIndexLoadResourceAsync(
    DataType field_type,
    uint64_t index_size,
    const std::map<std::string, std::string>& index_params,
    bool mmap_enable,
    int64_t num_rows,
    const std::vector<std::string>& index_files,
    const PackedIndexSource& source,
    milvus::OpContext* op_ctx = nullptr);

}  // namespace milvus::index
