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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/Types.h"
#include "mmap/SparseVortexFileSystem.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/properties.h"

namespace arrow::fs {
class FileSystem;
}  // namespace arrow::fs

namespace milvus_storage::api {
struct ColumnGroup;
}  // namespace milvus_storage::api

namespace milvus_storage::vortex {
class VortexCellGuard;
class VortexFooterReader;
class VortexPlanner;
}  // namespace milvus_storage::vortex

namespace milvus {

class OpContext;

namespace cachinglayer {
template <typename T>
class CellAccessor;

template <typename T>
class CacheSlot;
}  // namespace cachinglayer

/// @brief Physical file coverage and metadata allocated before payload warmup.
struct VortexLoadEstimate {
    uint64_t file_bytes{0};
    uint64_t rows{0};
    uint64_t unsized_rows{0};
    uint64_t metadata_bytes{0};
    uint64_t coverage_scratch{0};

    // The fallback covers the entire projection, including files of known size.
    uint64_t
    EstimatePayloadBytes(uint64_t fallback) const;
};

class VortexColumnGroup {
 public:
    using FileInfo = milvus_storage::api::ColumnGroupFile;

    // A null group charges only the group and projected column objects.
    static VortexLoadEstimate
    EstimateLoadCost(const milvus_storage::api::ColumnGroup* group,
                     size_t projected_field_count,
                     std::optional<size_t> reused_files = std::nullopt);

    struct Options {
        SparseVortexFileBacking sparse_file_backing =
            SparseVortexFileBacking::Memory;
        bool mmap_populate = false;
        std::string mmap_dir_path;
        int64_t segment_id = 0;
        int64_t column_group_index = 0;
    };

    struct Slice {
        size_t file_index;
        int64_t file_row_start;
    };

    struct FileState {
        struct FieldPlan {
            std::shared_ptr<milvus_storage::vortex::VortexPlanner> planner;
            __int128
            SelectedBytes(const FileState& file, const OpContext* op_ctx) const;

         private:
            mutable std::once_flag estimate_once_;
            mutable __int128 selected_bytes_ = 0;
        };

        std::string path;
        uint64_t selected_rows = 0;
        std::vector<uint64_t> selected_cells;
        // Empty for full files; otherwise count logical rows per selected Cell.
        std::vector<uint64_t> rows_per_cell;
        std::string sparse_path;
        std::shared_ptr<arrow::fs::FileSystem> sparse_fs;
        std::shared_ptr<const milvus_storage::api::Properties>
            reader_properties;
        std::shared_ptr<milvus_storage::vortex::VortexFooterReader>
            footer_reader;
        std::unordered_map<std::string, FieldPlan> field_plans;
        std::shared_ptr<
            cachinglayer::CacheSlot<milvus_storage::vortex::VortexCellGuard>>
            slot;

        const FieldPlan&
        PlanFor(const std::string& field_name) const;

        std::shared_ptr<
            cachinglayer::CellAccessor<milvus_storage::vortex::VortexCellGuard>>
        PinCells(milvus::OpContext* op_ctx,
                 const std::vector<uint64_t>& cell_ids) const;
    };

    VortexColumnGroup(
        const std::vector<FileInfo>& files,
        std::shared_ptr<const milvus_storage::api::Properties> properties,
        const std::vector<std::string>& field_names,
        size_t logical_field_count,
        CacheWarmupPolicy cache_warmup_policy,
        milvus::OpContext* op_ctx);

    VortexColumnGroup(
        const std::vector<FileInfo>& files,
        std::shared_ptr<const milvus_storage::api::Properties> properties,
        const std::vector<std::string>& field_names,
        size_t logical_field_count,
        CacheWarmupPolicy cache_warmup_policy,
        milvus::OpContext* op_ctx,
        Options options);

    bool
    CanReproject(CacheWarmupPolicy warmup, const Options& options) const;

    std::shared_ptr<VortexColumnGroup>
    Reproject(size_t logical_field_count) const;

    void
    ManualEvictCache() const;

    const FileState&
    FileForSlice(size_t slice_index) const;

    const std::vector<Slice>&
    slices() const {
        return physical_->slices;
    }

    const std::vector<FileState>&
    files() const;

    const std::vector<int64_t>&
    num_rows_until_chunk() const;

    int64_t
    num_rows() const;

    size_t
    file_size() const;

    size_t
    num_fields() const;

 private:
    // Reopening a projection must not cancel the previous generation's slots.
    struct PhysicalGroup {
        ~PhysicalGroup();
        Options options;
        CacheWarmupPolicy warmup;
        std::vector<Slice> slices;
        std::vector<FileState> files;
        std::vector<int64_t> boundaries;
        size_t file_size = 0;
    };
    std::shared_ptr<PhysicalGroup> physical_;
    size_t num_fields_;
};

}  // namespace milvus
