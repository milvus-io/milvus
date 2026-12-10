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

#include <string>
#include <vector>
#include <memory>
#include <unordered_map>

#include "cachinglayer/StreamingTranslator.h"
#include "cachinglayer/Translator.h"
#include "cachinglayer/Utils.h"
#include "common/ChunkTarget.h"
#include "milvus-storage/common/metadata.h"
#include "milvus-storage/filesystem/fs.h"
#include "mmap/Types.h"
#include "common/Types.h"
#include "common/GroupChunk.h"
#include "segcore/InsertRecord.h"
#include "segcore/storagev2translator/GroupCTMeta.h"

namespace milvus::segcore::storagev2translator {

class GroupChunkTranslator
    : public milvus::cachinglayer::Translator<milvus::GroupChunk>,
      public milvus::cachinglayer::StreamingTranslator<milvus::GroupChunk> {
 public:
    GroupChunkTranslator(
        int64_t segment_id,
        GroupChunkType group_chunk_type,
        const std::unordered_map<FieldId, FieldMeta>& field_metas,
        FieldDataInfo column_group_info,
        milvus_storage::ArrowFileSystemPtr fs,
        std::vector<std::string> insert_files,
        std::vector<milvus_storage::RowGroupMetadataVector>&&
            row_group_meta_list,
        bool use_mmap,
        bool mmap_populate,
        int64_t num_fields,
        milvus::proto::common::LoadPriority load_priority,
        const std::string& warmup_policy,
        MmapChunkWritebackMode writeback_mode,
        // When set, force exactly one parquet row group per cache cell so the
        // per-row-group footer statistics that back the stats skip index line
        // up 1:1 with cells (see the .cpp for why). On by default, even when
        // statistics are absent. Disable to allow target-size packing.
        bool force_one_row_group_per_cell = true,
        SkipMetricsByField skip_metrics_by_field = {});

    ~GroupChunkTranslator() override;

    size_t
    num_cells() const override;

    milvus::cachinglayer::cid_t
    cell_id_of(milvus::cachinglayer::uid_t uid) const override;

    milvus::cachinglayer::LoadingResourceUsage
    estimated_loading_usage(
        const std::vector<milvus::cachinglayer::cid_t>& cids) const override;

    const std::string&
    key() const override;

    std::vector<std::pair<milvus::cachinglayer::cid_t,
                          std::unique_ptr<milvus::GroupChunk>>>
    get_cells(milvus::OpContext* ctx,
              const std::vector<milvus::cachinglayer::cid_t>& cids) override;

    // Borrow ctx/cids through completion; synchronous V2 I/O runs on HIGH/LOW.
    folly::coro::Task<
        std::vector<std::pair<milvus::cachinglayer::cid_t,
                              std::unique_ptr<milvus::GroupChunk>>>>
    get_cells_async(
        milvus::OpContext* ctx,
        const std::vector<milvus::cachinglayer::cid_t>& cids) override;

    folly::coro::Task<void>
    load_cells(OpContext* ctx,
               const std::vector<cachinglayer::cid_t>& cids,
               Publish publish,
               bool speculative) override;

    std::pair<size_t, size_t>
    get_file_and_row_group_offset(size_t global_row_group_idx) const;

    milvus::cachinglayer::cid_t
    get_global_row_group_idx(size_t file_idx, size_t row_group_idx) const;

    milvus::cachinglayer::Meta*
    meta() override {
        return &meta_;
    }

    int64_t
    cells_storage_bytes(
        const std::vector<milvus::cachinglayer::cid_t>& cids) const override {
        constexpr int64_t MIN_STORAGE_BYTES = 1 * 1024 * 1024;
        int64_t total_size = 0;
        for (auto cid : cids) {
            total_size +=
                std::max(meta_.chunk_memory_size_[cid], MIN_STORAGE_BYTES);
        }
        return total_size;
    }

 private:
    using CellResults = std::vector<
        std::pair<cachinglayer::cid_t, std::unique_ptr<GroupChunk>>>;
    folly::coro::Task<CellResults>
    load_impl(OpContext* ctx,
              const std::vector<cachinglayer::cid_t>& cids,
              Publish publish,
              bool speculative);

    // Load a single cell which may contain multiple row groups
    std::unique_ptr<milvus::GroupChunk>
    load_group_chunk(const std::vector<std::shared_ptr<arrow::Table>>& tables,
                     const milvus::cachinglayer::cid_t cid,
                     milvus::proto::common::LoadPriority priority);

    int64_t
    loading_overhead_bytes(int64_t cell_size) const;

    int64_t segment_id_;
    GroupChunkType group_chunk_type_{GroupChunkType::DEFAULT};
    std::string key_;
    std::unordered_map<FieldId, FieldMeta> field_metas_;
    FieldDataInfo column_group_info_;
    // Full footers are prepared only for the files requested by get_cells and
    // released with that operation. Keep only the layout across calls.
    milvus_storage::ArrowFileSystemPtr fs_;
    std::vector<std::string> insert_files_;
    std::vector<milvus_storage::RowGroupMetadataVector> row_group_meta_list_;
    std::vector<size_t> file_row_group_prefix_sum_;
    std::unique_ptr<milvus::segcore::InsertRecord<true>> ir_;
    GroupCTMeta meta_;
    bool use_mmap_;
    bool mmap_populate_;
    bool has_array_field_{false};
    MmapChunkWritebackMode writeback_mode_;
    milvus::proto::common::LoadPriority load_priority_{
        milvus::proto::common::LoadPriority::HIGH};
};

}  // namespace milvus::segcore::storagev2translator
