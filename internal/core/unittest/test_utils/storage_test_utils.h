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
#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

#include "Constants.h"
#include "common/LoadInfo.h"
#include "common/Types.h"
#include "milvus-storage/properties.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentSealed.h"
#include "storage/ChunkManager.h"
#include "storage/Types.h"

namespace milvus {
class CollectionIndexMeta;
using IndexMetaPtr = std::shared_ptr<CollectionIndexMeta>;
struct SearchResult;
namespace segcore {
struct GeneratedData;
}  // namespace segcore
namespace storage {
class InsertData;
}  // namespace storage
}  // namespace milvus

using milvus::DataType;
using milvus::FieldDataPtr;
using milvus::FieldId;
using milvus::segcore::GeneratedData;
using milvus::storage::ChunkManagerPtr;
using milvus::storage::FieldDataMeta;
using milvus::storage::InsertData;
using milvus::storage::MmapConfig;

// test remote chunk manager with local disk
std::shared_ptr<milvus_storage::api::Properties>
get_default_local_storage_config();

MmapConfig
get_default_mmap_config();

// This function uploads generated data into cm, and returns a load info that
// can be used by a segment to load the data.
LoadFieldDataInfo
PrepareInsertBinlog(int64_t collection_id,
                    int64_t partition_id,
                    int64_t segment_id,
                    const GeneratedData& dataset,
                    const ChunkManagerPtr cm,
                    std::string mmap_dir_path = "",
                    std::vector<int64_t> excluded_field_ids = {},
                    const std::string& binlog_prefix = TestRemotePath);

LoadFieldDataInfo
PrepareSingleFieldInsertBinlog(int64_t collection_id,
                               int64_t partition_id,
                               int64_t segment_id,
                               int64_t field_id,
                               std::vector<FieldDataPtr> field_datas,
                               const ChunkManagerPtr cm,
                               const std::string& mmap_dir_path = "");

void
LoadGeneratedDataIntoSegment(const GeneratedData& dataset,
                             milvus::segcore::SegmentInternalInterface* segment,
                             bool with_mmap = false,
                             std::vector<int64_t> excluded_field_ids = {});

std::unique_ptr<milvus::segcore::SegmentSealed>
CreateSealedWithFieldDataLoaded(milvus::SchemaPtr schema,
                                const GeneratedData& dataset,
                                bool with_mmap = false,
                                std::vector<int64_t> excluded_field_ids = {});

// Build a sealed segment whose data spans two chunks: one binlog per input
// dataset, both datasets must share the same schema. Useful for exercising
// per-chunk reads (chunk boundaries, validity) that a single-chunk sealed
// segment cannot cover.
std::unique_ptr<milvus::segcore::SegmentSealed>
CreateTwoChunkSealed(const milvus::SchemaPtr& schema,
                     const GeneratedData& first,
                     const GeneratedData& second);

// Chunks are read from the binlogs lazily, so segments that are alive at the
// same time need distinct `segment_id`s: binlogs written later under the same
// id replace the data of the earlier segment.
std::unique_ptr<milvus::segcore::SegmentSealed>
CreateTwoChunkSealed(const milvus::SchemaPtr& schema,
                     const GeneratedData& first,
                     const GeneratedData& second,
                     int64_t segment_id);

std::unique_ptr<milvus::segcore::SegmentGrowing>
CreateGrowingWithFieldDataLoaded(milvus::SchemaPtr schema,
                                 milvus::IndexMetaPtr indexMeta,
                                 const milvus::segcore::SegcoreConfig& config,
                                 const GeneratedData& dataset,
                                 bool with_mmap = false,
                                 std::vector<int64_t> excluded_field_ids = {});

std::vector<int64_t>
GetExcludedFieldIds(milvus::SchemaPtr schema,
                    std::vector<int64_t> field_ids_to_load);

milvus::storage::FieldDataMeta
gen_field_data_meta(int64_t collection_id = 1,
                    int64_t partition_id = 2,
                    int64_t segment_id = 3,
                    int64_t field_id = 101);

milvus::storage::IndexMeta
gen_index_meta(int64_t segment_id = 3,
               int64_t field_id = 101,
               int64_t index_build_id = 1000,
               int64_t index_version = 10000);

std::shared_ptr<milvus_storage::api::Properties>
gen_local_storage_config(const std::string& root_path);

struct ChunkManagerWrapper {
    ChunkManagerWrapper(milvus::storage::ChunkManagerPtr cm);

    ~ChunkManagerWrapper();

    void
    Write(const std::string& filepath, void* buf, uint64_t len);

    const milvus::storage::ChunkManagerPtr cm_;
    std::unordered_set<std::string> written_;
};

void
CheckGroupBySearchResult(const milvus::SearchResult& search_result,
                         int topK,
                         int nq,
                         bool strict);
