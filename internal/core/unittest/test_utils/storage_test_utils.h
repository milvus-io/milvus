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

#include <boost/filesystem.hpp>
#include <gtest/gtest.h>

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/LoadInfo.h"
#include "common/QueryResult.h"
#include "common/Types.h"
#include "Constants.h"
#include "DataGen.h"
#include "segcore/segment_c.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentSealed.h"
#include "storage/ChunkManager.h"
#include "storage/InsertData.h"
#include "storage/PayloadStream.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/Types.h"
#include "storage/Util.h"

using milvus::DataType;
using milvus::FieldDataPtr;
using milvus::FieldId;
using milvus::segcore::GeneratedData;
using milvus::storage::ChunkManagerPtr;
using milvus::storage::FieldDataMeta;
using milvus::storage::InsertData;
using milvus::storage::MmapConfig;

namespace {

// test remote chunk manager with local disk
inline std::shared_ptr<milvus_storage::api::Properties>
get_default_local_storage_config() {
    auto storage_config = std::make_shared<milvus_storage::api::Properties>();
    (*storage_config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*storage_config)[PROPERTY_FS_ROOT_PATH] = std::string(TestRemotePath);
    return storage_config;
}

inline MmapConfig
get_default_mmap_config() {
    MmapConfig mmap_config = {
        "willneed",
        TestMmapPath,
        uint64_t(2) * uint64_t(1024) * uint64_t(1024) * uint64_t(1024),
        uint64_t(4) * uint64_t(1024) * uint64_t(1024),
        false,
    };
    return mmap_config;
}

// This function uploads generated data into cm, and returns a load info that
// can be used by a segment to load the data.
inline LoadFieldDataInfo
PrepareInsertBinlog(int64_t collection_id,
                    int64_t partition_id,
                    int64_t segment_id,
                    const GeneratedData& dataset,
                    const ChunkManagerPtr cm,
                    std::string mmap_dir_path = "",
                    std::vector<int64_t> excluded_field_ids = {},
                    const std::string& binlog_prefix = TestRemotePath) {
    bool enable_mmap = !mmap_dir_path.empty();
    LoadFieldDataInfo load_info;
    auto row_count = dataset.row_ids_.size();
    const std::string& prefix = binlog_prefix;

    auto SaveFieldData = [&](const FieldDataPtr field_data,
                             const std::string& file,
                             const int64_t field_id) {
        auto payload_reader =
            std::make_shared<milvus::storage::PayloadReader>(field_data);
        auto insert_data = std::make_shared<InsertData>(payload_reader);
        FieldDataMeta field_data_meta{
            collection_id, partition_id, segment_id, field_id};
        insert_data->SetFieldDataMeta(field_data_meta);
        auto serialized_insert_data = insert_data->serialize_to_remote_file();
        auto serialized_insert_size = serialized_insert_data.size();
        cm->Write(file, serialized_insert_data.data(), serialized_insert_size);

        load_info.field_infos.emplace(
            field_id,
            FieldBinlogInfo{field_id,
                            static_cast<int64_t>(row_count),
                            std::vector<int64_t>{int64_t(row_count)},
                            std::vector<int64_t>{
                                static_cast<int64_t>(serialized_insert_size)},
                            enable_mmap,
                            "",
                            std::vector<std::string>{file}});
    };

    auto field_excluded = [&](int64_t field_id) {
        return std::find(excluded_field_ids.begin(),
                         excluded_field_ids.end(),
                         field_id) != excluded_field_ids.end();
    };

    if (!field_excluded(RowFieldID.get())) {
        auto field_data = std::make_shared<milvus::FieldData<int64_t>>(
            milvus::DataType::INT64, false);
        field_data->FillFieldData(dataset.row_ids_.data(), row_count);
        auto path = prefix + std::to_string(RowFieldID.get());
        SaveFieldData(field_data, path, RowFieldID.get());
    }
    if (!field_excluded(TimestampFieldID.get())) {
        auto field_data = std::make_shared<milvus::FieldData<int64_t>>(
            milvus::DataType::INT64, false);
        field_data->FillFieldData(dataset.timestamps_.data(), row_count);
        auto path = prefix + std::to_string(TimestampFieldID.get());
        SaveFieldData(field_data, path, TimestampFieldID.get());
    }
    auto fields = dataset.schema_->get_fields();
    for (auto& data : dataset.raw_->fields_data()) {
        int64_t field_id = data.field_id();
        if (!field_excluded(field_id)) {
            auto field_meta = fields.at(FieldId(field_id));
            auto field_data = milvus::segcore::CreateFieldDataFromDataArray(
                row_count, &data, field_meta);
            auto path = prefix + std::to_string(field_id);
            SaveFieldData(field_data, path, field_id);
        }
    }

    return load_info;
}

inline LoadFieldDataInfo
PrepareSingleFieldInsertBinlog(int64_t collection_id,
                               int64_t partition_id,
                               int64_t segment_id,
                               int64_t field_id,
                               std::vector<FieldDataPtr> field_datas,
                               const ChunkManagerPtr cm,
                               const std::string& mmap_dir_path = "") {
    bool enable_mmap = !mmap_dir_path.empty();
    LoadFieldDataInfo load_info;
    std::vector<std::string> files;
    files.reserve(field_datas.size());
    std::vector<int64_t> row_counts;
    row_counts.reserve(field_datas.size());
    std::vector<int64_t> serialized_insert_sizes;
    serialized_insert_sizes.reserve(field_datas.size());
    int64_t row_count = 0;
    for (auto i = 0; i < field_datas.size(); ++i) {
        auto& field_data = field_datas[i];
        row_count += field_data->get_num_rows();
        auto file = TestRemotePath + "data/test/" +
                    std::to_string(collection_id) + "/" +
                    std::to_string(partition_id) + "/" +
                    std::to_string(segment_id) + "/" +
                    std::to_string(field_id) + "/" + std::to_string(i);
        files.push_back(file);
        row_counts.push_back(field_data->get_num_rows());
        auto payload_reader =
            std::make_shared<milvus::storage::PayloadReader>(field_data);
        auto insert_data = std::make_shared<InsertData>(payload_reader);
        FieldDataMeta field_data_meta{
            collection_id, partition_id, segment_id, field_id};
        insert_data->SetFieldDataMeta(field_data_meta);
        auto serialized_insert_data = insert_data->serialize_to_remote_file();
        auto serialized_insert_size = serialized_insert_data.size();
        serialized_insert_sizes.push_back(
            static_cast<int64_t>(serialized_insert_size));
        cm->Write(file, serialized_insert_data.data(), serialized_insert_size);
    }

    load_info.field_infos.emplace(
        field_id,
        FieldBinlogInfo{field_id,
                        static_cast<int64_t>(row_count),
                        row_counts,
                        serialized_insert_sizes,
                        enable_mmap,
                        "",
                        files});

    return load_info;
}

inline void
LoadGeneratedDataIntoSegment(const GeneratedData& dataset,
                             milvus::segcore::SegmentInternalInterface* segment,
                             bool with_mmap = false,
                             std::vector<int64_t> excluded_field_ids = {}) {
    std::string mmap_dir_path = with_mmap ? "./data/mmap-test" : "";
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareInsertBinlog(kCollectionID,
                                         kPartitionID,
                                         kSegmentID,
                                         dataset,
                                         cm,
                                         mmap_dir_path,
                                         excluded_field_ids);
    auto status = LoadFieldData(segment, &load_info);
    AssertInfo(status.error_code == milvus::Success,
               "Failed to load field data, error: {}",
               status.error_msg);
}

inline std::unique_ptr<milvus::segcore::SegmentSealed>
CreateSealedWithFieldDataLoaded(milvus::SchemaPtr schema,
                                const GeneratedData& dataset,
                                bool with_mmap = false,
                                std::vector<int64_t> excluded_field_ids = {}) {
    auto segment =
        milvus::segcore::CreateSealedSegment(schema, milvus::empty_index_meta);
    LoadGeneratedDataIntoSegment(
        dataset, segment.get(), with_mmap, excluded_field_ids);
    return segment;
}

// Build a sealed segment whose data spans two chunks: one binlog per input
// dataset, both datasets must share the same schema. Useful for exercising
// per-chunk reads (chunk boundaries, validity) that a single-chunk sealed
// segment cannot cover. Chunks are read from the binlogs lazily, so segments
// that are alive at the same time need distinct `segment_id`s: binlogs written
// later under the same id replace the data of the earlier segment.
inline std::unique_ptr<milvus::segcore::SegmentSealed>
CreateTwoChunkSealed(const milvus::SchemaPtr& schema,
                     const GeneratedData& first,
                     const GeneratedData& second,
                     int64_t segment_id = kSegmentID) {
    std::unordered_map<int64_t, std::vector<FieldDataPtr>> field_chunks;

    auto append_dataset = [&](const GeneratedData& dataset) {
        const auto row_count = dataset.row_ids_.size();

        auto row_ids = std::make_shared<milvus::FieldData<int64_t>>(
            DataType::INT64, false);
        row_ids->FillFieldData(dataset.row_ids_.data(), row_count);
        field_chunks[RowFieldID.get()].push_back(std::move(row_ids));

        auto timestamps = std::make_shared<milvus::FieldData<int64_t>>(
            DataType::INT64, false);
        timestamps->FillFieldData(dataset.timestamps_.data(), row_count);
        field_chunks[TimestampFieldID.get()].push_back(std::move(timestamps));

        const auto fields = schema->get_fields();
        for (const auto& data : dataset.raw_->fields_data()) {
            const auto field_id = data.field_id();
            field_chunks[field_id].push_back(
                milvus::segcore::CreateFieldDataFromDataArray(
                    row_count, &data, fields.at(FieldId(field_id))));
        }
    };

    append_dataset(first);
    append_dataset(second);

    LoadFieldDataInfo combined_load_info;
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    for (auto& [field_id, chunks] : field_chunks) {
        auto field_load_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                              kPartitionID,
                                                              segment_id,
                                                              field_id,
                                                              std::move(chunks),
                                                              cm);
        combined_load_info.field_infos.merge(field_load_info.field_infos);
    }

    auto segment =
        milvus::segcore::CreateSealedSegment(schema, milvus::empty_index_meta);
    const auto status = LoadFieldData(segment.get(), &combined_load_info);
    AssertInfo(status.error_code == milvus::ErrorCode::Success,
               "Failed to load two-chunk sealed data: {}",
               status.error_msg);
    return segment;
}

inline std::unique_ptr<milvus::segcore::SegmentGrowing>
CreateGrowingWithFieldDataLoaded(milvus::SchemaPtr schema,
                                 milvus::IndexMetaPtr indexMeta,
                                 const milvus::segcore::SegcoreConfig& config,
                                 const GeneratedData& dataset,
                                 bool with_mmap = false,
                                 std::vector<int64_t> excluded_field_ids = {}) {
    auto segment_growing = CreateGrowingSegment(schema, indexMeta, 1, config);
    LoadGeneratedDataIntoSegment(
        dataset, segment_growing.get(), with_mmap, excluded_field_ids);
    return segment_growing;
}

inline std::vector<int64_t>
GetExcludedFieldIds(milvus::SchemaPtr schema,
                    std::vector<int64_t> field_ids_to_load) {
    auto fields = schema->get_fields();
    std::vector<int64_t> result;
    for (auto& field : fields) {
        if (std::find(field_ids_to_load.begin(),
                      field_ids_to_load.end(),
                      field.first.get()) == field_ids_to_load.end()) {
            result.push_back(field.first.get());
        }
    }
    return result;
}
[[maybe_unused]] auto
gen_field_data_meta(int64_t collection_id = 1,
                    int64_t partition_id = 2,
                    int64_t segment_id = 3,
                    int64_t field_id = 101) -> milvus::storage::FieldDataMeta {
    return milvus::storage::FieldDataMeta{
        collection_id,
        partition_id,
        segment_id,
        field_id,
    };
}

[[maybe_unused]] auto
gen_index_meta(int64_t segment_id = 3,
               int64_t field_id = 101,
               int64_t index_build_id = 1000,
               int64_t index_version = 10000) -> milvus::storage::IndexMeta {
    return milvus::storage::IndexMeta{
        segment_id,
        field_id,
        index_build_id,
        index_version,
    };
}

[[maybe_unused]] auto
gen_local_storage_config(const std::string& root_path)
    -> std::shared_ptr<milvus_storage::api::Properties> {
    auto ret = std::make_shared<milvus_storage::api::Properties>();
    (*ret)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*ret)[PROPERTY_FS_ROOT_PATH] = std::string(root_path);
    return ret;
}

struct ChunkManagerWrapper {
    ChunkManagerWrapper(milvus::storage::ChunkManagerPtr cm) : cm_(cm) {
    }

    ~ChunkManagerWrapper() {
        for (const auto& file : written_) {
            cm_->Remove(file);
        }

        boost::system::error_code ec;
        boost::filesystem::remove_all(cm_->GetRootPath(), ec);
    }

    void
    Write(const std::string& filepath, void* buf, uint64_t len) {
        written_.insert(filepath);
        cm_->Write(filepath, buf, len);
    }

    const milvus::storage::ChunkManagerPtr cm_;
    std::unordered_set<std::string> written_;
};

[[maybe_unused]] void
CheckGroupBySearchResult(const milvus::SearchResult& search_result,
                         int topK,
                         int nq,
                         bool strict) {
    int size = search_result.composite_group_by_values_.value().size();
    ASSERT_EQ(search_result.seg_offsets_.size(), size);
    ASSERT_EQ(search_result.distances_.size(), size);
    ASSERT_TRUE(search_result.seg_offsets_[0] != INVALID_SEG_OFFSET);
    ASSERT_TRUE(search_result.seg_offsets_[size - 1] != INVALID_SEG_OFFSET);
    ASSERT_EQ(search_result.topk_per_nq_prefix_sum_.size(), nq + 1);
    ASSERT_EQ(size, search_result.topk_per_nq_prefix_sum_[nq]);
}

}  // namespace
