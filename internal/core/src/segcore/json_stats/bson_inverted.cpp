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

#include <chrono>
#include <string>
#include <type_traits>
#include <vector>

#include "boost/filesystem/directory.hpp"
#include "boost/filesystem/path.hpp"
#include "boost/iterator/iterator_facade.hpp"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "glog/logging.h"
#include "index/Utils.h"
#include "segcore/json_stats/bson_inverted.h"
#include "log/Log.h"
#include "storage/DiskFileManagerImpl.h"
#include "storage/LocalChunkManager.h"
#include "storage/LocalChunkManagerSingleton.h"
#include "storage/LocalFileIOPool.h"
#include "storage/EntryStreamUtils.h"
#include "storage/ThreadPools.h"
#include "storage/Types.h"

namespace milvus::index {

BsonInvertedIndex::BsonInvertedIndex(const std::string& path,
                                     int64_t field_id,
                                     const storage::FileManagerContext& ctx,
                                     int64_t tantivy_index_version)
    : is_load_(false),
      field_id_(field_id),
      tantivy_index_version_(tantivy_index_version) {
    disk_file_manager_ =
        std::make_shared<milvus::storage::DiskFileManagerImpl>(ctx);
    path_ = path;
    LOG_INFO("bson inverted index build path:{}", path_);
}

BsonInvertedIndex::BsonInvertedIndex(
    std::shared_ptr<milvus::storage::DiskFileManagerImpl> disk_file_manager)
    : is_load_(true) {
    disk_file_manager_ = disk_file_manager;
    field_id_ = disk_file_manager->GetFieldDataMeta().field_id;
    path_ = disk_file_manager_->GetLocalJsonStatsSharedIndexPrefix();
    LOG_INFO("bson inverted index load path:{}", path_);
}

BsonInvertedIndex::~BsonInvertedIndex() {
    if (wrapper_) {
        wrapper_->free();
    }
    if (is_load_) {
        // Loaded readers retain the manager until their last View is released.
        return;
    }
    auto local_chunk_manager =
        milvus::storage::LocalChunkManagerSingleton::GetInstance()
            .GetChunkManager();
    auto prefix = path_;
    LOG_INFO("bson inverted index remove path:{}", path_);
    local_chunk_manager->RemoveDir(prefix);
}

void
BsonInvertedIndex::AddRecord(const std::string& key,
                             uint32_t row_id,
                             uint32_t offset) {
    inverted_index_map_[key].push_back(
        EncodeInvertedIndexValue(row_id, offset));
}

void
BsonInvertedIndex::AddRecords(const std::string& key,
                              std::vector<int64_t> records) {
    if (records.empty()) {
        return;
    }

    auto& destination = inverted_index_map_[key];
    if (destination.empty()) {
        destination = std::move(records);
        return;
    }

    // Let vector retain spare capacity from its geometric growth. Reserving
    // exactly the required size for every chunk would reallocate and copy the
    // entire accumulated postings list on nearly every merge.
    destination.insert(destination.end(), records.begin(), records.end());
}

void
BsonInvertedIndex::BuildIndex() {
    if (wrapper_ == nullptr) {
        if (tantivy_index_exist(path_.c_str())) {
            ThrowInfo(IndexBuildError,
                      "build inverted index temp dir:{} not empty",
                      path_);
        }
        auto field_name = std::to_string(field_id_) + "_" + "shared";
        wrapper_ = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
            field_name.c_str(), path_.c_str(), tantivy_index_version_);
        LOG_INFO("build bson inverted index for field id:{} with dir:{}",
                 field_id_,
                 path_);
    }
    std::vector<const char*> keys;
    std::vector<const int64_t*> json_offsets;
    std::vector<uintptr_t> json_offsets_lens;
    keys.reserve(inverted_index_map_.size());
    json_offsets.reserve(inverted_index_map_.size());
    json_offsets_lens.reserve(inverted_index_map_.size());
    for (const auto& [key, offsets] : inverted_index_map_) {
        keys.push_back(key.c_str());
        json_offsets.push_back(offsets.data());
        json_offsets_lens.push_back(offsets.size());
    }
    wrapper_->add_json_key_stats_data_by_batch(keys.data(),
                                               json_offsets.data(),
                                               json_offsets_lens.data(),
                                               keys.size());
}

folly::coro::Task<void>
BsonInvertedIndex::LoadIndex(storage::FileSource& source,
                             const storage::LoadOptions& options,
                             bool use_async) {
    if (is_load_) {
        const auto priority = milvus::ResolveLoadPriority(options.op_ctx);
        const auto token = options.op_ctx ? options.op_ctx->cancellation_token
                                          : folly::CancellationToken{};
        storage::ThrowIfCancelled(token, "load BSON index");
        co_await source.ReadEntriesToLocalDirAsync(
            source.EntryNames(), path_, use_async);
        storage::ThrowIfCancelled(token, "open BSON index");
        auto open = [&] {
            if (!tantivy_index_exist(path_.c_str())) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "index dir not exist: {}",
                          path_);
            }
            wrapper_ = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
                path_.c_str(),
                options.enable_mmap,
                milvus::index::SetBitsetUnused,
                disk_file_manager_);
            if (!options.enable_mmap) {
                disk_file_manager_->RemoveJsonStatsSharedIndexFiles();
            }
        };
        if (use_async) {
            co_await storage::RunLocalFileIOAsync(open, priority);
        } else {
            open();
        }
        storage::ThrowIfCancelled(token, "publish BSON index");
        load_in_mmap_ = options.enable_mmap;
        LOG_INFO(
            "load json shared key index done for field id:{} with dir:{}, "
            "load_in_mmap:{}",
            field_id_,
            path_,
            load_in_mmap_);
    }
}

storage::ArtifactStats
BsonInvertedIndex::UploadIndex() {
    AssertInfo(!is_load_, "upload index is not supported for load index");
    AssertInfo(wrapper_ != nullptr,
               "bson inverted index wrapper is not initialized");
    wrapper_->finish();

    boost::filesystem::path p(path_);
    boost::filesystem::directory_iterator end_iter;

    for (boost::filesystem::directory_iterator iter(p); iter != end_iter;
         iter++) {
        auto file_path = iter->path().string();
        if (boost::filesystem::is_directory(*iter)) {
            LOG_WARN("{} is a directory", file_path);
        } else {
            LOG_INFO("trying to add bson inverted index file: {}", file_path);
            disk_file_manager_->AddJsonSharedIndexLog(file_path);
            LOG_INFO("bson inverted index file: {} added", file_path);
        }
    }

    const auto& remote_paths_to_size =
        disk_file_manager_->GetRemotePathsToFileSize();

    std::vector<storage::SerializedFileInfo> index_files;
    index_files.reserve(remote_paths_to_size.size());
    for (const auto& file : remote_paths_to_size) {
        index_files.emplace_back(file.first, file.second);
    }
    return storage::ArtifactStats(disk_file_manager_->GetAddedTotalFileSize(),
                                  std::move(index_files));
}

void
BsonInvertedIndex::TermQuery(
    const std::string& path,
    const std::function<void(const uint32_t* row_id_array,
                             const uint32_t* offset_array,
                             const int64_t array_len)>& visitor) {
    AssertInfo(wrapper_ != nullptr,
               "bson inverted index wrapper is not initialized");
    auto view = CreateView();
    TermQuery(view, path, visitor);
}

void
BsonInvertedIndex::TermQuery(
    milvus::tantivy::TantivyIndexView& view,
    const std::string& path,
    const std::function<void(const uint32_t*, const uint32_t*, int64_t)>&
        visitor) {
    auto start = std::chrono::steady_clock::now();
    auto array = view.term_query_i64(path);
    auto end = std::chrono::steady_clock::now();
    LOG_TRACE("term query time:{}",
              std::chrono::duration_cast<std::chrono::microseconds>(end - start)
                  .count());
    auto array_len = array.array_.len;
    LOG_DEBUG("json stats shared column filter size:{} with path:{}",
              array_len,
              path);

    std::vector<uint32_t> row_id_array(array_len);
    std::vector<uint32_t> offset_array(array_len);

    for (int64_t i = 0; i < array_len; i++) {
        auto value = array.array_.array[i];
        auto [row_id, offset] = DecodeInvertedIndexValue(value);
        row_id_array[i] = row_id;
        offset_array[i] = offset;
    }

    visitor(row_id_array.data(), offset_array.data(), array_len);
}

}  // namespace milvus::index
