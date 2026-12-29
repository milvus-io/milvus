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

#include "test_utils/cachinglayer_test_utils.h"

#include "common/EasyAssert.h"
#include "index/Meta.h"
#include "index/contracts/query/IVectorReader.h"
#include "test_utils/index_test_utils.h"

namespace milvus {

TestChunkTranslator::TestChunkTranslator(
    std::vector<int64_t> num_rows_per_chunk,
    std::string key,
    std::vector<std::unique_ptr<Chunk>>&& chunks)
    : Translator<milvus::Chunk>(),
      num_cells_(num_rows_per_chunk.size()),
      meta_(segcore::storagev1translator::CTMeta(
          StorageType::MEMORY,
          CellIdMappingMode::IDENTICAL,
          CellDataType::SCALAR_FIELD,
          CacheWarmupPolicy::CacheWarmupPolicy_Disable,
          true)),
      key_(std::move(key)),
      chunks_(std::move(chunks)) {
    meta_.num_rows_until_chunk_.reserve(num_cells_ + 1);
    meta_.num_rows_until_chunk_.push_back(0);
    int total_rows = 0;
    for (int i = 0; i < num_cells_; ++i) {
        meta_.num_rows_until_chunk_.push_back(meta_.num_rows_until_chunk_[i] +
                                              num_rows_per_chunk[i]);
        total_rows += num_rows_per_chunk[i];
    }
    segcore::storagev1translator::virtual_chunk_config(
        total_rows,
        num_cells_,
        meta_.num_rows_until_chunk_,
        meta_.virt_chunk_order_,
        meta_.vcid_to_cid_arr_);
}

TestChunkTranslator::~TestChunkTranslator() = default;

size_t
TestChunkTranslator::num_cells() const {
    return num_cells_;
}

cid_t
TestChunkTranslator::cell_id_of(uid_t uid) const {
    return uid;
}

LoadingResourceUsage
TestChunkTranslator::estimated_loading_usage(
    const std::vector<cid_t>& cids) const {
    return {};
}

int64_t
TestChunkTranslator::cells_storage_bytes(const std::vector<cid_t>& cids) const {
    return 0;
}

const std::string&
TestChunkTranslator::key() const {
    return key_;
}

Meta*
TestChunkTranslator::meta() {
    return &meta_;
}

std::vector<std::pair<cid_t, std::unique_ptr<milvus::Chunk>>>
TestChunkTranslator::get_cells(milvus::OpContext* ctx,
                               const std::vector<cid_t>& cids) {
    std::vector<std::pair<cid_t, std::unique_ptr<milvus::Chunk>>> res;
    res.reserve(cids.size());
    for (auto cid : cids) {
        AssertInfo(cid < chunks_.size() && chunks_[cid] != nullptr,
                   "TestChunkTranslator assumes no eviction.");
        res.emplace_back(cid, std::move(chunks_[cid]));
    }
    return res;
}

TestGroupChunkTranslator::TestGroupChunkTranslator(
    size_t num_fields,
    std::vector<int64_t> num_rows_per_chunk,
    std::string key,
    std::vector<std::unique_ptr<GroupChunk>>&& chunks,
    segcore::storagev2translator::SkipMetricsByField skip_metrics_by_field)
    : Translator<milvus::GroupChunk>(),
      num_cells_(num_rows_per_chunk.size()),
      chunks_(std::move(chunks)),
      key_(std::move(key)),
      meta_(segcore::storagev2translator::GroupCTMeta(
          num_fields,
          StorageType::MEMORY,
          CellIdMappingMode::IDENTICAL,
          CellDataType::OTHER,
          CacheWarmupPolicy::CacheWarmupPolicy_Disable,
          true)) {
    meta_.num_rows_until_chunk_.reserve(num_cells_ + 1);
    meta_.num_rows_until_chunk_.push_back(0);
    for (int i = 0; i < num_cells_; ++i) {
        meta_.num_rows_until_chunk_.push_back(meta_.num_rows_until_chunk_[i] +
                                              num_rows_per_chunk[i]);
    }
    // Same install point as production: test fixtures inherit the
    // metrics/cell alignment rule instead of bypassing it.
    meta_.InstallSkipMetrics(
        std::move(skip_metrics_by_field), num_cells_, key_);
}

TestGroupChunkTranslator::~TestGroupChunkTranslator() = default;

size_t
TestGroupChunkTranslator::num_cells() const {
    return num_cells_;
}

cid_t
TestGroupChunkTranslator::cell_id_of(uid_t uid) const {
    return uid;
}

LoadingResourceUsage
TestGroupChunkTranslator::estimated_loading_usage(
    const std::vector<cid_t>& cids) const {
    return {};
}

int64_t
TestGroupChunkTranslator::cells_storage_bytes(
    const std::vector<cid_t>& cids) const {
    return 0;
}

const std::string&
TestGroupChunkTranslator::key() const {
    return key_;
}

Meta*
TestGroupChunkTranslator::meta() {
    return &meta_;
}

std::vector<std::pair<cid_t, std::unique_ptr<milvus::GroupChunk>>>
TestGroupChunkTranslator::get_cells(milvus::OpContext* ctx,
                                    const std::vector<cid_t>& cids) {
    std::vector<std::pair<cid_t, std::unique_ptr<milvus::GroupChunk>>> res;
    res.reserve(cids.size());
    for (auto cid : cids) {
        AssertInfo(cid < chunks_.size() && chunks_[cid] != nullptr,
                   "TestGroupChunkTranslator assumes no eviction.");
        res.emplace_back(cid, std::move(chunks_[cid]));
    }
    return res;
}

index::IndexPtr
CreateTestIndex(std::string, BuiltTestIndex built, OpContext** observed) {
    if (observed != nullptr) {
        return std::make_shared<ContextObservingIndex>(std::move(built.index),
                                                       observed);
    }
    return std::move(built.index);
}

std::map<std::string, std::string>
GenIndexParams(const milvus::index::IIndexReaderBase* reader,
               const std::string& family) {
    std::map<std::string, std::string> params;
    if (auto vector = dynamic_cast<const index::IVectorReader*>(reader)) {
        params[index::INDEX_TYPE] = vector->KnowhereIndexType();
        params[index::METRIC_TYPE] = vector->Metric();
        return params;
    }
    const std::map<std::string, std::string> scalar_types{
        {index::families::kSort, index::ASCENDING_SORT},
        {index::families::kBitmap, index::BITMAP_INDEX_TYPE},
        {index::families::kInverted, index::INVERTED_INDEX_TYPE},
        {index::families::kMarisa, index::MARISA_TRIE},
        {index::families::kFmIndex, index::FMINDEX_INDEX_TYPE},
        {index::families::kBsi, index::BSI_INDEX_TYPE},
        {index::families::kNgram, index::NGRAM_INDEX_TYPE},
        {index::families::kRTree, index::RTREE_INDEX_TYPE},
    };
    const auto found = scalar_types.find(family);
    AssertInfo(found != scalar_types.end(),
               "test scalar reader requires an explicit concrete family");
    params[index::INDEX_TYPE] = found->second;
    return params;
}

}  // namespace milvus
