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

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "cachinglayer/Translator.h"
#include "common/Chunk.h"
#include "common/GroupChunk.h"
#include "index/Families.h"
#include "index/contracts/IIndex.h"
#include "segcore/storagev1translator/ChunkTranslator.h"
#include "segcore/storagev2translator/GroupCTMeta.h"

namespace milvus {

struct BuiltTestIndex;

using namespace cachinglayer;

class TestChunkTranslator : public Translator<milvus::Chunk> {
 public:
    TestChunkTranslator(std::vector<int64_t> num_rows_per_chunk,
                        std::string key,
                        std::vector<std::unique_ptr<Chunk>>&& chunks);
    ~TestChunkTranslator() override;

    size_t
    num_cells() const override;

    cid_t
    cell_id_of(uid_t uid) const override;

    LoadingResourceUsage
    estimated_loading_usage(const std::vector<cid_t>& cids) const override;

    int64_t
    cells_storage_bytes(const std::vector<cid_t>& cids) const override;

    const std::string&
    key() const override;

    Meta*
    meta() override;

    std::vector<std::pair<cid_t, std::unique_ptr<milvus::Chunk>>>
    get_cells(milvus::OpContext* ctx, const std::vector<cid_t>& cids) override;

 private:
    size_t num_cells_;
    segcore::storagev1translator::CTMeta meta_;
    std::string key_;
    std::vector<std::unique_ptr<Chunk>> chunks_;
};

class TestGroupChunkTranslator : public Translator<milvus::GroupChunk> {
 public:
    TestGroupChunkTranslator(size_t num_fields,
                             std::vector<int64_t> num_rows_per_chunk,
                             std::string key,
                             std::vector<std::unique_ptr<GroupChunk>>&& chunks,
                             segcore::storagev2translator::SkipMetricsByField
                                 skip_metrics_by_field = {});
    ~TestGroupChunkTranslator() override;

    size_t
    num_cells() const override;

    cid_t
    cell_id_of(uid_t uid) const override;

    LoadingResourceUsage
    estimated_loading_usage(const std::vector<cid_t>& cids) const override;

    int64_t
    cells_storage_bytes(const std::vector<cid_t>& cids) const override;

    const std::string&
    key() const override;

    Meta*
    meta() override;

    std::vector<std::pair<cid_t, std::unique_ptr<milvus::GroupChunk>>>
    get_cells(milvus::OpContext* ctx, const std::vector<cid_t>& cids) override;

 private:
    size_t num_cells_;
    std::vector<std::unique_ptr<GroupChunk>> chunks_;
    std::string key_;
    segcore::storagev2translator::GroupCTMeta meta_;
};

index::IndexPtr
CreateTestIndex(std::string key,
                BuiltTestIndex built,
                OpContext** observed = nullptr);

std::map<std::string, std::string>
GenIndexParams(const milvus::index::IIndexReaderBase* reader,
               const std::string& family = index::families::kSort);

}  // namespace milvus
