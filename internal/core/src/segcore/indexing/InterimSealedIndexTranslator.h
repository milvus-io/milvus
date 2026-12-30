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
#include <memory>
#include <string>
#include <vector>

#include "common/Types_fwd.h"
#include "knowhere/config.h"
#include "cachinglayer/Translator.h"
#include "index/vector/KnowhereEngine.h"

namespace milvus {
class ChunkStorage;
}

namespace milvus::segcore {

/** @brief Build one interim engine cell; DataView engines retain their column pins. */
class InterimSealedIndexTranslator
    : public cachinglayer::Translator<index::KnowhereEngine> {
 public:
    InterimSealedIndexTranslator(std::shared_ptr<ChunkStorage> vec_data,
                                 int64_t segment_id,
                                 int64_t field_id,
                                 knowhere::IndexType index_type,
                                 knowhere::MetricType metric_type,
                                 IndexVersion index_version,
                                 knowhere::Json build_config,
                                 int64_t dim,
                                 bool is_sparse,
                                 DataType vec_data_type,
                                 int64_t build_threshold = 0,
                                 const std::string& warmup_policy = "");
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
                          std::unique_ptr<milvus::index::KnowhereEngine>>>
    get_cells(milvus::OpContext* ctx,
              const std::vector<milvus::cachinglayer::cid_t>& cids) override;
    milvus::cachinglayer::Meta*
    meta() override;

    int64_t
    cells_storage_bytes(
        const std::vector<milvus::cachinglayer::cid_t>& cids) const override {
        return 0;
    }

 private:
    std::shared_ptr<ChunkStorage> vec_data_;
    int64_t segment_id_;
    knowhere::IndexType index_type_;
    knowhere::MetricType metric_type_;
    IndexVersion index_version_;
    knowhere::Json build_config_;
    int64_t dim_;
    bool is_sparse_;
    std::string index_key_;
    milvus::cachinglayer::Meta meta_;
    DataType vec_data_type_;
    int64_t build_threshold_;
};

}  // namespace milvus::segcore
