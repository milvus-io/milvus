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

#include <cstdint>
#include <optional>

#include "cachinglayer/Translator.h"
#include "common/resource_c.h"
#include "index/Index.h"
#include "segcore/ChunkedSegmentSealedImpl.h"

namespace milvus::segcore::storagev1translator {

class SealedIndexTranslator
    : public milvus::cachinglayer::Translator<milvus::index::IndexBase> {
 public:
    SealedIndexTranslator(
        milvus::index::CreateIndexInfo index_info,
        const milvus::segcore::LoadIndexInfo* load_index_info,
        milvus::tracer::TraceContext ctx,
        milvus::storage::FileManagerContext file_manager_context,
        Config config,
        const milvus::OpContext* op_ctx = nullptr);
    ~SealedIndexTranslator() override = default;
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
                          std::unique_ptr<milvus::index::IndexBase>>>
    get_cells(milvus::OpContext* ctx,
              const std::vector<milvus::cachinglayer::cid_t>& cids) override;
    Meta*
    meta() override;

    int64_t
    cells_storage_bytes(
        const std::vector<milvus::cachinglayer::cid_t>& cids) const override {
        // if index data supports lazy load internally, cell storage size becomes 0
        // currently only vector index is possible to support lazy load
        if (IsVectorDataType(index_load_info_.field_type) &&
            knowhere::IndexFactory::Instance().FeatureCheck(
                index_info_.index_type, knowhere::feature::LAZY_LOAD)) {
            return 0;
        }
        constexpr int64_t MIN_STORAGE_BYTES = 1 * 1024 * 1024;
        return std::max(index_load_info_.index_size, MIN_STORAGE_BYTES);
    }

 private:
    LoadResourceRequest
    EstimateLoadResource(
        std::optional<milvus::storage::EntryStreamLoadInfo>* stream_load_info,
        bool* use_shared_memory_overhead_group,
        const milvus::OpContext* op_ctx) const;

    struct IndexLoadInfo {
        bool enable_mmap;
        std::string mmap_dir_path;
        DataType field_type;
        DataType element_type;
        std::map<std::string, std::string> index_params;
        int64_t index_size;
        int64_t index_engine_version;
        std::string index_id;
        std::string segment_id;
        std::string field_id;
        int64_t num_rows;
        int64_t dim;
        std::vector<std::string> index_files;
        std::string
            warmup_policy;  // "disable", "sync", or "async"; empty means use global config
        std::optional<LoadResourceRequest> load_resource_request;
        bool no_raw_data_mode{false};
        bool no_raw_data_ttl{false};
    };

    milvus::index::CreateIndexInfo index_info_;
    milvus::tracer::TraceContext ctx_;
    milvus::storage::FileManagerContext file_manager_context_;
    Config config_;
    std::string index_key_;
    IndexLoadInfo index_load_info_;
    LoadResourceRequest load_resource_request_{};
    milvus::cachinglayer::Meta meta_;
};
}  // namespace milvus::segcore::storagev1translator
