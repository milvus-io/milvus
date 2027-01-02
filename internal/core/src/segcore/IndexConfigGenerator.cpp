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

#include "IndexConfigGenerator.h"

#include <assert.h>
#include <algorithm>
#include <cstdint>
#include <map>
#include <utility>

#include "glog/logging.h"
#include "knowhere/comp/index_param.h"
#include "log/Log.h"
#include "nlohmann/json.hpp"
#include "segcore/SegcoreConfig.h"

namespace milvus::segcore {
bool
VecIndexConfig::SupportsInterimIndex(DataType type,
                                     const FieldIndexMeta& index_meta) {
    const bool supported = type == DataType::VECTOR_FLOAT ||
                           type == DataType::VECTOR_FLOAT16 ||
                           type == DataType::VECTOR_BFLOAT16 ||
                           type == DataType::VECTOR_SPARSE_U32_F32;
    return supported &&
           index_meta.GetIndexParams().contains(knowhere::meta::INDEX_TYPE) &&
           !index_meta.IsFlatIndex();
}

VecIndexConfig::VecIndexConfig(const int64_t max_index_row_cout,
                               const FieldIndexMeta& index_meta_,
                               const SegcoreConfig& config,
                               const SegmentType& segment_type,
                               const bool is_sparse)
    : max_index_row_count_(max_index_row_cout),
      config_(config),
      is_sparse_(is_sparse) {
    origin_index_type_ = index_meta_.GetIndexType();
    metric_type_ = index_meta_.GeMetricType();
    const auto& index_params = index_meta_.GetIndexParams();
    if (auto it = index_params.find(MRL_DIM_KEY); it != index_params.end()) {
        build_params_[MRL_DIM_KEY] = it->second;
    }
    if (auto it = index_params.find(WITH_MRL_REFINE_KEY);
        it != index_params.end()) {
        build_params_[WITH_MRL_REFINE_KEY] = it->second;
    }
    // For Dense vector, use IVFFLAT_CC/SCANN_with_data_view_refiner(DVR) as the growing and temp index type.
    //
    // For Sparse vector, use SPARSE_WAND_CC for INDEX_SPARSE_WAND index, or use
    // SPARSE_INVERTED_INDEX_CC for INDEX_SPARSE_INVERTED_INDEX/other sparse
    // index types as the growing and temp index type.

    if (origin_index_type_ == knowhere::IndexEnum::INDEX_SPARSE_WAND) {
        index_type_ = knowhere::IndexEnum::INDEX_SPARSE_WAND_CC;
    } else if (is_sparse_) {
        index_type_ = knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX_CC;
    } else {
        index_type_ = config.get_dense_vector_intermin_index_type();
    }
    build_params_[knowhere::meta::METRIC_TYPE] = metric_type_;
    build_params_[knowhere::indexparam::NLIST] =
        std::to_string(config_.get_nlist());
    build_params_[knowhere::indexparam::SSIZE] = std::to_string(
        std::max((int)(config_.get_chunk_rows() / config_.get_nlist()), 48));
    build_params_[knowhere::indexparam::SUB_DIM] = config_.get_sub_dim();
    build_params_[knowhere::indexparam::REFINE_TYPE] =
        config_.get_refine_quant_type();

    if (is_sparse) {
        const auto& index_params = index_meta_.GetIndexParams();

        // This allowlist is intentional: inherit only the algorithm and BM25
        // scorer parameters, keeping interim parameters simele and independent of the
        // persistent index. Because some build parameters are only for sealed index,
        // not allowed for growing segment index.
        // Do not forward quant_type, inverted_index_codec,
        // sindi_window_size or block_max_block_size. Growing and unindexed
        // sealed segments use Knowhere defaults for these settings, which may
        // depend on the target index version. Quantization and scores can
        // therefore differ from a persisted fp32/u32 index; the interim
        // algorithm override does not guarantee matching its precision.
        if (auto algo_it =
                index_params.find(knowhere::indexparam::INVERTED_INDEX_ALGO);
            algo_it != index_params.end()) {
            build_params_[knowhere::indexparam::INVERTED_INDEX_ALGO] =
                algo_it->second;
        }

        if (metric_type_ == knowhere::metric::BM25) {
            build_params_[knowhere::meta::BM25_K1] =
                index_params.at(knowhere::meta::BM25_K1);
            build_params_[knowhere::meta::BM25_B] =
                index_params.at(knowhere::meta::BM25_B);
            build_params_[knowhere::meta::BM25_AVGDL] =
                index_params.at(knowhere::meta::BM25_AVGDL);
        }

        const auto& algo = metric_type_ == knowhere::metric::BM25
                               ? config.get_sparse_bm25_interim_index_algo()
                               : config.get_sparse_ip_interim_index_algo();
        if (!algo.empty()) {
            // Override only the algorithm, preserving the index-type mapping
            // and the BM25 scorer parameters copied above.
            build_params_[knowhere::indexparam::INVERTED_INDEX_ALGO] = algo;
        }
    }

    search_params_[knowhere::indexparam::NPROBE] =
        std::to_string(config_.get_nprobe());
    search_params_[knowhere::indexparam::REFINE_RATIO] =
        config_.get_refine_ratio();

    search_params_[knowhere::indexparam::REFINE_WITH_QUANT] =
        config_.get_refine_with_quant_flag();

    // note for sparse vector index: drop_ratio_build is not allowed for growing
    // segment index.
    LOG_INFO(
        "VecIndexConfig: origin_index_type={}, index_type={}, metric_type={}, "
        "config={}",
        origin_index_type_,
        index_type_,
        metric_type_,
        build_params_.dump());
}

int64_t
VecIndexConfig::GetMinBuildRows(const SegcoreConfig& config) noexcept {
    return static_cast<int64_t>(config.get_nlist()) * 39;
}

int64_t
VecIndexConfig::GetBuildThreshold() const noexcept {
    auto ratio = config_.get_build_ratio();
    assert(ratio >= 0.0 && ratio < 1.0);
    return std::max(int64_t(max_index_row_count_ * ratio),
                    GetMinBuildRows(config_));
}

knowhere::IndexType
VecIndexConfig::GetIndexType() const noexcept {
    return index_type_;
}

knowhere::MetricType
VecIndexConfig::GetMetricType() const noexcept {
    return metric_type_;
}

knowhere::Json
VecIndexConfig::GetBuildBaseParams(DataType data_type) const {
    if (data_type == DataType::VECTOR_BFLOAT16 &&
        build_params_[knowhere::indexparam::REFINE_TYPE] ==
            knowhere::RefineType::FLOAT16_QUANT) {
        auto out_config = build_params_;
        out_config[knowhere::indexparam::REFINE_TYPE] =
            knowhere::RefineType::BFLOAT16_QUANT;
        return out_config;
    } else if (data_type == DataType::VECTOR_FLOAT16 &&
               build_params_[knowhere::indexparam::REFINE_TYPE] ==
                   knowhere::RefineType::BFLOAT16_QUANT) {
        auto out_config = build_params_;
        out_config[knowhere::indexparam::REFINE_TYPE] =
            knowhere::RefineType::FLOAT16_QUANT;
        return out_config;
    } else {
        return build_params_;
    }
}

const knowhere::Json&
VecIndexConfig::GetSearchBaseParams() const noexcept {
    return search_params_;
}

SearchInfo
VecIndexConfig::GetSearchConf(const SearchInfo& searchInfo) const {
    SearchInfo searchParam(searchInfo);
    searchParam.metric_type_ = metric_type_;
    searchParam.search_params_ = search_params_;
    for (auto& key : maintain_params) {
        if (searchInfo.search_params_.contains(key)) {
            searchParam.search_params_[key] = searchInfo.search_params_[key];
        }
    }

    if (searchInfo.search_params_.contains("skip_refine")) {
        searchParam.search_params_["skip_refine"] =
            searchInfo.search_params_["skip_refine"];
    }

    if (metric_type_ == knowhere::metric::BM25) {
        searchParam.search_params_[knowhere::meta::BM25_AVGDL] =
            searchInfo.search_params_[knowhere::meta::BM25_AVGDL];
    }
    return searchParam;
}

}  // namespace milvus::segcore
