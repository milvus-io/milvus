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

#include <stdint.h>
#include <atomic>
#include <string>
#include <unordered_set>
#include <utility>

#include "common/EasyAssert.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/version.h"

namespace milvus::segcore {

class SegcoreConfig {
 public:
    static SegcoreConfig&
    default_config() {
        // TODO: remove this when go side is ready
        static SegcoreConfig config;
        return config;
    }

    int64_t
    get_chunk_rows() const {
        return chunk_rows_;
    }

    void
    set_chunk_rows(int64_t chunk_rows) {
        chunk_rows_ = chunk_rows;
    }

    int64_t
    get_nlist() const {
        return nlist_;
    }

    int64_t
    get_nprobe() const {
        return nprobe_;
    }

    void
    set_nlist(int64_t nlist) {
        nlist_ = nlist;
    }

    void
    set_nprobe(int64_t nprobe) {
        nprobe_ = nprobe;
    }

    void
    set_enable_interim_segment_index(bool enable_interim_segment_index) {
        this->enable_interim_segment_index_ = enable_interim_segment_index;
    }

    bool
    get_enable_interim_segment_index() const {
        return enable_interim_segment_index_;
    }

    int32_t
    get_interim_index_target_version() const {
        return interim_index_target_version_;
    }

    int32_t
    get_interim_index_version() const {
        return interim_index_target_version_ == -1
                   ? knowhere::Version::GetCurrentVersion().VersionNumber()
                   : interim_index_target_version_;
    }

    void
    set_interim_index_target_version(int32_t target_version) {
        interim_index_target_version_ = target_version;
    }

    void
    set_sub_dim(int64_t sub_dim) {
        sub_dim_ = sub_dim;
    }

    int64_t
    get_sub_dim() const {
        return sub_dim_;
    }

    void
    set_refine_ratio(float refine_ratio) {
        refine_ratio_ = refine_ratio;
    }

    void
    set_build_ratio(float build_ratio) {
        build_ratio_ = build_ratio;
    }

    float
    get_build_ratio() const {
        return build_ratio_;
    }

    // Fraction of the knowhere build thread pool that a single growing
    // segment interim index build may use
    // (queryNode.segcore.interimIndex.growingBuildThreadRate). 0 keeps the
    // build single threaded, which is the legacy behavior. Resolved against
    // the live pool size in VectorFieldIndexing::get_build_params.
    void
    set_growing_index_build_thread_rate(float rate) {
        growing_index_build_thread_rate_.store(rate);
    }

    float
    get_growing_index_build_thread_rate() const {
        return growing_index_build_thread_rate_.load();
    }

    // FM-index count-first guard threshold (queryNode.fmindexCostRatio):
    // accelerate a pattern through FMINDEX iff
    // occ x sa_sample_rate < ratio x total_tokens. Default 0.001 is the
    // conservative end of the measured enumeration/scan crossover — see
    // FMIndex::ShouldUseOp.
    void
    set_fmindex_cost_ratio(float ratio) {
        AssertInfo(ratio > 0.0f && ratio <= 1.0f,
                   "fmindex cost ratio must be in (0, 1], got {}",
                   ratio);
        fmindex_cost_ratio_ = ratio;
    }

    float
    get_fmindex_cost_ratio() const {
        return fmindex_cost_ratio_;
    }

    int64_t
    get_refine_ratio() const {
        return refine_ratio_;
    }

    void
    set_dense_vector_intermin_index_type(const std::string index_type) {
        if (!(valid_dense_vector_index_type.find(index_type) !=
              valid_dense_vector_index_type.end())) {
            ThrowInfo(ErrorCode::ConfigInvalid,
                      "fail to set dense vector index type.");
        }
        dense_index_type_ = index_type;
    }

    std::string
    get_dense_vector_intermin_index_type() const {
        return dense_index_type_;
    }

    void
    set_sparse_interim_index_algos(std::string ip_algo, std::string bm25_algo) {
        // Validate both before publishing either setting. These are startup
        // settings, and must not silently turn an invalid override into a
        // failed cold build followed by brute-force fallback.
        for (const auto* algo : {&ip_algo, &bm25_algo}) {
            if (!algo->empty() && valid_sparse_index_algos_.count(*algo) == 0) {
                ThrowInfo(ConfigInvalid,
                          "unsupported sparse interim index algorithm: {}",
                          *algo);
            }
            if (*algo == "SINDI" && get_interim_index_version() < 10) {
                ThrowInfo(ConfigInvalid,
                          "sparse interim index algorithm SINDI requires "
                          "targetIndexVersion >= 10, resolved version is {}",
                          get_interim_index_version());
            }
        }
        sparse_ip_index_algo_ = std::move(ip_algo);
        sparse_bm25_index_algo_ = std::move(bm25_algo);
    }

    const std::string&
    get_sparse_ip_interim_index_algo() const {
        return sparse_ip_index_algo_;
    }

    const std::string&
    get_sparse_bm25_interim_index_algo() const {
        return sparse_bm25_index_algo_;
    }

    void
    set_refine_quant_type(const std::string& refine_type) {
        if (refine_type == "NONE") {
            refine_type_ = knowhere::RefineType::DATA_VIEW;
        } else if (refine_type == "BFLOAT16") {
            refine_type_ = knowhere::RefineType::BFLOAT16_QUANT;
        } else if (refine_type == "FLOAT16") {
            refine_type_ = knowhere::RefineType::FLOAT16_QUANT;
        } else if (refine_type == "UINT8") {
            refine_type_ = knowhere::RefineType::UINT8_QUANT;
        } else {
            ThrowInfo(Unsupported,
                      "unsupported refine type for intermin index.");
        }
    }

    knowhere::RefineType
    get_refine_quant_type() const {
        return refine_type_;
    }

    void
    set_refine_with_quant_flag(bool flag) {
        refine_with_quant_flag_ = flag;
    }

    bool
    get_refine_with_quant_flag() const {
        return refine_with_quant_flag_;
    }

    void
    set_enable_geometry_cache(bool enable_geometry_cache) {
        enable_geometry_cache_ = enable_geometry_cache;
    }

    bool
    get_enable_geometry_cache() const {
        return enable_geometry_cache_;
    }

    void
    set_enable_async_growing_index_build(bool value) {
        enable_async_growing_index_build_.store(value,
                                                std::memory_order_relaxed);
    }

    bool
    get_enable_async_growing_index_build() const {
        return enable_async_growing_index_build_.load(
            std::memory_order_relaxed);
    }

    void
    set_async_growing_index_finalize_budget_ms(int64_t value) {
        async_growing_index_finalize_budget_ms_.store(
            value, std::memory_order_relaxed);
    }

    int64_t
    get_async_growing_index_finalize_budget_ms() const {
        return async_growing_index_finalize_budget_ms_.load(
            std::memory_order_relaxed);
    }

    void
    set_async_growing_index_catchup_deadline_ms(int64_t value) {
        async_growing_index_catchup_deadline_ms_.store(
            value, std::memory_order_relaxed);
    }

    int64_t
    get_async_growing_index_catchup_deadline_ms() const {
        return async_growing_index_catchup_deadline_ms_.load(
            std::memory_order_relaxed);
    }

    void
    set_growing_index_build_pool_ratio(float ratio) {
        growing_index_build_pool_ratio_ = ratio;
    }

    float
    get_growing_index_build_pool_ratio() const {
        return growing_index_build_pool_ratio_;
    }

    void
    set_prefer_field_data_when_index_has_raw_data(bool value) {
        prefer_field_data_when_index_has_raw_data_ = value;
    }

    bool
    get_prefer_field_data_when_index_has_raw_data() const {
        return prefer_field_data_when_index_has_raw_data_;
    }

    void
    set_lazy_index_slot_enabled(bool value) {
        lazy_index_slot_enabled_.store(value, std::memory_order_relaxed);
    }

    bool
    get_lazy_index_slot_enabled() const {
        return lazy_index_slot_enabled_.load(std::memory_order_relaxed);
    }

    void
    set_lazy_column_group_enabled(bool value) {
        lazy_column_group_enabled_.store(value, std::memory_order_relaxed);
    }

    bool
    get_lazy_column_group_enabled() const {
        return lazy_column_group_enabled_.load(std::memory_order_relaxed);
    }

    void
    set_reject_remote_vector_output(bool value) {
        reject_remote_vector_output_.store(value, std::memory_order_relaxed);
    }

    bool
    get_reject_remote_vector_output() const {
        return reject_remote_vector_output_.load(std::memory_order_relaxed);
    }

    void
    set_evictable_defaults(bool scalar_field,
                           bool vector_field,
                           bool scalar_index,
                           bool vector_index) {
        evictable_scalar_field_.store(scalar_field, std::memory_order_relaxed);
        evictable_vector_field_.store(vector_field, std::memory_order_relaxed);
        evictable_scalar_index_.store(scalar_index, std::memory_order_relaxed);
        evictable_vector_index_.store(vector_index, std::memory_order_relaxed);
    }

    bool
    get_evictable_default(bool is_vector, bool is_index) const {
        if (is_vector) {
            return is_index
                       ? evictable_vector_index_.load(std::memory_order_relaxed)
                       : evictable_vector_field_.load(
                             std::memory_order_relaxed);
        }
        return is_index
                   ? evictable_scalar_index_.load(std::memory_order_relaxed)
                   : evictable_scalar_field_.load(std::memory_order_relaxed);
    }

    static constexpr int64_t kDefaultMaxGroupByGroups = 100000;

    int64_t
    get_max_group_by_groups() const {
        return max_group_by_groups_;
    }

    void
    set_max_group_by_groups(int64_t v) {
        max_group_by_groups_ = v;
    }

    void
    set_interim_index_mem_expansion_rate(float rate) {
        interim_index_mem_expansion_rate_ = rate;
    }

    float
    get_interim_index_mem_expansion_rate() const {
        return interim_index_mem_expansion_rate_;
    }

    void
    set_enable_gis_split_fusion(bool value) {
        enable_gis_split_fusion_ = value;
    }

    bool
    get_enable_gis_split_fusion() const {
        return enable_gis_split_fusion_;
    }

    // How long a growing text index may keep inserted rows uncommitted (and
    // so invisible to text match) before an insert or query commits them. A
    // query that must see such rows commits them at once.
    // Read when a growing segment creates the index.
    void
    set_growing_text_commit_interval_ms(int64_t interval_ms) {
        growing_text_commit_interval_ms_ = interval_ms;
    }

    int64_t
    get_growing_text_commit_interval_ms() const {
        return growing_text_commit_interval_ms_;
    }

 private:
    inline static const std::unordered_set<std::string>
        valid_dense_vector_index_type = {
            knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC,
            knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR,
    };
    inline static const std::unordered_set<std::string>
        valid_sparse_index_algos_ = {"TAAT_NAIVE",
                                     "DAAT_WAND",
                                     "DAAT_MAXSCORE",
                                     "BLOCK_MAX_WAND",
                                     "BLOCK_MAX_MAXSCORE",
                                     "SINDI"};
    inline static std::string sparse_ip_index_algo_;
    inline static std::string sparse_bm25_index_algo_;
    inline static bool enable_interim_segment_index_ = false;
    inline static int32_t interim_index_target_version_ = -1;
    inline static int64_t chunk_rows_ = 32 * 1024;
    inline static int64_t growing_text_commit_interval_ms_ = 200;
    inline static int64_t nlist_ = 100;
    inline static int64_t nprobe_ = 4;
    inline static int64_t sub_dim_ = 2;
    inline static float refine_ratio_ = 3.0;
    inline static float build_ratio_ = 0.1;
    inline static std::atomic<float> growing_index_build_thread_rate_{0.0f};
    // FM-index guard threshold; overridden from queryNode.fmindexCostRatio.
    inline static float fmindex_cost_ratio_ = 0.001f;
    inline static std::string dense_index_type_ =
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC;
    inline static knowhere::RefineType refine_type_ =
        knowhere::RefineType::DATA_VIEW;
    inline static bool refine_with_quant_flag_ = false;
    inline static bool enable_geometry_cache_ = false;
    // Async first build of the growing interim index. The hot-updatable
    // source of truth: the Go config watcher stores here concurrently with
    // segment construction loading it, hence std::atomic. inline static so
    // it does not participate in SegcoreConfig's (defaulted) copy
    // constructor. The "a toggle only affects growing segments created
    // afterwards" contract is provided by GrowingIndexSet capturing these options
    // at segment construction, including for later schema reopen.
    inline static std::atomic<bool> enable_async_growing_index_build_{false};
    inline static std::atomic<int64_t> async_growing_index_finalize_budget_ms_{
        20};
    inline static std::atomic<int64_t> async_growing_index_catchup_deadline_ms_{
        30000};
    // Capacity ratio (x CPU) of the background build pool; mirrors
    // queryNode.segcore.interimIndex.buildParallelRate so this layer never
    // out-submits the knowhere build pool. inline static because the pool is
    // process-global: only default_config()'s value is ever read, and only
    // once, snapshotted at first use of the pool (the param is
    // refreshable:false, so a per-segment copy would be dead weight).
    inline static float growing_index_build_pool_ratio_ = 0.5f;
    inline static bool enable_gis_split_fusion_ = false;
    inline static bool prefer_field_data_when_index_has_raw_data_ = false;
    inline static std::atomic<bool> lazy_index_slot_enabled_ = false;
    inline static std::atomic<bool> lazy_column_group_enabled_ = false;
    inline static std::atomic<bool> reject_remote_vector_output_ = false;
    inline static std::atomic<bool> evictable_scalar_field_{true};
    inline static std::atomic<bool> evictable_vector_field_{true};
    inline static std::atomic<bool> evictable_scalar_index_{true};
    inline static std::atomic<bool> evictable_vector_index_{true};
    inline static float interim_index_mem_expansion_rate_ = 1.15f;
    inline static int64_t max_group_by_groups_ = kDefaultMaxGroupByGroups;
};

}  // namespace milvus::segcore
