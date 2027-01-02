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

#include <stdlib.h>
#include <string.h>
#include <chrono>
#include <exception>
#include <mutex>
#include <string>

#include "cachinglayer/Manager.h"
#include "common/CGoCatch.h"
#include "common/EasyAssert.h"
#include "log/Log.h"
#include "monitor/Monitor.h"
#include "common/FastMem.h"
#include "config/ConfigKnowhere.h"
#include "glog/logging.h"
#include "log/Log.h"
#include "pthread.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/segcore_init_c.h"
#include "storage/PrefetchThreadPool.h"

namespace milvus::segcore {

std::once_flag close_glog_once;

extern "C" void
SegcoreInit(const char* conf_file) {
    // Mirrors IndexBuilderInit: a config exception here (bad conf file) must
    // not cross the C ABI and terminate the process; log and keep defaults.
    try {
        milvus::config::KnowhereInitImpl(conf_file);
    }
    CGO_CATCH_AND_LOG("SegcoreInit")
    // Ring-3 observability: count every exception that reaches the cgo
    // boundary without a typed error code (it collapses to
    // UnexpectedError/2001). A shrinking rate means explicit classification
    // coverage is improving; a spike points at an unclassified throw site.
    milvus::RegisterUntypedCgoExceptionObserver([](const char* what) {
        milvus::monitor::internal_cgo_untyped_exception_total.Increment();
        LOG_WARN(
            "untyped exception crossed the cgo boundary (error code "
            "collapsed to UnexpectedError): {}",
            what);
    });
}

// TODO merge small index config into one config map, including enable/disable small_index
extern "C" void
SegcoreSetChunkRows(const int64_t value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_chunk_rows(value);
}

extern "C" void
SegcoreSetEnableInterminSegmentIndex(const bool value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_enable_interim_segment_index(value);
}

extern "C" CStatus
SegcoreSetInterimIndexTargetVersion(const int64_t target_version) {
    try {
        const int64_t current_version =
            knowhere::Version::GetCurrentVersion().VersionNumber();
        if (target_version != -1 &&
            !knowhere::Version::VersionSupport(
                knowhere::Version(static_cast<int32_t>(target_version)))) {
            ThrowInfo(ConfigInvalid,
                      "interim index target version {} is not supported by "
                      "Knowhere (current {}, maximum {})",
                      target_version,
                      current_version,
                      knowhere::Version::GetMaximumVersion().VersionNumber());
        }

        SegcoreConfig::default_config().set_interim_index_target_version(
            static_cast<int32_t>(target_version));
        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

extern "C" void
SegcoreSetEnableGeometryCache(const bool value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_enable_geometry_cache(value);
}

extern "C" void
SegcoreSetEnableGISSplitFusion(const bool value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_enable_gis_split_fusion(value);
}

extern "C" void
SegcoreSetVisibilityFilterEnabled(const bool value) {
    // Deprecated compatibility shim: row visibility filtering is always
    // enforced and this value is ignored. The symbol survives so callers
    // built against the v3.0.0 interface keep linking; the Go side rejects
    // `false` at querynode startup before this could ever matter.
    (void)value;
}

extern "C" void
SegcoreSetPreferFieldDataWhenIndexHasRawData(const bool value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_prefer_field_data_when_index_has_raw_data(value);
}

extern "C" void
SegcoreSetLazyIndexSlotEnabled(const bool value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_lazy_index_slot_enabled(value);
}

extern "C" void
SegcoreSetLazyColumnGroupEnabled(const bool value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_lazy_column_group_enabled(value);
}

extern "C" bool
SegcoreGetLazyColumnGroupEnabled() {
    return milvus::segcore::SegcoreConfig::default_config()
        .get_lazy_column_group_enabled();
}

extern "C" void
SegcoreSetNlist(const int64_t value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_nlist(value);
}

extern "C" void
SegcoreSetFMIndexCostRatio(const float value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_fmindex_cost_ratio(value);
}

extern "C" void
SegcoreSetNprobe(const int64_t value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_nprobe(value);
}

extern "C" CStatus
SegcoreSetDenseVectorInterminIndexType(const char* value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    try {
        config.set_dense_vector_intermin_index_type(std::string(value));
        auto status = CStatus();
        status.error_code = Success;
        status.error_msg = "";
        return status;
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

extern "C" CStatus
SegcoreSetSparseInterimIndexAlgorithms(const char* ip_algo,
                                       const char* bm25_algo) {
    try {
        SegcoreConfig::default_config().set_sparse_interim_index_algos(
            ip_algo, bm25_algo);
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

extern "C" CStatus
SegcoreSetDenseVectorInterminIndexRefineQuantType(const char* value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    try {
        config.set_refine_quant_type(std::string(value));
        auto status = CStatus();
        status.error_code = Success;
        status.error_msg = "";
        return status;
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

extern "C" void
SegcoreSetDenseVectorInterminIndexRefineWithQuantFlag(const bool value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_refine_with_quant_flag(value);
}

extern "C" void
SegcoreSetInterimIndexMemExpansionRate(const float value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_interim_index_mem_expansion_rate(value);
}

extern "C" void
SegcoreSetMaxGroupByGroups(const int64_t value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_max_group_by_groups(value);
}

extern "C" void
SegcoreSetSubDim(const int64_t value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_sub_dim(value);
}

extern "C" void
SegcoreSetRefineRatio(const float value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_refine_ratio(value);
}

extern "C" void
SegcoreSetIndexBuildRatio(const float value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_build_ratio(value);
}

// The KnowhereInit*ThreadPool calls below ThrowInfo(ConfigInvalid) on a bad
// value; the Go callers (querynode init and paramtable callbacks) have no
// error channel, so an escaping exception would cross the C ABI and
// terminate the process. Swallow and log, keeping the previous pool size.
extern "C" void
SegcoreSetGrowingIndexBuildThreadRate(const float value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_growing_index_build_thread_rate(value);
}

extern "C" void
SegcoreSetEnableAsyncGrowingIndexBuild(const bool value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_enable_async_growing_index_build(value);
}

extern "C" void
SegcoreSetAsyncGrowingIndexFinalizeBudgetMs(const int64_t value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_async_growing_index_finalize_budget_ms(value);
}

extern "C" void
SegcoreSetAsyncGrowingIndexCatchupDeadlineMs(const int64_t value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_async_growing_index_catchup_deadline_ms(value);
}

extern "C" void
SegcoreSetGrowingIndexBuildPoolRatio(const float value) {
    milvus::segcore::SegcoreConfig& config =
        milvus::segcore::SegcoreConfig::default_config();
    config.set_growing_index_build_pool_ratio(value);
}

extern "C" void
SegcoreSetKnowhereBuildThreadPoolNum(const uint32_t num_threads) {
    try {
        milvus::config::KnowhereInitBuildThreadPool(num_threads);
    }
    CGO_CATCH_AND_LOG("SegcoreSetKnowhereBuildThreadPoolNum")
}

extern "C" void
SegcoreSetKnowhereSearchThreadPoolNum(const uint32_t num_threads) {
    try {
        milvus::config::KnowhereInitSearchThreadPool(num_threads);
    }
    CGO_CATCH_AND_LOG("SegcoreSetKnowhereSearchThreadPoolNum")
}

extern "C" void
SegcoreSetKnowhereFetchThreadPoolNum(const uint32_t num_threads) {
    try {
        milvus::config::KnowhereInitFetchThreadPool(num_threads);
    }
    CGO_CATCH_AND_LOG("SegcoreSetKnowhereFetchThreadPoolNum")
}

extern "C" void
SegcoreSetPrefetchThreadPoolNum(const uint32_t num_threads) {
    try {
        milvus::SetPrefetchThreadPoolSize(num_threads);
    }
    CGO_CATCH_AND_LOG("SegcoreSetPrefetchThreadPoolNum")
}

extern "C" void
SegcoreSetKnowhereGpuMemoryPoolSize(const uint32_t init_size,
                                    const uint32_t max_size) {
    try {
        milvus::config::KnowhereInitGPUMemoryPool(init_size, max_size);
    }
    CGO_CATCH_AND_LOG("SegcoreSetKnowhereGpuMemoryPoolSize")
}

// return value must be freed by the caller
extern "C" char*
SegcoreSetSimdType(const char* value) {
    // Returns NULL on failure, mirroring IndexBuilderSetSimdType: an invalid
    // common.simdType makes KnowhereSetSimdType ThrowInfo(ConfigInvalid), and
    // the Go caller has no error channel, so an escaping exception would
    // cross the C ABI and terminate the QueryNode. Keep the default SIMD
    // type instead and log loudly.
    try {
        LOG_DEBUG("set config simd_type: {}", value);
        auto real_type = milvus::config::KnowhereSetSimdType(value);
        char* ret = reinterpret_cast<char*>(malloc(real_type.length() + 1));
        if (ret == nullptr) {
            return nullptr;
        }
        milvus::fastmem::FastMemcpy(ret, real_type.c_str(), real_type.length());
        ret[real_type.length()] = 0;
        return ret;
    }
    CGO_CATCH_AND_LOG("SegcoreSetSimdType")
    return nullptr;
}

extern "C" void
SegcoreEnableKnowhereScoreConsistency() {
    milvus::config::EnableKnowhereScoreConsistency();
}

namespace {
std::atomic<CInFilterDecisionFn> g_in_filter_decision_hook{nullptr};
}  // namespace

extern "C" void
SegcoreRegisterInFilterDecisionHook(CInFilterDecisionFn fn) {
    g_in_filter_decision_hook.store(fn, std::memory_order_release);
}

extern "C" bool
SegcoreEvaluateInFilterDecision(double filter_ratio,
                                int64_t segment_rows,
                                int64_t topk,
                                bool is_disk_index) {
    auto fn = g_in_filter_decision_hook.load(std::memory_order_acquire);
    return fn != nullptr && fn(filter_ratio, segment_rows, topk, is_disk_index);
}

extern "C" void
SegcoreCloseGlog() {
    std::call_once(close_glog_once, [&]() {
        if (google::IsGoogleLoggingInitialized()) {
            google::ShutdownGoogleLogging();
        }
    });
}

extern "C" int32_t
GetCurrentIndexVersion() {
    return milvus::config::GetCurrentIndexVersion();
}

extern "C" int32_t
GetMinimalIndexVersion() {
    return milvus::config::GetMinimalIndexVersion();
}

extern "C" int32_t
GetMaximumIndexVersion() {
    return milvus::config::GetMaximumIndexVersion();
}

extern "C" void
SetThreadName(const char* name) {
#ifdef __linux__
    pthread_setname_np(pthread_self(), name);
#elif __APPLE__
    pthread_setname_np(name);
#endif
}

extern "C" void
ConfigureTieredStorage(const CacheWarmupPolicy scalarFieldCacheWarmupPolicy,
                       const CacheWarmupPolicy vectorFieldCacheWarmupPolicy,
                       const CacheWarmupPolicy scalarIndexCacheWarmupPolicy,
                       const CacheWarmupPolicy vectorIndexCacheWarmupPolicy,
                       const bool scalarFieldEvictable,
                       const bool vectorFieldEvictable,
                       const bool scalarIndexEvictable,
                       const bool vectorIndexEvictable,
                       const int64_t memory_low_watermark_bytes,
                       const int64_t memory_high_watermark_bytes,
                       const int64_t memory_max_bytes,
                       const int64_t disk_low_watermark_bytes,
                       const int64_t disk_high_watermark_bytes,
                       const int64_t disk_max_bytes,
                       const bool storage_usage_tracking_enabled,
                       const bool eviction_enabled,
                       const int64_t cache_touch_window_ms,
                       const bool background_eviction_enabled,
                       const int64_t eviction_interval_ms,
                       const int64_t cache_cell_unaccessed_survival_time,
                       const float overloaded_memory_threshold_percentage,
                       const float loading_resource_factor,
                       const float max_disk_usage_percentage,
                       const int64_t loading_timeout_ms,
                       const int64_t warmup_loading_timeout_ms,
                       const bool reject_remote_vector_output,
                       const uint32_t prefetch_pool_threads) {
    milvus::cachinglayer::Manager::ConfigureTieredStorage(
        {scalarFieldCacheWarmupPolicy,
         vectorFieldCacheWarmupPolicy,
         scalarIndexCacheWarmupPolicy,
         vectorIndexCacheWarmupPolicy},
        {memory_low_watermark_bytes,
         memory_high_watermark_bytes,
         memory_max_bytes,
         disk_low_watermark_bytes,
         disk_high_watermark_bytes,
         disk_max_bytes},
        storage_usage_tracking_enabled,
        eviction_enabled,
        {cache_touch_window_ms,
         background_eviction_enabled,
         eviction_interval_ms,
         cache_cell_unaccessed_survival_time,
         overloaded_memory_threshold_percentage,
         max_disk_usage_percentage,
         loading_resource_factor},
        std::chrono::milliseconds(loading_timeout_ms),
        std::chrono::milliseconds(warmup_loading_timeout_ms),
        prefetch_pool_threads);
    milvus::segcore::SegcoreConfig::default_config()
        .set_reject_remote_vector_output(reject_remote_vector_output);
    milvus::segcore::SegcoreConfig::default_config().set_evictable_defaults(
        scalarFieldEvictable,
        vectorFieldEvictable,
        scalarIndexEvictable,
        vectorIndexEvictable);
}

extern "C" void
UpdateTieredStorageConfig(const int64_t loading_timeout_ms,
                          const int64_t warmup_loading_timeout_ms,
                          const bool storage_usage_tracking_enabled,
                          const bool reject_remote_vector_output,
                          const CacheWarmupPolicy scalarFieldCacheWarmupPolicy,
                          const CacheWarmupPolicy vectorFieldCacheWarmupPolicy,
                          const CacheWarmupPolicy scalarIndexCacheWarmupPolicy,
                          const CacheWarmupPolicy vectorIndexCacheWarmupPolicy,
                          const bool scalarFieldEvictable,
                          const bool vectorFieldEvictable,
                          const bool scalarIndexEvictable,
                          const bool vectorIndexEvictable) {
    milvus::cachinglayer::Manager::UpdateConfig(
        std::chrono::milliseconds(loading_timeout_ms),
        std::chrono::milliseconds(warmup_loading_timeout_ms),
        storage_usage_tracking_enabled,
        {scalarFieldCacheWarmupPolicy,
         vectorFieldCacheWarmupPolicy,
         scalarIndexCacheWarmupPolicy,
         vectorIndexCacheWarmupPolicy});
    milvus::segcore::SegcoreConfig::default_config()
        .set_reject_remote_vector_output(reject_remote_vector_output);
    milvus::segcore::SegcoreConfig::default_config().set_evictable_defaults(
        scalarFieldEvictable,
        vectorFieldEvictable,
        scalarIndexEvictable,
        vectorIndexEvictable);
}

}  // namespace milvus::segcore
