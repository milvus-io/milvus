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

#include "common/init_c.h"

#include <algorithm>
#include <cstddef>
#include <exception>
#include <mutex>
#include <string>

#include <arrow/io/interfaces.h>
#include <arrow/io/type_fwd.h>
#include <arrow/util/thread_pool.h>
#include <openssl/evp.h>

#include "common/CGoCatch.h"
#include "common/Common.h"
#include "common/Tracer.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/GrowingJsonPathCache.h"
#include "exec/expression/ExprCacheFlight.h"
#include "log/Log.h"
#include "monitor/Monitor.h"
#include "segcore/memory_planner.h"
#include "storage/LoadScheduling.h"
#include "storage/AsyncLoadExecutor.h"
#include "segcore/storagev2translator/GroupCTMeta.h"
#include "storage/LoadConfig.h"
#include "storage/ThreadPools.h"

std::once_flag traceFlag;
std::once_flag cpuNumFlag;
std::once_flag fipsFlag;

void
InitCpuNum(const int value) {
    std::call_once(cpuNumFlag, [value]() { milvus::InitCpuNum(value); });
}

void
SetIndexSliceSize(const int64_t size) {
    milvus::SetIndexSliceSize(size);
}

void
SetLoadTransientBudgetBytes(int64_t bytes) {
    milvus::SetLoadTransientBudgetBytes(bytes);
}

void
SetLoadAdmissionSlots(int64_t slots) {
    milvus::SetLoadAdmissionSlots(slots);
}

void
SetHighPriorityThreadCoreCoefficient(const float value) {
    milvus::SetHighPriorityThreadCoreCoefficient(value);
}

void
SetMiddlePriorityThreadCoreCoefficient(const float value) {
    milvus::SetMiddlePriorityThreadCoreCoefficient(value);
}

void
SetLowPriorityThreadCoreCoefficient(const float value) {
    milvus::SetLowPriorityThreadCoreCoefficient(value);
}

void
SetThreadPoolMaxThreadsSize(const int value) {
    milvus::SetThreadPoolMaxThreadsSize(value);
}

void
SetDefaultExprEvalBatchSize(int64_t val) {
    milvus::SetDefaultExecEvalExprBatchSize(val);
}

void
SetDefaultDeleteDumpBatchSize(int64_t val) {
    milvus::SetDefaultDeleteDumpBatchSize(val);
}

void
SetDefaultOptimizeExprEnable(bool val) {
    milvus::SetDefaultOptimizeExprEnable(val);
}

void
SetDefaultDriverPrefetchEnable(bool val) {
    milvus::SetDefaultDriverPrefetchEnable(val);
}

void
SetDefaultJSONKeyStatsEnable(bool val) {
    milvus::SetDefaultJSONKeyStatsEnable(val);
}

void
SetDefaultGrowingJSONKeyStatsEnable(bool val) {
    milvus::SetDefaultGrowingJSONKeyStatsEnable(val);
}

void
SetDefaultConfigParamTypeCheck(bool val) {
    milvus::SetDefaultConfigParamTypeCheck(val);
}

void
SetDefaultEnableParquetStatsSkipIndex(bool val) {
    milvus::SetDefaultEnableParquetStatsSkipIndex(val);
}

void
SetEnableLatestDeleteSnapshotOptimization(bool val) {
    milvus::SetEnableLatestDeleteSnapshotOptimization(val);
}

void
SetLogLevel(const char* level) {
    try {
        milvus::SetLogLevel(level);
    }
    CGO_CATCH_AND_LOG("SetLogLevel")
}

void
SetGrowingJsonPathCacheConfig(bool enabled,
                              int64_t max_bytes,
                              int64_t idle_seconds) {
    try {
        milvus::exec::GrowingJsonPathCache::Instance().Configure(
            enabled && max_bytes > 0 && idle_seconds > 0,
            max_bytes > 0 ? static_cast<size_t>(max_bytes) : 0,
            std::chrono::seconds(idle_seconds > 0 ? idle_seconds : 300));
    } catch (...) {
        // Configure disables admission before doing fallible optional work.
    }
}

void
SetExprResCacheEnable(bool val) {
    milvus::exec::ExprResCacheManager::SetEnabled(val);
}

bool
SetExprResCacheSingleFlightConfig(bool enabled,
                                  int64_t max_wait_ms,
                                  int64_t max_flights,
                                  int64_t max_waiters,
                                  int64_t max_waiters_per_key) {
    try {
        milvus::exec::ExprCacheFlightConfig config;
        config.enabled = enabled;
        config.max_wait_ms = max_wait_ms;
        config.max_flights = max_flights > 0 ? max_flights : 0;
        config.max_waiters = max_waiters > 0 ? max_waiters : 0;
        config.max_waiters_per_key =
            max_waiters_per_key > 0 ? max_waiters_per_key : 0;
        return milvus::exec::ExprResCacheManager::Instance()
            .Flights()
            .Configure(config);
    } catch (...) {
        // Never unwind across C; the caller reports a failed configuration.
        return false;
    }
}

void
SetExprResCacheConfig(const char* mode,
                      const char* disk_base_path,
                      int64_t materialization_max_bytes,
                      int64_t mem_max_bytes,
                      bool compression_enabled,
                      int32_t admission_threshold,
                      int64_t mem_min_eval_duration_us,
                      int64_t disk_max_bytes,
                      int64_t disk_max_file_size,
                      int64_t disk_min_eval_duration_us) {
    milvus::exec::CacheConfig config;
    std::string mode_value = mode == nullptr ? "" : std::string(mode);
    if (mode_value == "disk") {
        config.mode = milvus::exec::CacheMode::Disk;
    } else if (mode_value == "memory") {
        config.mode = milvus::exec::CacheMode::Memory;
    } else {
        LOG_WARN("invalid expr result cache mode '{}', disabling cache",
                 mode_value);
        milvus::exec::ExprResCacheManager::SetEnabled(false);
        return;
    }

    if (materialization_max_bytes <= 0 ||
        (config.mode == milvus::exec::CacheMode::Memory &&
         mem_max_bytes <= 0) ||
        (config.mode == milvus::exec::CacheMode::Disk &&
         (disk_max_bytes <= 0 || disk_max_file_size <= 0))) {
        LOG_WARN("invalid expr result cache size config, disabling cache");
        milvus::exec::ExprResCacheManager::SetEnabled(false);
        return;
    }

    config.disk_base_path =
        disk_base_path == nullptr ? std::string() : std::string(disk_base_path);
    config.materialization_max_bytes =
        static_cast<size_t>(materialization_max_bytes);
    config.mem_max_bytes = static_cast<size_t>(mem_max_bytes);
    config.compression_enabled = compression_enabled;
    if (admission_threshold < 1) {
        admission_threshold = 1;
    } else if (admission_threshold > 255) {
        admission_threshold = 255;
    }
    config.admission_threshold = static_cast<uint8_t>(admission_threshold);
    config.mem_min_eval_duration_us =
        mem_min_eval_duration_us < 0 ? 0 : mem_min_eval_duration_us;
    config.disk_max_bytes = static_cast<uint64_t>(disk_max_bytes);
    config.disk_max_file_size = static_cast<uint64_t>(disk_max_file_size);
    config.disk_min_eval_duration_us =
        disk_min_eval_duration_us < 0 ? 0 : disk_min_eval_duration_us;

    try {
        bool applied =
            milvus::exec::ExprResCacheManager::Instance().SetConfig(config);
        milvus::exec::ExprResCacheManager::SetEnabled(applied);
    } catch (const std::exception& e) {
        LOG_ERROR("exception swallowed at cgo boundary {}: {}",
                  "SetExprResCacheConfig",
                  e.what());
        milvus::exec::ExprResCacheManager::SetEnabled(false);
    } catch (...) {
        LOG_ERROR("unknown exception swallowed at cgo boundary {}",
                  "SetExprResCacheConfig");
        milvus::exec::ExprResCacheManager::SetEnabled(false);
    }
}

void
UpdateArrowIOThreadPoolMetrics() {
    auto capacity = arrow::io::GetIOThreadPoolCapacity();
    milvus::monitor::internal_arrow_io_pool_capacity_all.Set(capacity);

    auto* executor = arrow::io::default_io_context().executor();
    auto* thread_pool = dynamic_cast<arrow::internal::ThreadPool*>(executor);
    if (thread_pool == nullptr) {
        milvus::monitor::internal_arrow_io_pool_tasks_total_all.Set(-1);
        return;
    }

    auto tasks = thread_pool->GetNumTasks();
    milvus::monitor::internal_arrow_io_pool_tasks_total_all.Set(tasks);
}

void
SetLoadFieldDataCellTargetSizeBytes(int64_t bytes) {
    milvus::segcore::storagev2translator::SetCellTargetSizeBytes(bytes);
}

CStatus
SetLoadAsyncReadEnabled(const bool enabled) {
    try {
        milvus::storage::SetLoadAsyncReadEnabled(enabled);
        return milvus::SuccessCStatus();
    } catch (const std::exception& error) {
        return milvus::FailureCStatus(&error);
    } catch (...) {
        return milvus::FailureCStatus(milvus::UnexpectedError,
                                      "Failed to configure async load mode");
    }
}

CStatus
SetLoadExecutorThreads(const int threads) {
    try {
        milvus::storage::SetAsyncLoadThreadPoolSize(threads);
        return milvus::SuccessCStatus();
    } catch (const std::exception& error) {
        return milvus::FailureCStatus(&error);
    } catch (...) {
        return milvus::FailureCStatus(
            milvus::UnexpectedError, "Failed to configure async load executor");
    }
}

void
SetLoadSequenceQueueEnabled(bool enabled) {
    milvus::storage::SetLoadSequenceQueueEnabled(enabled);
}

void
SetLoadSchedulingWeights(int urgent, int high, int low) {
    milvus::storage::SetLoadSchedulingWeights(urgent, high, low);
}

int
GetLoadExecutorThreads() {
    return milvus::storage::GetAsyncLoadThreadPoolSize();
}

void
SetLoadFieldDataReadWindowSizeBytes(const int64_t bytes) {
    milvus::storage::SetLoadFieldDataReadWindowSizeBytes(bytes);
}

int64_t
GetLoadFieldDataReadWindowSizeBytes() {
    return milvus::storage::LoadFieldDataReadWindowSizeBytes();
}

void
LogOpenSSLFIPSStatus() {
    std::call_once(fipsFlag, []() {
        LOG_INFO("Milvus FIPS in OpenSSL: {}",
                 EVP_default_properties_is_fips_enabled(NULL) ? "enabled"
                                                              : "disabled");
    });
}

void
InitTrace(CTraceConfig* config) {
    auto traceConfig = milvus::tracer::TraceConfig{config->exporter,
                                                   config->sampleFraction,
                                                   config->jaegerURL,
                                                   config->otlpEndpoint,
                                                   config->otlpMethod,
                                                   config->otlpHeaders,
                                                   config->oltpSecure,
                                                   config->nodeID};
    try {
        std::call_once(
            traceFlag,
            [](const milvus::tracer::TraceConfig& c) {
                milvus::tracer::initTelemetry(c);
            },
            traceConfig);
    }
    CGO_CATCH_AND_LOG("InitTrace")
}

void
SetTrace(CTraceConfig* config) {
    auto traceConfig = milvus::tracer::TraceConfig{config->exporter,
                                                   config->sampleFraction,
                                                   config->jaegerURL,
                                                   config->otlpEndpoint,
                                                   config->otlpMethod,
                                                   config->otlpHeaders,
                                                   config->oltpSecure,
                                                   config->nodeID};
    try {
        milvus::tracer::initTelemetry(traceConfig);
    }
    CGO_CATCH_AND_LOG("SetTrace")
}
