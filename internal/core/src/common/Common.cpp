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

#include "common/Common.h"

#include <string.h>

#include "common/Consts.h"
#include "gflags/gflags.h"
#include "glog/logging.h"
#include "log/Log.h"
#include "storage/EntryStreamUtils.h"
#include "tantivy-binding.h"

namespace milvus {

std::atomic<int64_t> FILE_SLICE_SIZE(DEFAULT_INDEX_FILE_SLICE_SIZE);
std::atomic<int64_t> EXEC_EVAL_EXPR_BATCH_SIZE(
    DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE);
std::atomic<bool> FILTER_MAP_ENABLED(false);
std::atomic<int64_t> FILTER_MAP_MIN_ROWS(50000);
std::atomic<double> FILTER_MAP_MAX_RATIO(0.004);
std::atomic<int64_t> DELETE_DUMP_BATCH_SIZE(DEFAULT_DELETE_DUMP_BATCH_SIZE);
std::atomic<bool> ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION(
    DEFAULT_ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION);
std::atomic<bool> OPTIMIZE_EXPR_ENABLED(DEFAULT_OPTIMIZE_EXPR_ENABLED);
std::atomic<bool> ENABLE_DRIVER_PREFETCH(DEFAULT_ENABLE_DRIVER_PREFETCH);

std::atomic<bool> JSON_KEY_STATS_ENABLED(DEFAULT_JSON_KEY_STATS_ENABLED);

std::atomic<bool> GROWING_JSON_KEY_STATS_ENABLED(
    DEFAULT_GROWING_JSON_KEY_STATS_ENABLED);
std::atomic<bool> CONFIG_PARAM_TYPE_CHECK_ENABLED(
    DEFAULT_CONFIG_PARAM_TYPE_CHECK_ENABLED);
std::atomic<bool> ENABLE_PARQUET_STATS_SKIP_INDEX(
    DEFAULT_ENABLE_PARQUET_STATS_SKIP_INDEX);

void
SetIndexSliceSize(const int64_t size) {
    FILE_SLICE_SIZE.store(size << 20);
    LOG_INFO("set config index slice size (byte): {}", FILE_SLICE_SIZE.load());
}

void
SetLoadTransientBudgetBytes(int64_t bytes) {
    if (bytes < 0) {
        LOG_WARN("ignore invalid load transient budget bytes: {}", bytes);
        return;
    }
    storage::TransientMemoryBudget::SetLoadTransientBudgetBytes(
        static_cast<size_t>(bytes));
    LOG_INFO("set load transient budget bytes: {}", bytes);
}

void
SetDefaultExecEvalExprBatchSize(int64_t val) {
    EXEC_EVAL_EXPR_BATCH_SIZE.store(val);
    LOG_INFO("set default expr eval batch size: {}",
             EXEC_EVAL_EXPR_BATCH_SIZE.load());
}

FilterMapConfig
GetDefaultFilterMapConfig() noexcept {
    return FilterMapConfig{
        FILTER_MAP_ENABLED.load(std::memory_order_relaxed),
        FILTER_MAP_MIN_ROWS.load(std::memory_order_relaxed),
        FILTER_MAP_MAX_RATIO.load(std::memory_order_relaxed),
    };
}

bool
SetDefaultFilterMapConfig(const FilterMapConfig& cfg) {
    if (cfg.min_rows < 0 || !std::isfinite(cfg.max_ratio) ||
        cfg.max_ratio < 0.0 || cfg.max_ratio > 1.0) {
        LOG_WARN(
            "reject invalid filterMap config: enabled={}, minRows={}, "
            "maxRatio={}",
            cfg.enabled,
            cfg.min_rows,
            cfg.max_ratio);
        return false;
    }
    FILTER_MAP_MIN_ROWS.store(cfg.min_rows, std::memory_order_relaxed);
    FILTER_MAP_MAX_RATIO.store(cfg.max_ratio, std::memory_order_relaxed);
    FILTER_MAP_ENABLED.store(cfg.enabled, std::memory_order_release);
    LOG_INFO(
        "set default filterMap config: enabled={}, minRows={}, maxRatio={}",
        cfg.enabled,
        cfg.min_rows,
        cfg.max_ratio);
    return true;
}

void
SetDefaultDeleteDumpBatchSize(int64_t val) {
    DELETE_DUMP_BATCH_SIZE.store(val);
    LOG_INFO("set default delete dump batch size: {}",
             DELETE_DUMP_BATCH_SIZE.load());
}

void
SetDefaultOptimizeExprEnable(bool val) {
    OPTIMIZE_EXPR_ENABLED.store(val);
    LOG_INFO("set default optimize expr enabled: {}",
             OPTIMIZE_EXPR_ENABLED.load());
}

void
SetDefaultDriverPrefetchEnable(bool val) {
    ENABLE_DRIVER_PREFETCH.store(val);
    LOG_INFO("set default driver prefetch enabled: {}",
             ENABLE_DRIVER_PREFETCH.load());
}

void
SetDefaultJSONKeyStatsEnable(bool val) {
    JSON_KEY_STATS_ENABLED.store(val);
    LOG_INFO("set default json key stats enabled: {}",
             JSON_KEY_STATS_ENABLED.load());
}

void
SetDefaultGrowingJSONKeyStatsEnable(bool val) {
    GROWING_JSON_KEY_STATS_ENABLED.store(val);
    LOG_INFO("set default growing json key index enable: {}",
             GROWING_JSON_KEY_STATS_ENABLED.load());
}

void
SetDefaultConfigParamTypeCheck(bool val) {
    CONFIG_PARAM_TYPE_CHECK_ENABLED.store(val);
    LOG_INFO("set default config param type check enabled: {}",
             CONFIG_PARAM_TYPE_CHECK_ENABLED.load());
}

void
SetDefaultEnableParquetStatsSkipIndex(bool val) {
    ENABLE_PARQUET_STATS_SKIP_INDEX.store(val);
    LOG_INFO("set default enable parquet stats: {}",
             ENABLE_PARQUET_STATS_SKIP_INDEX.load());
}

void
SetEnableLatestDeleteSnapshotOptimization(bool val) {
    ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.store(val);
    LOG_INFO("set default enable latest delete snapshot optimization: {}",
             ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.load());
}

void
SetLogLevel(const char* level) {
    LOG_INFO("set log level: {}", level);
    if (strcmp(level, "debug") == 0) {
        gflags::SetCommandLineOption("minloglevel", "0");
        gflags::SetCommandLineOption("v", "5");
    } else if (strcmp(level, "trace") == 0) {
        gflags::SetCommandLineOption("minloglevel", "0");
        gflags::SetCommandLineOption("v", "6");
    } else {
        gflags::SetCommandLineOption("v", "4");
        if (strcmp(level, "info") == 0) {
            gflags::SetCommandLineOption("minloglevel", "0");
        } else if (strcmp(level, "warn") == 0) {
            gflags::SetCommandLineOption("minloglevel", "1");
        } else if (strcmp(level, "error") == 0) {
            gflags::SetCommandLineOption("minloglevel", "2");
        }
    }
    tantivy_set_log_level(level);
}

}  // namespace milvus
