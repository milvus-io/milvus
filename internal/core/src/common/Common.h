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

#pragma once

#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <limits>
#include <optional>
#include "common/Consts.h"
#include "storage/ThreadPool.h"

namespace milvus {

struct FilterMapConfig {
    bool enabled = false;
    int64_t min_rows = 50000;
    double max_ratio = 0.004;

    std::optional<size_t>
    ExceptionCap(size_t rows) const noexcept {
        if (!enabled || min_rows < 0 || rows < static_cast<size_t>(min_rows) ||
            rows > static_cast<size_t>(std::numeric_limits<int32_t>::max()) ||
            !std::isfinite(max_ratio) || max_ratio < 0.0 || max_ratio > 1.0) {
            return std::nullopt;
        }
        return static_cast<size_t>(
            std::floor(static_cast<double>(rows) * max_ratio));
    }
};

extern std::atomic<int64_t> FILE_SLICE_SIZE;
extern std::atomic<int64_t> EXEC_EVAL_EXPR_BATCH_SIZE;
extern std::atomic<bool> FILTER_MAP_ENABLED;
extern std::atomic<int64_t> FILTER_MAP_MIN_ROWS;
extern std::atomic<double> FILTER_MAP_MAX_RATIO;
extern std::atomic<int64_t> DELETE_DUMP_BATCH_SIZE;
extern std::atomic<bool> ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION;
extern std::atomic<bool> OPTIMIZE_EXPR_ENABLED;
extern std::atomic<bool> ENABLE_DRIVER_PREFETCH;
extern std::atomic<bool> JSON_KEY_STATS_ENABLED;
extern std::atomic<bool> GROWING_JSON_KEY_STATS_ENABLED;
extern std::atomic<bool> CONFIG_PARAM_TYPE_CHECK_ENABLED;
extern std::atomic<bool> ENABLE_PARQUET_STATS_SKIP_INDEX;

void
SetIndexSliceSize(const int64_t size);

void
SetLoadTransientBudgetBytes(int64_t bytes);

void
SetDefaultExecEvalExprBatchSize(int64_t val);

FilterMapConfig
GetDefaultFilterMapConfig() noexcept;

bool
SetDefaultFilterMapConfig(const FilterMapConfig& cfg);

void
SetDefaultDeleteDumpBatchSize(int64_t val);

void
SetDefaultOptimizeExprEnable(bool val);

void
SetDefaultDriverPrefetchEnable(bool val);

void
SetDefaultJSONKeyStatsEnable(bool val);

void
SetDefaultGrowingJSONKeyStatsEnable(bool val);

void
SetDefaultConfigParamTypeCheck(bool val);

void
SetDefaultEnableParquetStatsSkipIndex(bool val);

void
SetEnableLatestDeleteSnapshotOptimization(bool val);

void
SetLogLevel(const char* level);

}  // namespace milvus
