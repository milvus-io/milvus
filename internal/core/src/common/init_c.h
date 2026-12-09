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

#ifdef __cplusplus
extern "C" {
#endif

#include <stdint.h>
#include <stdbool.h>

#include "common/type_c.h"

void
InitCpuNum(const int);

void
SetIndexSliceSize(const int64_t);

void
SetLoadTransientBudgetBytes(int64_t bytes);

void
SetLoadAdmissionSlots(int64_t slots);

void
SetHighPriorityThreadCoreCoefficient(const float);

void
SetMiddlePriorityThreadCoreCoefficient(const float);

void
SetLowPriorityThreadCoreCoefficient(const float);

void
SetThreadPoolMaxThreadsSize(const int);

void
SetDefaultExprEvalBatchSize(int64_t val);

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

// dynamic update segcore params
void
SetLogLevel(const char* level);

void
InitTrace(CTraceConfig* config);

void
SetTrace(CTraceConfig* config);

// OpenSSL FIPS status
void
LogOpenSSLFIPSStatus();

// Optional foreground extraction cache for Growing JSON integer predicates.
void
SetGrowingJsonPathCacheConfig(bool enabled,
                              int64_t max_bytes,
                              int64_t idle_seconds);

// Expr result cache
void
SetExprResCacheEnable(bool val);

// Independent of cache backend configuration; changing these settings does
// not clear cached results. Invalid limits disable single-flight only.
bool
SetExprResCacheSingleFlightConfig(bool enabled,
                                  int64_t max_wait_ms,
                                  int64_t max_flights,
                                  int64_t max_waiters,
                                  int64_t max_waiters_per_key);

void
SetExprResCacheConfig(const char* mode,            // "memory" or "disk"
                      const char* disk_base_path,  // disk mode: file path
                      int64_t materialization_max_bytes,
                      int64_t mem_max_bytes,
                      bool compression_enabled,
                      int32_t admission_threshold,
                      int64_t mem_min_eval_duration_us,
                      int64_t disk_max_bytes,
                      int64_t disk_max_file_size,
                      int64_t disk_min_eval_duration_us);

void
UpdateArrowIOThreadPoolMetrics();

// Target average byte size of one field-data cell. Row groups are
// packed into cells so that rgs_per_cell * avg_row_group_size ≈ this value.
void
SetLoadFieldDataCellTargetSizeBytes(int64_t bytes);

// Updates the async-read default for supported field-data and index loaders.
CStatus
SetLoadAsyncReadEnabled(bool enabled);

// Sets a positive async executor worker limit without creating an unused pool.
// Resizes an existing pool in place; reports invalid values or resize failures.
CStatus
SetLoadExecutorThreads(int threads);

// Startup-only CPU queue implementation selection; configure before pool creation.
void
SetLoadSequenceQueueEnabled(bool enabled);

// CPU task weights; non-positive values restore 32:8:1.
void
SetLoadSchedulingWeights(int urgent, int high, int low);

// Returns the effective worker limit, including before first executor use.
int
GetLoadExecutorThreads();

// Target estimated-byte threshold for one Storage V3 field-data async read window.
// The value must be positive; non-positive values restore the process default.
// A window always contains at least one cell, so an oversized cell may exceed
// the configured threshold.
void
SetLoadFieldDataReadWindowSizeBytes(int64_t bytes);

// Returns the effective Storage V3 field-data async read-window threshold in bytes.
int64_t
GetLoadFieldDataReadWindowSizeBytes();

#ifdef __cplusplus
};
#endif
