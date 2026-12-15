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

#include "common/FilterMapConfig.h"

#include <cmath>
#include <mutex>
#include <stdexcept>

#include "bitset/sparse_policy.h"
#include "log/Log.h"

namespace milvus {
namespace {

std::mutex config_mutex;
FilterMapConfig default_config;
std::once_flag logger_once;

void
DefaultSparseBitsetDebugLog(const char* event,
                            const char* reason,
                            int64_t segment_id,
                            size_t universe,
                            size_t exception_count,
                            size_t exception_cap,
                            bool default_bit) {
    LOG_DEBUG(
        "[SparseBitset] event={} reason={} segment_id={} universe={} "
        "exceptions={} cap={} default_bit={}",
        event != nullptr ? event : "unknown",
        reason != nullptr ? reason : "unknown",
        segment_id,
        universe,
        exception_count,
        exception_cap,
        default_bit);
}

struct AutoRegisterSparseBitsetLogger {
    AutoRegisterSparseBitsetLogger() noexcept {
        EnsureSparseBitsetDebugLoggerRegistered();
    }
} auto_register_sparse_bitset_logger;

}  // namespace

void
EnsureSparseBitsetDebugLoggerRegistered() noexcept {
    std::call_once(logger_once, []() {
        if (bitset::GetSparseBitsetDebugLogger() == nullptr) {
            bitset::SetSparseBitsetDebugLogger(&DefaultSparseBitsetDebugLog);
        }
    });
}

bool
FilterMapConfig::IsValid() const {
    return min_rows >= 0 && std::isfinite(max_ratio) && max_ratio >= 0.0 &&
           max_ratio <= 1.0;
}

std::optional<size_t>
FilterMapConfig::ExceptionCap(size_t universe) const {
    if (!IsValid()) {
        throw std::invalid_argument("Invalid FilterMap producer policy");
    }
    if (!enabled || universe < static_cast<size_t>(min_rows)) {
        return std::nullopt;
    }
    return static_cast<size_t>(
        std::floor(static_cast<long double>(universe) * max_ratio));
}

FilterMapConfig
GetDefaultFilterMapConfig() {
    EnsureSparseBitsetDebugLoggerRegistered();
    std::lock_guard lock(config_mutex);
    return default_config;
}

bool
SetDefaultFilterMapConfig(const FilterMapConfig& config) {
    EnsureSparseBitsetDebugLoggerRegistered();
    if (!config.IsValid()) {
        return false;
    }
    std::lock_guard lock(config_mutex);
    default_config = config;
    return true;
}

}  // namespace milvus
