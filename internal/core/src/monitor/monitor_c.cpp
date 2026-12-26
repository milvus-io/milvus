// Copyright (C) 2019-2023 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License.

#include <stdlib.h>
#include <string.h>
#include <algorithm>
#include <mutex>
#include <string>

#include "cachinglayer/Metrics.h"
#include "common/CGoCatch.h"
#include "common/FastMem.h"
#include "common/init_c.h"
#include "common/PrometheusClient.h"
#include "monitor_c.h"
#include "cachinglayer/LoadAdmissionController.h"
#include "cachinglayer/LoadAdmissionMetrics.h"

namespace {
// UpdateMetrics publishes one snapshot as separate gauges. Serialize both readers.
std::mutex scrape_mutex;
}  // namespace

CLoadAdmissionPressure
GetLoadAdmissionPressure() {
    try {
        std::unique_lock lock(scrape_mutex, std::try_to_lock);
        if (!lock.owns_lock()) {
            return {};
        }
        // Refresh queue ages even when no admission or scrape has occurred.
        milvus::cachinglayer::LoadAdmissionController::GetInstance()
            .UpdateMetrics();
        using namespace milvus::cachinglayer::monitor;
        const auto utilization = [](double used, double capacity) {
            return capacity > 0 ? used / capacity : 0.0;
        };
        const auto bytes =
            utilization(internal_load_admission_reserved_bytes.Value(),
                        internal_load_admission_capacity_bytes.Value());
        const auto slots =
            utilization(internal_load_admission_reserved_slots.Value(),
                        internal_load_admission_capacity_slots.Value());
        const auto oldest = std::max(
            {internal_load_admission_oldest_wait_seconds_urgent.Value(),
             internal_load_admission_oldest_wait_seconds_high.Value(),
             internal_load_admission_oldest_wait_seconds_low.Value()});
        return {std::max(bytes, slots), oldest, true};
    }
    CGO_CATCH_AND_LOG("GetLoadAdmissionPressure")
    return {};
}

char*
GetCoreMetrics() {
    // Returns NULL on failure. The Go caller converts with C.GoString, which
    // maps NULL to "" — metrics gathering degrades gracefully instead of an
    // exception crossing the C boundary and terminating the process. Mirrors
    // GetKnowhereMetrics in segcore/metrics_c.cpp.
    try {
        std::lock_guard lock(scrape_mutex);
        milvus::cachinglayer::LoadAdmissionController::GetInstance()
            .UpdateMetrics();
        UpdateArrowIOThreadPoolMetrics();
        static_cast<void>(milvus::cachinglayer::monitor::
                              collect_cache_shard_disk_usage_stats());
        auto str = milvus::monitor::getPrometheusClient().GetMetrics();
        auto len = str.length();
        char* res = static_cast<char*>(malloc(len + 1));
        if (res == nullptr) {
            return nullptr;
        }
        milvus::fastmem::FastMemcpy(res, str.data(), len);
        res[len] = '\0';
        return res;
    }
    CGO_CATCH_AND_LOG("GetCoreMetrics")
    return nullptr;
}
