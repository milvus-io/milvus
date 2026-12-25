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

// Test-image only. Included by one translation unit behind an OFF-by-default
// CMake option. This gate never fabricates a cancellation error.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <optional>
#include <string>
#include <system_error>
#include <thread>
#include <utility>

#include "common/EasyAssert.h"

namespace milvus::exec::rrtest {
class ComputeCheckpoint {
 public:
    static std::optional<ComputeCheckpoint>
    Match(const std::string& trace,
          int64_t nq,
          int64_t segment,
          const std::string& span = {}) {
        const char* enabled = std::getenv("RR_NATIVE_COMPUTE_CHECKPOINT");
        if (!enabled || std::string(enabled) != "1" || nq <= 1 ||
            trace.size() != 32 ||
            trace.find_first_not_of("0123456789abcdef") != std::string::npos) {
            return std::nullopt;
        }
        const std::string root = "/tmp/milvus-rr19";
        const auto base = root + "/native-" + trace;
        std::ifstream config;
        if (span.size() == 16 &&
            span.find_first_not_of("0123456789abcdef") == std::string::npos) {
            config.open(base + "-" + span + "-" + std::to_string(segment) +
                        ".armed");
        }
        // External fixtures can arm a whole trace before the RPC starts.
        const bool scoped = config.is_open();
        if (!scoped)
            config.open(base + ".armed");
        if (!config)
            return std::nullopt;
        int64_t expected_nq = 0, expires = 0;
        if (!(config >> expected_nq >> expires))
            ThrowInfo(ErrorCode::ConfigInvalid,
                      "Malformed T14 native checkpoint config");
        auto now = std::chrono::system_clock::to_time_t(
            std::chrono::system_clock::now());
        if (expected_nq != nq || expires <= now)
            return std::nullopt;
        // A guard against a stranded test, not a cancellation performance SLA.
        auto remaining = std::min<int64_t>(expires - now, 45);
        std::string mode;
        if (config >> mode) {
            // Only Go can distinguish a hybrid branch from a plain Search
            // sharing the same caller trace and NQ.
            if (!scoped && (mode == "hybrid" || mode == "hybrid_branch"))
                return std::nullopt;
            if ((mode != "hybrid" && mode != "hybrid_branch") ||
                span.size() != 16 || span == "0000000000000000" ||
                span.find_first_not_of("0123456789abcdef") != std::string::npos)
                ThrowInfo(ErrorCode::ConfigInvalid,
                          "Invalid hybrid checkpoint or branch span");
        }
        return ComputeCheckpoint(
            mode == "hybrid_branch" ? root + "/hybrid" : root,
            trace,
            nq,
            segment,
            mode.empty() ? "" : span,
            scoped,
            std::chrono::steady_clock::now() + std::chrono::seconds(remaining));
    }

    void
    AfterFirstBatch(const std::function<bool()>& canceled) const {
        Event("entered", false);
        for (;;) {
            // Cancellation takes precedence over manual release. The caller
            // then executes the ordinary native cancellation check.
            if (canceled()) {
                Event("canceled", true);
                return;
            }
            std::error_code ec;
            const bool released =
                std::filesystem::exists(prefix_ + ".release", ec);
            if (ec) {
                ThrowInfo(ErrorCode::FileReadFailed,
                          "Cannot inspect T14 release marker: {}",
                          ec.message());
            }
            if (released) {
                Event("released", false);
                return;
            }
            if (std::chrono::steady_clock::now() >= deadline_)
                ThrowInfo(ErrorCode::ConfigInvalid,
                          "T14 native checkpoint lease expired");
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
    }

 private:
    ComputeCheckpoint(const std::string& root,
                      std::string trace,
                      int64_t nq,
                      int64_t segment,
                      const std::string& branch,
                      bool scoped,
                      std::chrono::steady_clock::time_point deadline)
        : trace_(std::move(trace)),
          nq_(nq),
          segment_(segment),
          branch_(branch),
          deadline_(deadline) {
        prefix_ = root + "/native-" + trace_ + "-" + std::to_string(segment_);
        if (scoped)
            prefix_ = root + "/native-" + trace_ + "-" + branch_ + "-" +
                      std::to_string(segment_);
        else if (!branch_.empty())
            prefix_ += "-" + branch_;
    }
    void
    Event(const std::string& state, bool canceled) const {
        const auto path = prefix_ + "." + state + ".json";
        static std::atomic<uint64_t> sequence{0};
        const auto temporary = path + ".tmp." + std::to_string(sequence++);
        std::ofstream out(temporary, std::ios::trunc);
        if (!out)
            ThrowInfo(ErrorCode::FileOpenFailed,
                      "Cannot write T14 native evidence");
        out << "{\"branch\":\"" << branch_ << "\",";
        out << "\"trace_id\":\"" << trace_ << "\",\"segment_id\":" << segment_
            << ",\"position\":\"between_vector_batches\",\"completed_queries\":"
               "1"
            << ",\"remaining_queries\":" << nq_ - 1
            << ",\"canceled\":" << (canceled ? "true" : "false") << "}\n";
        out.close();
        std::error_code ec;
        if (out)
            std::filesystem::rename(temporary, path, ec);
        if (!out || ec) {
            std::error_code cleanup;
            std::filesystem::remove(temporary, cleanup);
            ThrowInfo(ErrorCode::FileWriteFailed,
                      "Cannot publish T14 native evidence {}: {}; cleanup: {}",
                      path,
                      ec ? ec.message() : "flush failed",
                      cleanup.message());
        }
    }
    std::string trace_, prefix_;
    int64_t nq_, segment_;
    std::string branch_;
    std::chrono::steady_clock::time_point deadline_;
};
}  // namespace milvus::exec::rrtest
