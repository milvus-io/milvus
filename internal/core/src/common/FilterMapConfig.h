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

#include <cstddef>
#include <cstdint>
#include <optional>

namespace milvus {

// Producer policy for Adaptive Sparse Bitset filtering.
// Consumers inspect TargetBitmap::is_enumerable_filtered() independently of
// this switch. QueryConfig snapshots the validated startup defaults per query.
struct FilterMapConfig {
    bool enabled = false;
    int64_t min_rows = 50000;
    double max_ratio = 0.004;

    bool
    IsValid() const;

    // T = floor(N * max_ratio), independently per segment.
    // Returns std::nullopt when disabled or universe < min_rows (keep Dense).
    std::optional<size_t>
    ExceptionCap(size_t universe) const;
};

FilterMapConfig
GetDefaultFilterMapConfig();

bool
SetDefaultFilterMapConfig(const FilterMapConfig& config);

void
EnsureSparseBitsetDebugLoggerRegistered() noexcept;

}  // namespace milvus
