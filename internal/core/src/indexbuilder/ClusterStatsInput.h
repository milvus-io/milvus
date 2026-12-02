// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <unordered_set>
#include <vector>

#include "common/EasyAssert.h"
#include "knowhere/comp/cluster_data.h"
#include "storage/ChunkManager.h"
#include "storage/Crc32cUtil.h"

namespace milvus::indexbuilder {

// Wire contract shared with pkg/util/clusterutil: MCLV, LE version 1,
// LE row count, payload CRC32C; then (LE int64 ID, LE float32 distance).
inline void
AppendClusterStats(std::span<const uint8_t> bytes,
                   size_t remaining_rows,
                   knowhere::ClusterData& result) {
    const auto read32 = [](const uint8_t* p) {
        uint32_t value = 0;
        for (size_t i = 0; i < 4; ++i) {
            value |= static_cast<uint32_t>(p[i]) << (8 * i);
        }
        return value;
    };
    const auto read64 = [](const uint8_t* p) {
        uint64_t value = 0;
        for (size_t i = 0; i < 8; ++i) {
            value |= static_cast<uint64_t>(p[i]) << (8 * i);
        }
        return value;
    };
    if (bytes.size() < 20 || std::memcmp(bytes.data(), "MCLV", 4) != 0 ||
        read32(bytes.data() + 4) != 1) {
        ThrowInfo(DataFormatBroken, "invalid cluster stats header");
    }
    const auto rows = read64(bytes.data() + 8);
    if (rows > remaining_rows || rows != (bytes.size() - 20) / 12 ||
        (bytes.size() - 20) % 12 != 0) {
        ThrowInfo(DataFormatBroken,
                  "cluster stats row count or length mismatch");
    }
    if (read32(bytes.data() + 16) !=
        storage::Crc32cValue(bytes.data() + 20, bytes.size() - 20)) {
        ThrowInfo(DataFormatBroken, "cluster stats checksum mismatch");
    }
    for (size_t row = 0; row < rows; ++row) {
        const auto* p = bytes.data() + 20 + row * 12;
        const auto id = read64(p);
        const auto distance = std::bit_cast<float>(read32(p + 8));
        if (id == 0 || id > std::numeric_limits<int64_t>::max() ||
            !std::isfinite(distance) || distance < 0) {
            ThrowInfo(DataFormatBroken, "invalid cluster stats row {}", row);
        }
        result.cluster_ids.push_back(static_cast<int64_t>(id));
        result.cluster_distances.push_back(distance);
    }
}

inline std::shared_ptr<const knowhere::ClusterData>
ReadClusterStats(storage::ChunkManager& manager,
                 const std::vector<std::string>& paths,
                 const std::vector<int64_t>& chunk_rows,
                 int64_t expected_rows) {
    if (chunk_rows.size() != paths.size() || expected_rows < 0 ||
        static_cast<uint64_t>(expected_rows) >
            (std::numeric_limits<size_t>::max() - 20) / 12) {
        ThrowInfo(DataFormatBroken, "cluster stats row count is out of range");
    }
    auto result = std::make_shared<knowhere::ClusterData>();
    result->cluster_ids.reserve(expected_rows);
    result->cluster_distances.reserve(expected_rows);
    std::unordered_set<std::string> visited;
    for (size_t i = 0; i < paths.size(); ++i) {
        const auto& path = paths[i];
        if (path.empty() || !visited.insert(path).second) {
            ThrowInfo(DataFormatBroken,
                      "empty or duplicate cluster stats path");
        }
        const auto remaining = expected_rows - result->cluster_ids.size();
        const auto size = manager.Size(path);
        if (chunk_rows[i] <= 0 ||
            static_cast<uint64_t>(chunk_rows[i]) > remaining ||
            size != 20 + static_cast<uint64_t>(chunk_rows[i]) * 12) {
            ThrowInfo(DataFormatBroken,
                      "cluster stats file size is out of range");
        }
        std::vector<uint8_t> bytes(size);
        if (manager.Read(path, bytes.data(), size) != size) {
            ThrowInfo(DataFormatBroken, "short cluster stats file read");
        }
        AppendClusterStats(bytes, remaining, *result);
    }
    if (result->cluster_ids.size() != expected_rows) {
        ThrowInfo(DataFormatBroken,
                  "cluster stats do not cover all vector rows");
    }
    return result;
}

}  // namespace milvus::indexbuilder
