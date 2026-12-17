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

#include <algorithm>
#include "common/Consts.h"

#include "common/EasyAssert.h"
#include "index/LoadResource.h"
#include "segcore/load_resource/LoadResourceFormulas.h"
#include "segcore/load_resource/ResourceLedger.h"
#include "pb/index_cgo_msg.pb.h"

namespace milvus::segcore {
struct JsonStatsLoadPlan {
    int64_t metadata_bytes;
    int64_t shredding_bytes;
    int64_t shared_index_bytes;

    static bool
    HasFiles(const proto::indexcgo::LoadJsonKeyIndexInfo& info,
             const char* directory) {
        return std::any_of(info.files().begin(),
                           info.files().end(),
                           [directory](const auto& file) {
                               return file.find(directory) != std::string::npos;
                           });
    }

    static JsonStatsLoadPlan
    Prepare(const proto::indexcgo::LoadJsonKeyIndexInfo& info) {
        const auto total = info.stats_size();
        const auto& sizes = info.sizes();
        const auto meta = sizes.metadata_bytes();
        const auto columns = sizes.shredding_bytes();
        if (sizes.version() != proto::index::JsonStatsSizes::V1 || meta <= 0 ||
            meta > total || columns < 0 || columns > total - meta ||
            sizes.shared_index_bytes() != total - meta - columns) {
            // Legacy BSON readers used the entire artifact as their size hint.
            return {0, 0, total};
        }
        // Match JsonKeyStats::Load: shared_key_index/meta.json_0 is not layout metadata.
        int metadata_files = 0;
        bool shredding = false;
        bool shared = false;
        for (const auto& file : info.files()) {
            if (file.find(JSON_STATS_SHARED_INDEX_PATH) != std::string::npos) {
                shared = true;
            } else if (file.find(JSON_STATS_SHREDDING_DATA_PATH) !=
                       std::string::npos) {
                shredding = true;
            } else if (file.find(JSON_STATS_META_FILE_NAME) !=
                       std::string::npos) {
                ++metadata_files;
            }
        }
        if (metadata_files != 1 || (columns > 0) != shredding ||
            (sizes.shared_index_bytes() > 0) != shared) {
            return {0, 0, total};
        }
        return {meta, columns, sizes.shared_index_bytes()};
    }
    struct Cost {
        load_resource::MemoryDiskBytes resident;
        uint64_t pinned;
        load_resource::MemoryDiskBytes scratch;
    };

    Cost
    Estimate(const proto::indexcgo::LoadJsonKeyIndexInfo& info,
             int64_t memory,
             double expansion,
             bool background_available) const {
        using namespace load_resource;
        const auto total = info.stats_size();
        const bool mmap = info.enable_mmap();
        const auto bytes = ArtifactBytes(memory, total, expansion, mmap);
        const auto meta = std::max<uint64_t>(
            metadata_bytes, ExpandBytes(metadata_bytes, expansion));
        const bool has_bson =
            metadata_bytes ? shared_index_bytes > 0
                           : HasFiles(info, JSON_STATS_SHARED_INDEX_PATH);
        // Legacy BSON readers use the aggregate encoded size as their payload hint.
        const auto floor =
            metadata_bytes || has_bson ? total - metadata_bytes : 0;
        const auto payload =
            std::max<uint64_t>(floor, bytes > meta ? bytes - meta : 0);
        Cost cost{MemoryDiskBytes::ForBacking(payload, mmap), meta, {}};
        const auto& policy = info.warmup_policy();
        if (has_bson) {
            cost.resident.Add({index::kScalarIndexFixedResidentBytes, 0});
        }
        if (!info.files_size() || policy == "disable") {
            return cost;
        }
        if (!metadata_bytes) {
            const auto bound = total > 0 ? total : memory;
            AssertInfo(bound > 0,
                       "missing JSON stats size for field {}",
                       info.fieldid());
            cost.scratch.memory_bytes = bound;
            if (!mmap && has_bson) {
                cost.scratch.disk_bytes = bound;
            }
        } else if (policy != "async" || !background_available) {
            // The metadata buffer is released before BSON staging starts.
            cost.scratch.memory_bytes =
                mmap ? std::max(metadata_bytes, shared_index_bytes)
                     : metadata_bytes;
            cost.scratch.disk_bytes = mmap ? 0 : shared_index_bytes;
        }
        return cost;
    }
};
}  // namespace milvus::segcore
