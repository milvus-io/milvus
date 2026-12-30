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

#include <cstdint>
#include <memory>
#include <utility>
#include "common/Types_fwd.h"
#include "common/Chunk.h"

namespace milvus {

// GroupChunk represents a collection of chunks for different fields in a group
class GroupChunk {
 public:
    GroupChunk() = default;
    explicit GroupChunk(
        std::unordered_map<FieldId, std::shared_ptr<Chunk>> chunks)
        : chunks_(std::move(chunks)) {
    }

    virtual ~GroupChunk() = default;

    // Get the chunk for a specific field
    std::shared_ptr<Chunk>
    GetChunk(FieldId field_id) const {
        auto it = chunks_.find(field_id);
        if (it == chunks_.end()) {
            return nullptr;
        }
        return it->second;
    }

    // Borrow the chunk for a field WITHOUT sharing ownership. The returned
    // pointer is valid only while this GroupChunk stays pinned/resident (e.g.
    // for the lifetime of the CellAccessor that pinned it). Bulk accessors use
    // this on the hot path to avoid the per-row shared_ptr refcount bump that
    // GetChunk() incurs — an atomic RMW on a shared control block that contends
    // across concurrent search threads. For anything that must outlive the pin,
    // use GetChunk() instead.
    Chunk*
    GetChunkRaw(FieldId field_id) const {
        auto it = chunks_.find(field_id);
        if (it == chunks_.end()) {
            return nullptr;
        }
        return it->second.get();
    }

    uint64_t
    Size() const {
        uint64_t total_size = 0;
        for (const auto& chunk : chunks_) {
            total_size += chunk.second->Size();
        }
        return total_size;
    }

    cachinglayer::ResourceUsage
    CellByteSize() const {
        cachinglayer::ResourceUsage total_size = {0, 0};
        for (const auto& chunk : chunks_) {
            total_size += chunk.second->CellByteSize();
        }
        return total_size;
    }

    // Get the number of rows in this group chunk
    int64_t
    RowNums() const {
        if (chunks_.empty()) {
            return 0;
        }
        return chunks_.begin()->second->RowNums();
    }

 private:
    std::unordered_map<FieldId, std::shared_ptr<Chunk>> chunks_;
};

enum class GroupChunkType : uint8_t {
    DEFAULT = 0,
    JSON_KEY_STATS = 1,
};

}  // namespace milvus