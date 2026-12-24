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
#include <array>
#include <cstdint>
#include <tuple>
#include <utility>
#include <vector>

namespace milvus::exec {

// All keys use the declared ascending order with the unique PK last.
// Offsets stay within one pinned segment and never enter the wire result.
class ContextTopK {
 public:
    static constexpr size_t kBlockSize = 4096;
    using Group = std::array<int64_t, 3>;
    struct Row {
        Group group;
        int64_t sequence, pk, offset;
        bool
        operator<(const Row& other) const {
            return std::tie(group, sequence, pk) <
                   std::tie(other.group, other.sequence, other.pk);
        }
    };

    ContextTopK(std::vector<Row> anchors, size_t before, size_t after)
        : anchors_(std::move(anchors)), before_(before), after_(after) {
        candidates_.reserve(kBlockSize + anchors_.size() * (before + after));
    }

    void
    Add(Group group, int64_t seq, int64_t pk, int64_t offset) {
        candidates_.push_back({group, seq, pk, offset});
    }

    // Each previous run contributes at most K rows per boundary. An anchor
    // can be absent locally, or itself be a neighbor of another anchor.
    void
    FinishBlock() {
        auto& rows = candidates_;
        std::sort(rows.begin(), rows.end());
        std::vector<bool> keep(rows.size());
        for (const auto& anchor : anchors_) {
            auto pos = std::lower_bound(rows.begin(), rows.end(), anchor);
            auto left = pos;
            for (size_t n = 0; n < before_ && left != rows.begin(); ++n) {
                if ((--left)->group != anchor.group)
                    break;
                keep[left - rows.begin()] = true;
            }
            if (pos != rows.end() && !(anchor < *pos))
                ++pos;
            for (size_t n = 0;
                 n < after_ && pos != rows.end() && pos->group == anchor.group;
                 ++n, ++pos) {
                keep[pos - rows.begin()] = true;
            }
        }
        size_t out = 0;
        for (size_t i = 0; i < rows.size(); ++i) {
            if (keep[i])
                rows[out++] = rows[i];
        }
        rows.resize(out);
    }

    std::vector<int64_t>
    Offsets() {
        std::sort(candidates_.begin(),
                  candidates_.end(),
                  [](const Row& a, const Row& b) { return a.pk < b.pk; });
        std::vector<int64_t> offsets;
        for (const auto& row : candidates_) offsets.push_back(row.offset);
        return offsets;
    }

 private:
    std::vector<Row> anchors_;
    size_t before_, after_;
    std::vector<Row> candidates_;
};

}  // namespace milvus::exec
