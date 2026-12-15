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
#include <cstdint>
#include <vector>

namespace milvus::exec {

// A run is contiguous within one parent, shared by all projected siblings.
struct ElementRun {
    int64_t row;
    int32_t start;
    int32_t count;
};

// The cursor may stop inside a row. It never materializes the full list of
// matching element offsets, even for a single very large array.
struct ElementCursor {
    int64_t row{0};
    int32_t index{0};

    template <typename Offsets, typename Mask, typename Check>
    int64_t
    Next(const Offsets& offsets,
         const Mask& excluded,
         bool element_mask,
         int64_t rows,
         int32_t capacity,
         std::vector<ElementRun>& runs,
         Check check) {
        runs.clear();
        int32_t count = 0;
        check();
        while (row < rows && count < capacity) {
            if ((row & 8191) == 8191) {
                check();
            }
            if ((!element_mask && excluded[row]) || !offsets.IsRowValid(row)) {
                ++row;
                continue;
            }
            auto [begin, end] = offsets.ElementIDRangeOfRow(row);
            const int32_t length = end - begin;
            while (index < length && count < capacity) {
                if (element_mask && excluded[begin + index]) {
                    ++index;
                    continue;
                }
                const int32_t start = index;
                const int32_t stop =
                    index + std::min(length - index, capacity - count);
                if (element_mask) {
                    do {
                        ++index;
                    } while (index < stop && !excluded[begin + index]);
                } else {
                    index = stop;
                }
                runs.push_back({row, start, index - start});
                count += index - start;
            }
            if (index == length) {
                ++row;
                index = 0;
            }
        }
        return count;
    }
};

}  // namespace milvus::exec
