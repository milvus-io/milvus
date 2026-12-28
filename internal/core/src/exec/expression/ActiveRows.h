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
#include <cstddef>
#include <cstdint>

#include "common/Types.h"

namespace milvus {
namespace exec {

// Calls func(i), in increasing order, for every i in [0, size) whose bit
// cursor + i is set in active_rows, skipping inactive rows a 64-bit word at a
// time. An empty active_rows means there is no candidate mask, and every row
// is active.
//
// Scans without a mask run through here too, so keep two calls of func and an
// int row number: with more calls GCC stops inlining the row body, and with a
// size_t it cannot step pointers in bodies that take an int.
template <typename Func>
inline void
ForEachActiveRow(const TargetBitmapView& active_rows,
                 size_t cursor,
                 int size,
                 Func&& func) {
    bool has_mask = !active_rows.empty();
    if (has_mask && size == 1) {
        // By-offset evaluation often passes one row per call, where a bit test
        // is cheaper than reading a word.
        if (!active_rows[cursor]) {
            return;
        }
        has_mask = false;
    }
    for (int row = 0; row < size;) {
        int run_end = size;
        if (has_mask) {
            const int count = std::min(64, size - row);
            const uint64_t all_active = ~uint64_t(0) >> (64 - count);
            uint64_t word = active_rows.read(cursor + row, count);
            run_end = row + count;
            if (word != all_active) {
                for (; word != 0; word &= word - 1) {
                    func(row + __builtin_ctzll(word));
                }
                row = run_end;
                continue;
            }
        }
        for (; row < run_end; ++row) {
            func(row);
        }
    }
}

}  // namespace exec
}  // namespace milvus
