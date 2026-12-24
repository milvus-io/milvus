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

#include <gtest/gtest.h>

#include <random>
#include <vector>

#include "common/Types.h"
#include "exec/expression/ActiveRows.h"

namespace milvus::exec {

// Compares with a per-bit scan for masks with empty, full and mixed words,
// unaligned view offsets and cursors, and partial first and last words.
TEST(ActiveRowsTest, MatchesPerBitScan) {
    const auto visited = [](const TargetBitmapView& mask,
                            size_t cursor,
                            int size) {
        std::vector<int> rows;
        ForEachActiveRow(mask, cursor, size, [&](int i) { rows.push_back(i); });
        return rows;
    };
    EXPECT_EQ(visited(TargetBitmapView{}, 17, 3), (std::vector<int>{0, 1, 2}));

    std::mt19937_64 rng(20261221);
    constexpr size_t kBits = 1024;
    for (double density : {0.0, 0.05, 0.5, 0.95, 1.0}) {
        std::bernoulli_distribution bit(density);
        TargetBitmap storage(kBits, false);
        for (size_t i = 0; i < kBits; ++i) {
            storage[i] = bit(rng);
        }
        for (size_t offset : {0, 1, 63, 64, 70}) {
            const auto mask = storage.view(offset, kBits - offset);
            for (size_t cursor : {0, 1, 31, 64, 127}) {
                for (int size : {0, 1, 63, 64, 65, 129, 500}) {
                    std::vector<int> expected;
                    for (int i = 0; i < size; ++i) {
                        if (mask[cursor + i]) {
                            expected.push_back(i);
                        }
                    }
                    ASSERT_EQ(visited(mask, cursor, size), expected)
                        << "density=" << density << " offset=" << offset
                        << " cursor=" << cursor << " size=" << size;
                }
            }
        }
    }
}

}  // namespace milvus::exec
