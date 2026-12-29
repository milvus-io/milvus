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

#include "exec/ContextTopK.h"
#include <gtest/gtest.h>
#include <random>
#include <set>

namespace milvus::exec {
TEST(ContextTopKTest, MatchesFullSortAcrossBlocks) {
    using Row = ContextTopK::Row;
    std::mt19937 rng(57139);
    for (int trial = 0; trial < 120; ++trial) {
        const int count = trial % 3 == 0 ? 100 : trial % 3 == 1 ? 10 : 1;
        const int before = trial % 8, after = (trial / 8) % 8;
        std::vector<Row> rows, anchors;
        for (int i = 0; i < 701; ++i) {
            rows.push_back({{1, 2, i % 5}, (i % 31) - 15, i, i});
        }
        for (int i = 0; i < count; ++i) {
            // Alternate visible anchors and virtual boundaries on other shards.
            anchors.push_back(i % 2 ? Row{{1, 2, i % 5}, i % 15, 900 + i, -1}
                                    : rows[i]);
        }
        ContextTopK top(anchors, before, after);
        std::shuffle(rows.begin(), rows.end(), rng);
        for (size_t i = 0; i < rows.size(); ++i) {
            auto row = rows[i];
            top.Add(row.group, row.sequence, row.pk, row.offset);
            if (i % 39 == 0)
                top.FinishBlock();
        }
        top.FinishBlock();
        std::sort(rows.begin(), rows.end());
        std::set<int64_t> expected;
        for (auto a : anchors) {
            std::vector<int64_t> left, right;
            for (auto row : rows) {
                if (row.group != a.group)
                    continue;
                if (row < a)
                    left.push_back(row.pk);
                if (a < row)
                    right.push_back(row.pk);
            }
            for (int i = 0; i < before && i < int(left.size()); ++i)
                expected.insert(left[left.size() - 1 - i]);
            for (int i = 0; i < after && i < int(right.size()); ++i)
                expected.insert(right[i]);
        }
        EXPECT_EQ(top.Offsets(),
                  std::vector<int64_t>(expected.begin(), expected.end()));
    }
}
}  // namespace milvus::exec
