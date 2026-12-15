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

#include "ElementBatch.h"

#include <gtest/gtest.h>

namespace milvus::exec {
namespace {

struct TestOffsets {
    bool
    IsRowValid(int64_t row) const {
        return row != 2;
    }

    std::pair<int64_t, int64_t>
    ElementIDRangeOfRow(int64_t row) const {
        constexpr int64_t starts[] = {0, 0, 5, 5, 8};
        return {starts[row], starts[row + 1]};
    }
};

TEST(ElementBatch, ResumesInsideRowAndHonorsElementMask) {
    const std::vector<bool> mask{
        true, false, false, false, true, false, true, false};
    ElementCursor cursor;
    std::vector<ElementRun> runs;
    std::vector<std::pair<int64_t, int32_t>> selected;
    while (cursor.row < 4) {
        const auto count =
            cursor.Next(TestOffsets{}, mask, true, 4, 2, runs, [] {});
        ASSERT_LE(count, 2);
        ASSERT_TRUE(count || cursor.row == 4);
        for (const auto& run : runs) {
            for (int32_t i = 0; i < run.count; ++i) {
                selected.emplace_back(run.row, run.start + i);
            }
        }
    }
    const decltype(selected) expected{{1, 1}, {1, 2}, {1, 3}, {3, 0}, {3, 2}};
    EXPECT_EQ(selected, expected);
}

TEST(ElementBatch, SkipsNullEmptyAndExcludedParents) {
    const std::vector<bool> mask{false, true, false, false};
    ElementCursor cursor;
    std::vector<ElementRun> runs;
    EXPECT_EQ(cursor.Next(TestOffsets{}, mask, false, 4, 3, runs, [] {}), 3);
    ASSERT_EQ(runs.size(), 1);
    EXPECT_EQ(runs[0].row, 3);
    EXPECT_EQ(runs[0].count, 3);
    EXPECT_EQ(cursor.Next(TestOffsets{}, mask, false, 4, 3, runs, [] {}), 0);
    EXPECT_TRUE(runs.empty());
}

}  // namespace
}  // namespace milvus::exec
