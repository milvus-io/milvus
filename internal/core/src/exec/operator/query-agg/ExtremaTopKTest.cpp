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

#include "ExtremaTopK.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <limits>
#include <map>
#include <random>
#include <vector>

namespace milvus::exec {
namespace {

using Result = std::vector<std::pair<int64_t, double>>;

Result
Collect(const ExtremaTopK& top) {
    Result result;
    top.ForEach([&](auto key, auto score) { result.emplace_back(key, score); });
    return result;
}

TEST(ExtremaTopK, ReentryAndTies) {
    ExtremaTopK top(2, true);
    const int64_t keys[] = {3, 3, 8, 1, 8, 3, 2};
    const float scores[] = {0, 4, 3, 4, 5, 1, 4};
    ASSERT_TRUE(top.AddBatch(keys, scores, 3));
    ASSERT_TRUE(top.AddBatch(keys + 3, scores + 3, 4));
    EXPECT_EQ(Collect(top), (Result{{8, 5}, {1, 4}}));
}

TEST(ExtremaTopK, EmptyAndInvalid) {
    ExtremaTopK top(1, false);
    int64_t key = 0;
    double score = std::numeric_limits<double>::quiet_NaN();
    EXPECT_TRUE(top.AddBatch(&key, &score, 0));
    EXPECT_FALSE(top.AddBatch(&key, &score, 1));
    EXPECT_EQ(top.Size(), 0);
}

TEST(ExtremaTopK, SegmentUnionEqualsFullAggregation) {
    std::mt19937 rng(42);
    for (bool maximum : {true, false}) {
        for (size_t k : {1, 2, 13, 43, 128}) {
            for (int trial = 0; trial < 100; ++trial) {
                std::map<int64_t, double> full;
                ExtremaTopK merged(k, maximum);
                for (int segment = 0; segment < 7; ++segment) {
                    ExtremaTopK local(k, maximum);
                    std::vector<int64_t> keys;
                    std::vector<double> scores;
                    auto count = rng() % 160;
                    for (size_t row = 0; row < count; ++row) {
                        int64_t key = static_cast<int64_t>(rng() % 80) - 40;
                        double value = static_cast<int>(rng() % 25) - 12;
                        keys.push_back(key);
                        scores.push_back(value);
                        auto [it, inserted] = full.emplace(key, value);
                        if (!inserted) {
                            it->second = maximum ? std::max(it->second, value)
                                                 : std::min(it->second, value);
                        }
                    }
                    ASSERT_TRUE(
                        local.AddBatch(keys.data(), scores.data(), count));
                    ASSERT_LE(local.Size(), k);
                    for (auto [key, value] : Collect(local)) {
                        ASSERT_TRUE(merged.AddBatch(&key, &value, 1));
                    }
                }
                Result expected(full.begin(), full.end());
                std::sort(expected.begin(),
                          expected.end(),
                          [maximum](auto a, auto b) {
                              if (a.second == b.second) {
                                  return a.first < b.first;
                              }
                              return maximum ? a.second > b.second
                                             : a.second < b.second;
                          });
                expected.resize(std::min(k, expected.size()));
                ASSERT_EQ(Collect(merged), expected);
            }
        }
    }
}

}  // namespace
}  // namespace milvus::exec
