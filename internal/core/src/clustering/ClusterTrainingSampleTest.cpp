// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <gtest/gtest.h>

#include "clustering/TrainingSample.h"
#include "common/EasyAssert.h"

namespace milvus::clustering {

TEST(ClusterAnalyzeTest, FrozenTrainingTakesTenPercentAndAtLeastKRows) {
    EXPECT_EQ(TrainingSampleRows(25, 2), 3);
    EXPECT_EQ(TrainingSampleRows(10'000'000, 200), 1'000'000);
    EXPECT_EQ(TrainingSampleRows(3, 2), 2);
    // Memory budget caps 10% sample down to max_train_bytes / row_bytes,
    // while keeping at least K rows so K-means always receives K centers.
    EXPECT_EQ(TrainingSampleRows(10'000'000,
                                 200,
                                 /*max_train_bytes=*/100'000 * 512,
                                 /*row_bytes=*/512),
              100'000);
    EXPECT_EQ(
        TrainingSampleRows(
            10'000'000, 200, /*max_train_bytes=*/50 * 512, /*row_bytes=*/512),
        200);
    try {
        TrainingSampleRows(1, 2);
        FAIL() << "trained with fewer frozen rows than centers";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), DataFormatBroken);
    }
}

}  // namespace milvus::clustering
