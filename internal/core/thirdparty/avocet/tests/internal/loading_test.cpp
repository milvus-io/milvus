// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "loading.h"

#include <gtest/gtest.h>

namespace avocet::internal {

TEST(Loading, ChecksBothDimensionsBeforeCombiningEstimates) {
    LoadingResourceUsage usage{{10, 1}, {20, 2}, {30, 3}};
    AddOverhead(usage, {{1, 10}, {2, 20}, {3, 30}});
    EXPECT_EQ(usage.resident.memory_bytes, 11);
    EXPECT_EQ(usage.shared_overhead.memory_bytes, 33);
    EXPECT_EQ(usage.private_overhead.file_bytes, 22);
    for (auto extra : {LoadingResourceUsage{{INT64_MAX - 65, 0}, {}, {}},
                       LoadingResourceUsage{{1, 0}, {}, {0, INT64_MAX - 65}}}) {
        auto result = Capture([&] { AddOverhead(usage, extra); });
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error().Code(), ErrorCode::InsufficientResource);
        EXPECT_EQ(usage.resident.memory_bytes, 11);
    }
    AddOverhead(usage, {{INT64_MAX - 66, 0}, {}, {0, INT64_MAX - 66}});
    EXPECT_EQ(usage.resident.memory_bytes, INT64_MAX - 55);
    EXPECT_EQ(usage.shared_overhead.file_bytes, INT64_MAX - 33);
}

}  // namespace avocet::internal
