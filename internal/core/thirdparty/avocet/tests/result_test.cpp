// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <memory>
#include <string>
#include <utility>

#include <gtest/gtest.h>

#include "avocet/result.h"

namespace avocet {
namespace {

TEST(AvocetResult, TransfersOwnedBuffer) {
    auto buffer = std::make_unique<int[]>(32);
    auto* data = buffer.get();
    Result<std::unique_ptr<int[]>> result(std::move(buffer));
    auto owned = std::move(result).value();
    EXPECT_EQ(owned.get(), data);
}

TEST(AvocetResult, OwnsTheDiagnosticAfterTheSourceChanges) {
    std::string source = "missing component";
    Result<void> result =
        folly::makeUnexpected(Status(ErrorCode::CorruptData, source));
    source.assign(source.size(), 'x');
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error().Code(), ErrorCode::CorruptData);
    EXPECT_EQ(result.error().Message(), "missing component");
}

}  // namespace
}  // namespace avocet
