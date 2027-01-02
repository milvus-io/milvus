// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/config.h"

#include <gtest/gtest.h>

namespace avocet {

TEST(AvocetMetadata, IdentifiesFamilyWithoutBackendOrOtherFields) {
    Properties metadata;
    EXPECT_EQ(GetIndexFamily(metadata).error().Code(), ErrorCode::CorruptData);
    metadata["avocet.family"] = "";
    EXPECT_EQ(GetIndexFamily(metadata).error().Code(), ErrorCode::CorruptData);
    metadata["avocet.family"] = "other";
    EXPECT_EQ(GetIndexFamily(metadata).error().Code(), ErrorCode::Unsupported);
    metadata["avocet.family"] = "inverted";
    EXPECT_EQ(GetIndexFamily(metadata).value(), IndexFamily::Inverted);
}

}  // namespace avocet
