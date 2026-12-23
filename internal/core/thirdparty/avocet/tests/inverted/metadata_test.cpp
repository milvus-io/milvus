// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "serialization.h"

#include "recording_backend.h"

namespace avocet::test {
namespace {

TEST(InvertedMetadata, EmptyIndexPreservesRequestedPositionMode) {
    for (bool positioned : {false, true}) {
        RecordingState state;
        auto writer = MakeWriter<Utf8>(
            {.row_count = 0, .with_positions = positioned}, state);
        writer.Finish(nullptr).value();
        for (bool reported : {false, true}) {
            state.position_format.reset();
            if (reported)
                state.position_format =
                    internal::ComponentFormat{"test.positions", 1};
            auto metadata = avocet::test::DescribeBuild(writer);
            if (reported != positioned) {
                ASSERT_FALSE(metadata);
                EXPECT_EQ(metadata.error().NativeCode(),
                          milvus::UnexpectedError);
                EXPECT_TRUE(writer.IsUsable());
            } else {
                ASSERT_TRUE(metadata);
                EXPECT_EQ(metadata->contains("avocet.position"), positioned);
                EXPECT_EQ(metadata->at("avocet.position_bytes"), "0");
            }
        }
    }
}

}  // namespace
}  // namespace avocet::test
