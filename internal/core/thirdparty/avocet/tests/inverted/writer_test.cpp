// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "filemanager/impl/MemoryOutputStream.h"
#include "serialization.h"

#include "recording_backend.h"

namespace avocet::test {
namespace {

using Family = InvertedIndex<int64_t>;

TEST(InvertedWriter, FinishReleasesEncoderAndRetainsPayloadUntilTransfer) {
    RecordingState state;
    auto concrete = MakeWriter<int64_t>({.row_count = 0}, state);
    IndexWriter<Family>& writer = concrete;
    milvus::MemoryOutputStream output;

    EXPECT_EQ(state.live_builders, 1);
    EXPECT_EQ(writer.MemoryUsage(), 0);
    EXPECT_FALSE(writer.WriteTo(output, nullptr));
    EXPECT_EQ(output.Tell(), 0);
    EXPECT_FALSE(std::move(writer).IntoIndex(nullptr));
    EXPECT_TRUE(state.calls.empty());
    ASSERT_TRUE(writer.IsUsable());

    ASSERT_TRUE(writer.Finish(nullptr));
    EXPECT_EQ(state.live_builders, 0);
    EXPECT_EQ(state.live_payloads, 1);
    EXPECT_EQ(writer.MemoryUsage(), 123);
    EXPECT_FALSE(writer.Finish(nullptr));
    EXPECT_EQ(state.calls, (std::vector<std::string>{"finish"}));
    ASSERT_TRUE(writer.IsUsable());

    auto index = std::move(writer).IntoIndex(nullptr);
    ASSERT_TRUE(index);
    EXPECT_EQ(state.live_payloads, 0);
    EXPECT_FALSE(writer.IsUsable());
    EXPECT_EQ(writer.MemoryUsage(), 0);
    EXPECT_FALSE(writer.WriteTo(output, nullptr));
    EXPECT_FALSE(writer.Finish(nullptr));
    EXPECT_FALSE(std::move(writer).IntoIndex(nullptr));
    EXPECT_EQ(state.calls, (std::vector<std::string>{"finish", "index"}));
}

TEST(InvertedWriter, TerminalFailuresReleaseBuildResources) {
    RecordingState state;
    state.fail_finish = true;
    auto first = MakeWriter<int64_t>({.row_count = 0}, state);
    EXPECT_FALSE(first.Finish(nullptr));
    EXPECT_FALSE(first.IsUsable());
    EXPECT_EQ(state.live_builders, 0);
    EXPECT_EQ(state.live_payloads, 0);

    state.fail_finish = false;
    state.fail_into = true;
    auto second = MakeWriter<int64_t>({.row_count = 0}, state);
    ASSERT_TRUE(second.Finish(nullptr));
    EXPECT_FALSE(std::move(second).IntoIndex(nullptr));
    EXPECT_FALSE(second.IsUsable());
    EXPECT_EQ(state.live_builders, 0);
    EXPECT_EQ(state.live_payloads, 0);
}

TEST(InvertedWriter, SerializationGuardsReleaseOnFailure) {
    RecordingState state;
    auto writer = MakeWriter<int64_t>({.row_count = 0}, state);
    writer.Finish(nullptr).value();
    milvus::MemoryOutputStream output;
    {
        inverted::BuildSerializer<int64_t> in_progress(writer, nullptr);
        EXPECT_FALSE(writer.WriteTo(output, nullptr));
        EXPECT_FALSE(std::move(writer).IntoIndex(nullptr));
        EXPECT_TRUE(writer.IsUsable());
        EXPECT_EQ(state.calls, (std::vector<std::string>{"finish"}));
    }
    state.fail_write = true;
    const inverted::ComponentWriter sink =
        [](inverted::ComponentKind, const internal::ComponentProducer&) {};
    auto failed = avocet::test::EmitComponents(writer, sink, nullptr);
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error().NativeCode(), milvus::FollyCancel);
    state.fail_write = false;
    EXPECT_TRUE(avocet::test::EmitComponents(writer, sink, nullptr));
    EXPECT_TRUE(writer.IsUsable());
}

}  // namespace
}  // namespace avocet::test
