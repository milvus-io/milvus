// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "arrow_helpers.h"
#include "recording_backend.h"
#include "serialization.h"

namespace avocet::test {
namespace {

using Family = InvertedIndex<int64_t>;

TEST(InvertedMetadata, EmptyIndexPreservesRequestedPositionMode) {
    for (bool positioned : {false, true}) {
        auto state = StartRecording<Utf8>();
        auto writer_owner =
            InvertedIndexWriter<Utf8>::Create({.row_count = 0,
                                               .with_positions = positioned,
                                               .options = kOptions})
                .value();
        auto& writer = *writer_owner;
        writer.Finish(nullptr).value();
        for (bool reported : {false, true}) {
            state->position_format.reset();
            if (reported)
                state->position_format =
                    internal::ComponentFormat{"test.positions", 1};
            auto metadata = DescribeBuild(writer);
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

TEST(InvertedMetadata, RequiresConsistentFormatsAndSizes) {
    auto state = StartRecording<int64_t>();
    auto writer = InvertedIndexWriter<int64_t>::Create(
                      {.row_count = 2, .options = kOptions})
                      .value();
    const auto rows = Array<arrow::Int64Builder, int64_t>({7, 9});
    writer->AddRows(*rows, nullptr).value();
    writer->Finish(nullptr).value();
    const auto metadata = DescribeBuild(*writer).value();
    EXPECT_EQ(GetIndexFamily(metadata).value(), IndexFamily::Inverted);
    EXPECT_FALSE(metadata.contains("private_key"));
    EXPECT_FALSE(metadata.contains("avocet.envelope_version"));
    const LoadConfig admission{.options = kOptions};
    const auto estimate = [&](const Properties& properties) {
        return InvertedIndex<int64_t>::EstimateResources(properties, admission);
    };
    const auto usage = estimate(metadata).value();
    EXPECT_EQ(usage.resident.memory_bytes, 256);
    EXPECT_EQ(usage.resident.file_bytes, 128);
    EXPECT_EQ(usage.private_overhead.memory_bytes, 64);
    EXPECT_EQ(usage.shared_overhead.memory_bytes, 32);
    EXPECT_EQ(usage.shared_overhead.file_bytes, 4);

    // Earlier builds wrote an extra property. Estimates ignore it.
    auto legacy = metadata;
    legacy["avocet.envelope_version"] = "1";
    EXPECT_EQ(estimate(legacy).value().resident.memory_bytes,
              usage.resident.memory_bytes);

    for (const auto& [name, value] : metadata) {
        auto incomplete = metadata;
        incomplete.erase(name);
        EXPECT_FALSE(estimate(incomplete)) << name;
    }
    auto invalid = metadata;
    invalid["avocet.file"] = "encrypted.v1";
    EXPECT_EQ(estimate(invalid).error().Code(), ErrorCode::NotImplemented);
    invalid["avocet.file"] = "unknown.v9";
    EXPECT_EQ(estimate(invalid).error().Code(), ErrorCode::Unsupported);
    invalid = metadata;
    invalid["avocet.family"] = "other";
    EXPECT_EQ(GetIndexFamily(invalid).error().Code(), ErrorCode::Unsupported);
    EXPECT_FALSE(estimate(invalid));
    invalid = metadata;
    invalid["avocet.version"] = "2";
    EXPECT_EQ(estimate(invalid).error().Code(), ErrorCode::Unsupported);
    invalid = metadata;
    invalid["avocet.rows"] = "2x";
    EXPECT_EQ(estimate(invalid).error().Code(), ErrorCode::CorruptData);
    invalid = metadata;
    // The recording backend accepts every format. The family still rejects
    // positions for integer keys, even with an empty positions component.
    invalid["avocet.position"] = "test.positions";
    invalid["avocet.position_version"] = "1";
    EXPECT_EQ(estimate(invalid).error().Code(),
              ErrorCode::InvalidConfiguration);
    invalid = metadata;
    invalid["avocet.position_bytes"] = "1";
    EXPECT_EQ(estimate(invalid).error().Code(), ErrorCode::CorruptData);
    invalid = metadata;
    invalid["avocet.posting_bytes"] = "9223372036854775808";
    EXPECT_EQ(estimate(invalid).error().Code(), ErrorCode::CorruptData);
}

TEST(InvertedMetadata, RejectsInvalidBackendEstimatesAndFormats) {
    auto state = StartRecording<int64_t>();
    auto writer = InvertedIndexWriter<int64_t>::Create(
                      {.row_count = 2, .options = kOptions})
                      .value();
    const auto rows = Array<arrow::Int64Builder, int64_t>({7, 9});
    writer->AddRows(*rows, nullptr).value();
    writer->Finish(nullptr).value();
    const auto metadata = DescribeBuild(*writer).value();
    EXPECT_EQ(GetIndexFamily(metadata).value(), IndexFamily::Inverted);
    EXPECT_FALSE(metadata.contains("private_key"));
    const LoadConfig admission{.options = kOptions};
    const auto estimate = [&](const Properties& properties) {
        return InvertedIndex<int64_t>::EstimateResources(properties, admission);
    };
    state->estimate.resident.memory_bytes = -1;
    EXPECT_EQ(estimate(metadata).error().Code(), ErrorCode::Unexpected);
    state->estimate.resident.memory_bytes = INT64_MAX;
    EXPECT_EQ(estimate(metadata).error().Code(), ErrorCode::Unexpected);
    state->estimate.resident.memory_bytes = 256;
    EXPECT_FALSE(InvertedIndex<Utf8>::EstimateResources(metadata, admission));
    state->supports = false;
    EXPECT_EQ(estimate(metadata).error().Code(),
              ErrorCode::InvalidConfiguration);
}

TEST(InvertedMetadata, ChecksBackendRowsWithAndWithoutValidity) {
    for (bool store : {false, true}) {
        SCOPED_TRACE(store);
        auto state = StartRecording<int64_t>();
        auto writer =
            Family::Writer::Create(
                {.row_count = 0, .store_validity = store, .options = kOptions})
                .value();
        writer->Finish(nullptr).value();
        ++state->documents;
        ExpectNativeCode(DescribeBuild(*writer), milvus::UnexpectedError);
        EXPECT_TRUE(writer->IsUsable());
        ExpectNativeCode(std::move(*writer).IntoIndex(nullptr),
                         milvus::UnexpectedError);
        EXPECT_FALSE(writer->IsUsable());
        EXPECT_EQ(state->indexes, 0);
    }
}

}  // namespace
}  // namespace avocet::test
