// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "avocet/extension/byte_build_runs.h"
#include "avocet/extension/byte_build_sort.h"
#include <gtest/gtest.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <tuple>

namespace {
using namespace avocet::extension;
using Owned = std::tuple<std::string, uint32_t, uint32_t>;

void
RoundTrip(size_t count, size_t chunk, folly::Executor* executor) {
    const std::array<std::string, 6> keys{
        "", "prefix", std::string("prefix\0x", 8), "prefix-long", "z", "\xff"};
    std::vector<Owned> expected;
    expected.reserve(count);
    ByteBuildRuns runs("/tmp", 32, 2);
    for (size_t start = 0; start < count; start += chunk) {
        const auto size = std::min(chunk, count - start);
        std::vector<ByteKeyDocument> records;
        records.reserve(size);
        for (size_t i = start; i < start + size; ++i) {
            const auto& key = keys[(count - i) % keys.size()];
            records.push_back({key, uint32_t(i % 41), uint32_t(i % 7)});
            expected.emplace_back(key, i % 41, i % 7);
        }
        auto batch = runs.BeginBatch();
        if ((start / chunk) % 2 == 0) {
            SortByteBuildRecords(
                std::span(records),
                [](const auto& record) { return record.key; },
                nullptr,
                executor,
                4,
                41);
            runs.AppendSortedRun(records);
        } else {
            std::vector<char> arena;
            arena.reserve(size * 12);
            std::vector<ByteKeyOffsetDocument> offsets;
            offsets.reserve(size);
            for (const auto& record : records) {
                offsets.push_back({.offset = arena.size(),
                                   .length = uint32_t(record.key.size()),
                                   .document = record.document,
                                   .position = record.position});
                arena.insert(arena.end(), record.key.begin(), record.key.end());
            }
            SortByteBuildRecords(
                std::span(offsets),
                [&](const auto& record) {
                    return std::string_view(arena.data() + record.offset,
                                            record.length);
                },
                nullptr,
                executor,
                4,
                41);
            runs.AppendSortedRun(offsets, arena);
        }
        batch.Commit();
    }
    // Uncommitted suffixes cannot appear in later scans.
    {
        auto batch = runs.BeginBatch();
        const std::array<ByteKeyDocument, 1> discarded{{{"discarded", 999, 1}}};
        runs.AppendSortedRun(discarded);
    }
    runs.Merge();
    std::sort(expected.begin(), expected.end());
    for (size_t pass = 0; pass < 2; ++pass) {
        auto cursor = runs.Scan();
        size_t i = 0;
        while (auto record = cursor.Next()) {
            ASSERT_LT(i, expected.size());
            EXPECT_EQ(Owned(record->key, record->document, record->position),
                      expected[i++]);
        }
        EXPECT_EQ(i, expected.size());
    }
}
TEST(BuildRunsExtension, SortMergeAndRescan) {
    RoundTrip(6000, 513, nullptr);
    folly::CPUThreadPoolExecutor executor(3);
    RoundTrip(40000, 40000, &executor);
}

template <class F>
void
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
        FAIL() << "expected failure";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), code);
    }
}
TEST(BuildRunsExtension, CancellationRollbackAndDiskBudget) {
    ByteBuildRuns runs("/tmp", 32);
    const std::array<ByteKeyDocument, 1> record{{{"kept", 1, 0}}};
    runs.AppendSortedRun(record);
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    {
        auto batch = runs.BeginBatch();
        runs.AppendSortedRun(record);
        cancellation.requestCancellation();
        Fails([&] { batch.Commit(&context); }, milvus::FollyCancel);
    }
    runs.Merge();
    auto cursor = runs.Scan();
    ASSERT_TRUE(cursor.Next());
    EXPECT_FALSE(cursor.Next());
    ByteBuildRuns bounded("/tmp", 32, 2, 0);
    Fails([&] { bounded.AppendSortedRun(record); },
          milvus::InsufficientResource);
    Fails([&] { bounded.Merge(); }, milvus::UnexpectedError);
}
}  // namespace
