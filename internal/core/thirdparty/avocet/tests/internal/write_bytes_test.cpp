// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/storage/write_bytes.h"

#include <array>
#include <numeric>
#include <vector>

#include <gtest/gtest.h>

#include "capture.h"
#include "filemanager/impl/MemoryOutputStream.h"

namespace avocet::internal::storage {
namespace {

struct ShortOutput final : milvus::MemoryOutputStream {
    using MemoryOutputStream::Write;

    size_t
    Write(const void* data, size_t size) override {
        largest = std::max(largest, size);
        if (overreport)
            return size + 1;
        const auto written =
            MemoryOutputStream::Write(data, std::min(size, limit));
        if (cancel)
            cancel->requestCancellation();
        return written;
    }

    size_t limit = 17;
    size_t largest = 0;
    bool overreport = false;
    folly::CancellationSource* cancel = nullptr;
};

TEST(WriteBytes, RetriesShortWritesInBoundedChunks) {
    ShortOutput output;
    std::vector<uint8_t> data(130003);
    std::iota(data.begin(), data.end(), uint8_t{0});
    WriteBytes(output, data, nullptr);
    EXPECT_TRUE(std::ranges::equal(output.GetData(), data));
    EXPECT_LE(output.largest, 64 * 1024);
}

TEST(WriteBytes, RejectsInvalidProgress) {
    ShortOutput output;
    const std::array<uint8_t, 2> data{1, 2};
    output.limit = 0;
    auto stalled = Capture([&] { WriteBytes(output, data, nullptr); });
    ASSERT_FALSE(stalled);
    EXPECT_EQ(stalled.error().NativeCode(), milvus::FileWriteFailed);

    output.overreport = true;
    auto invalid = Capture([&] { WriteBytes(output, data, nullptr); });
    ASSERT_FALSE(invalid);
    EXPECT_EQ(invalid.error().NativeCode(), milvus::UnexpectedError);
}

TEST(WriteBytes, ChecksCancellationBetweenWritesAndAtCompletion) {
    const std::array<uint8_t, 2> data{1, 2};
    for (size_t limit : {1, 2}) {
        ShortOutput output;
        folly::CancellationSource cancel;
        milvus::OpContext context;
        context.cancellation_token = cancel.getToken();
        output.limit = limit;
        output.cancel = &cancel;
        auto result = Capture([&] { WriteBytes(output, data, &context); });
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error().NativeCode(), milvus::FollyCancel);
        EXPECT_EQ(output.Tell(), limit);
    }
}

}  // namespace
}  // namespace avocet::internal::storage
