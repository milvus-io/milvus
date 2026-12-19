// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <utility>

#include "avocet/searcher.h"
#include "common/EasyAssert.h"
#include "folly/coro/BlockingWait.h"

namespace {
using namespace avocet;

TEST(AvocetResult, TransfersOwnedBuffer) {
    auto buffer = std::make_unique<int[]>(32);
    auto* data = buffer.get();
    Result<std::unique_ptr<int[]>> result(std::move(buffer));
    auto owned = std::move(result).value();
    EXPECT_EQ(owned.get(), data);
}

struct FailingSearch final : SearcherImpl<int64_t> {
    void
    Search(const Query<int64_t>& query, BitmapCollector) override {
        switch (std::get<In<int64_t>>(query).values.front()) {
            case 0:
                throw milvus::SegcoreError(milvus::FollyCancel, "cancelled");
            case 1:
                throw milvus::SegcoreError(milvus::StorageTransientError,
                                           "throttled");
            case 2:
                throw std::bad_alloc();
            case 3:
                throw std::runtime_error("bad backend");
            case 4:
                throw 42;
            case 5:
                throw milvus::SegcoreError(milvus::DataFormatBroken,
                                           "bad data");
            default:
                return;
        }
    }
};

TEST(AvocetResult, SearchOwnsFailuresAcrossSyncAndAsyncDispatch) {
    struct Failure {
        ErrorCode code;
        milvus::ErrorCode native;
    };
    const Failure cases[] = {
        {ErrorCode::Cancelled, milvus::FollyCancel},
        {ErrorCode::TransientStorage, milvus::StorageTransientError},
        {ErrorCode::OutOfMemory, milvus::MemAllocateFailed},
        {ErrorCode::Unexpected, milvus::UnexpectedError},
        {ErrorCode::Unexpected, milvus::UnexpectedError},
        {ErrorCode::CorruptData, milvus::DataFormatBroken},
    };
    for (bool async : {false, true}) {
        Searcher<int64_t> s(
            nullptr, std::make_unique<FailingSearch>(), nullptr);
        int64_t key = 0;
        const In<int64_t> query{{&key, 1}};
        const BitmapCollector out{{{}, 0}};
        for (auto f : cases) {
            auto result =
                async ? folly::coro::blockingWait(s.SearchAsync(query, out))
                      : s.Search(query, out);
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error().Code(), f.code);
            EXPECT_EQ(result.error().NativeCode(), f.native);
            EXPECT_FALSE(result.error().Message().empty());
            ++key;
        }
        EXPECT_TRUE(s.Search(query, out));
    }
}
}  // namespace
