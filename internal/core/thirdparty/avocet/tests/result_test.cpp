// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <utility>

#include "avocet/inverted_index.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/CurrentExecutor.h"
#include "folly/coro/WithCancellation.h"

#if __has_include("avocet/inverted/backend.h")
#error "Backend registration is internal to Avocet"
#endif
#if __has_include("avocet/inverted/component.h")
#error "Inverted components are private"
#endif

namespace {
using namespace avocet;

// Exercise the application archive as well as the signatures. Cancellation
// reaches both entry points before any backend or input stream is needed.
template <LoadableIndex I>
void
CheckCancelledOpen(milvus::OpContext& context) {
    auto sync = I::Open(IndexFile{nullptr}, {}, &context);
    ASSERT_FALSE(sync);
    EXPECT_EQ(sync.error().Code(), ErrorCode::Cancelled);
    auto async = folly::coro::blockingWait(
        I::OpenAsync(IndexFile{nullptr}, {}, &context));
    ASSERT_FALSE(async);
    EXPECT_EQ(async.error().Code(), ErrorCode::Cancelled);
}

TEST(AvocetIndex, BothOpenModesLinkForEveryScalarKey) {
    folly::CancellationSource cancel;
    milvus::OpContext context;
    context.cancellation_token = cancel.getToken();
    cancel.requestCancellation();
    CheckCancelledOpen<InvertedIndex<bool>>(context);
    CheckCancelledOpen<InvertedIndex<int8_t>>(context);
    CheckCancelledOpen<InvertedIndex<int16_t>>(context);
    CheckCancelledOpen<InvertedIndex<int32_t>>(context);
    CheckCancelledOpen<InvertedIndex<int64_t>>(context);
    CheckCancelledOpen<InvertedIndex<float>>(context);
    CheckCancelledOpen<InvertedIndex<double>>(context);
    CheckCancelledOpen<InvertedIndex<Bytes>>(context);
    CheckCancelledOpen<InvertedIndex<Utf8>>(context);
}

TEST(AvocetResult, TransfersOwnedBuffer) {
    auto buffer = std::make_unique<int[]>(32);
    auto* data = buffer.get();
    Result<std::unique_ptr<int[]>> result(std::move(buffer));
    auto owned = std::move(result).value();
    EXPECT_EQ(owned.get(), data);
}

struct FailingSearch final : InvertedSearcher<int64_t> {
    FailingSearch(const InvertedIndex<int64_t>& index,
                  milvus::OpContext* context,
                  folly::CancellationSource* cancel)
        : InvertedSearcher(index, context), cancel_on_resume(cancel) {
    }

    folly::coro::Task<void>
    DoSearchAsync(const InvertedQuery<int64_t>& query,
                  BitmapCollector out) override {
        co_await folly::coro::co_reschedule_on_current_executor;
        DoSearch(query, out);
    }

    uint64_t
    DoCount(const InvertedQuery<int64_t>& query) override {
        DoSearch(query, {});
        return uint64_t{1} << 32;
    }

    folly::coro::Task<uint64_t>
    DoCountAsync(const InvertedQuery<int64_t>& query) override {
        co_await folly::coro::co_reschedule_on_current_executor;
        if (cancel_on_resume)
            cancel_on_resume->requestCancellation();
        co_return DoCount(query);
    }

    folly::CancellationSource* cancel_on_resume;

    void
    DoSearch(const InvertedQuery<int64_t>& query, BitmapCollector) override {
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

struct FailureIndex final : InvertedIndex<int64_t> {
    int64_t
    Count() const noexcept override {
        return 0;
    }
    uint64_t
    TermCount() const noexcept override {
        return 0;
    }
    InvertedCapabilities
    Caps() const noexcept override {
        return {.in = true};
    }

    std::unique_ptr<Searcher>
    DoCreateSearcher(milvus::OpContext* context,
                     const SearchConfig&) const override {
        return std::make_unique<FailingSearch>(
            *this, context, cancel_on_resume);
    }
    folly::CancellationSource* cancel_on_resume = nullptr;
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
        auto index = std::make_shared<FailureIndex>();
        auto s = index->CreateSearcher(nullptr).value();
        int64_t key = 0;
        const In<int64_t> query{{&key, 1}};
        const BitmapCollector out{{{}, 0}};
        for (auto f : cases) {
            auto result =
                async ? folly::coro::blockingWait(s->SearchAsync(query, out))
                      : s->Search(query, out);
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error().Code(), f.code);
            EXPECT_EQ(result.error().NativeCode(), f.native);
            EXPECT_FALSE(result.error().Message().empty());
            auto count = async ? folly::coro::blockingWait(
                                     s->SearchAsync(query, CountCollector{}))
                               : s->Search(query, CountCollector{});
            ASSERT_FALSE(count);
            EXPECT_EQ(count.error().Code(), f.code);
            EXPECT_EQ(count.error().NativeCode(), f.native);
            ++key;
        }
        EXPECT_TRUE(s->Search(query, out));
    }
}

TEST(AvocetResult, CountPreservesWidthAndDiscardsCancelledResults) {
    auto index = std::make_shared<FailureIndex>();
    auto s = index->CreateSearcher(nullptr).value();
    // Empty braces still mean an empty bitmap descriptor.
    static_assert(
        std::same_as<decltype(s->Search(In<int64_t>{}, {})), Result<void>>);
    static_assert(std::same_as<decltype(s->SearchAsync(In<int64_t>{}, {})),
                               folly::coro::Task<Result<void>>>);
    const int64_t key = 6;
    const In<int64_t> query{{&key, 1}};
    EXPECT_EQ(s->Search(query, CountCollector{}).value(), uint64_t{1} << 32);
    EXPECT_EQ(folly::coro::blockingWait(s->SearchAsync(query, CountCollector{}))
                  .value(),
              uint64_t{1} << 32);
    for (bool early : {true, false}) {
        folly::CancellationSource cancel;
        if (early)
            cancel.requestCancellation();
        else
            index->cancel_on_resume = &cancel;
        auto request = index->CreateSearcher(nullptr).value();
        auto stopped =
            folly::coro::blockingWait(folly::coro::co_withCancellation(
                cancel.getToken(),
                request->SearchAsync(query, CountCollector{})));
        index->cancel_on_resume = nullptr;
        ASSERT_FALSE(stopped);
        EXPECT_EQ(stopped.error().Code(), ErrorCode::Cancelled);
    }
}
}  // namespace
