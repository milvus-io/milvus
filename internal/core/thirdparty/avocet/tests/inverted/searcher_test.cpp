// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "avocet/inverted/backend.h"
#include "avocet/inverted_index.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/CurrentExecutor.h"
#include "folly/coro/WithCancellation.h"
#include "inverted/index_impl.h"

namespace {
using namespace avocet;

struct FailingSearch final : inverted::Searcher<int64_t> {
    explicit FailingSearch(folly::CancellationSource* cancel)
        : cancel_on_resume(cancel) {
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
        co_return DoCount(query);
    }

    folly::CancellationSource* cancel_on_resume;

    void
    DoSearch(const InvertedQuery<int64_t>& query, BitmapCollector) override {
        if (cancel_on_resume)
            cancel_on_resume->requestCancellation();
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

struct FailureIndex final : inverted::BackendIndex<int64_t> {
    int64_t rows = 0;
    int64_t
    Count() const noexcept override {
        return rows;
    }
    uint64_t
    TermCount() const noexcept override {
        return 0;
    }
    InvertedCapabilities
    Caps() const noexcept override {
        return {.in = true};
    }

    std::unique_ptr<inverted::Searcher<int64_t>>
    CreateSearcher(milvus::OpContext*, const SearchConfig&) const override {
        return std::make_unique<FailingSearch>(cancel_on_resume);
    }
    folly::CancellationSource* cancel_on_resume = nullptr;
};

template <ScalarKey Key>
struct CountingSearcher final : inverted::Searcher<Key> {
    explicit CountingSearcher(int& calls) : calls_(calls) {
    }
    void
    DoSearch(const InvertedQuery<Key>&, BitmapCollector) override {
        ++calls_;
    }
    uint64_t
    DoCount(const InvertedQuery<Key>&) override {
        ++calls_;
        return 0;
    }
    int& calls_;
};

template <ScalarKey Key>
struct CountingIndex final : inverted::BackendIndex<Key> {
    int& calls;
    explicit CountingIndex(int& c) : calls(c) {
    }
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
        if constexpr (std::same_as<Key, Bytes>)
            return {.pattern = true, .prefixed_utf8_pattern = true};
        return {.phrase = true};
    }
    std::unique_ptr<inverted::Searcher<Key>>
    CreateSearcher(milvus::OpContext*, const SearchConfig&) const override {
        return std::make_unique<CountingSearcher<Key>>(calls);
    }
};

std::shared_ptr<InvertedIndex<int64_t>>
WrapFailureIndex(std::shared_ptr<FailureIndex> backend) {
    const auto rows = static_cast<uint64_t>(backend->rows);
    return InvertedIndex<int64_t>::Impl::FromBackend(
        std::move(backend), rows, false, nullptr);
}

TEST(InvertedSearcher, OwnsFailuresAcrossSyncAndAsyncDispatch) {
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
        auto index = WrapFailureIndex(std::make_shared<FailureIndex>());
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

TEST(InvertedSearcher, RejectsMoreHitsThanRows) {
    auto index = WrapFailureIndex(std::make_shared<FailureIndex>());
    auto s = index->CreateSearcher(nullptr).value();
    const int64_t key = 6;
    const In<int64_t> query{{&key, 1}};
    for (bool async : {false, true}) {
        auto result = async ? folly::coro::blockingWait(
                                  s->SearchAsync(query, CountCollector{}))
                            : s->Search(query, CountCollector{});
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error().Code(), ErrorCode::Unexpected);
        EXPECT_EQ(result.error().NativeCode(), milvus::UnexpectedError);
    }
}

TEST(InvertedSearcher, CountPreservesWidthAndDiscardsCancelledResults) {
    auto backend = std::make_shared<FailureIndex>();
    backend->rows = int64_t{1} << 32;
    auto index = WrapFailureIndex(backend);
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
            backend->cancel_on_resume = &cancel;
        auto request = index->CreateSearcher(nullptr).value();
        auto stopped =
            folly::coro::blockingWait(folly::coro::co_withCancellation(
                cancel.getToken(),
                request->SearchAsync(query, CountCollector{})));
        backend->cancel_on_resume = nullptr;
        ASSERT_FALSE(stopped);
        EXPECT_EQ(stopped.error().Code(), ErrorCode::Cancelled);
    }

    // Synchronous search also discards results cancelled during execution.
    {
        folly::CancellationSource cancel;
        milvus::OpContext ctx;
        ctx.cancellation_token = cancel.getToken();
        backend->cancel_on_resume = &cancel;
        auto request = index->CreateSearcher(&ctx).value();
        auto stopped = request->Search(query, CountCollector{});
        backend->cancel_on_resume = nullptr;
        ASSERT_FALSE(stopped);
        EXPECT_EQ(stopped.error().Code(), ErrorCode::Cancelled);
    }
    {
        auto empty_backend = std::make_shared<FailureIndex>();
        folly::CancellationSource cancel;
        milvus::OpContext ctx;
        ctx.cancellation_token = cancel.getToken();
        empty_backend->cancel_on_resume = &cancel;
        auto empty_index = WrapFailureIndex(empty_backend);
        auto request = empty_index->CreateSearcher(&ctx).value();
        auto stopped = request->Search(query, BitmapCollector{{{}, 0}});
        empty_backend->cancel_on_resume = nullptr;
        ASSERT_FALSE(stopped);
        EXPECT_EQ(stopped.error().Code(), ErrorCode::Cancelled);
    }
}

TEST(InvertedSearcher, RejectsUnsupportedQueriesBeforeDispatch) {
    int calls = 0;
    auto index = InvertedIndex<Utf8>::Impl::FromBackend(
        std::make_shared<CountingIndex<Utf8>>(calls), 0, false, nullptr);
    auto searcher = index->CreateSearcher(nullptr).value();
    const std::array<std::string_view, 2> terms{"red", "fox"};
    const std::array<uint32_t, 2> offsets{0, 1};
    const BitmapCollector out{{{}, 0}};
    const std::array<InvertedQuery<Utf8>, 2> unsupported{
        Phrase{terms, offsets}, Match{terms}};
    const auto check = [](const auto& result) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error().Code(), ErrorCode::Unsupported);
        EXPECT_EQ(result.error().NativeCode(), milvus::Unsupported);
    };
    for (const auto& query : unsupported) {
        EXPECT_FALSE(index->Supports(query));
        check(searcher->Search(query, out));
        check(searcher->Search(query, CountCollector{}));
        check(folly::coro::blockingWait(searcher->SearchAsync(query, out)));
        check(folly::coro::blockingWait(
            searcher->SearchAsync(query, CountCollector{})));
    }
    EXPECT_EQ(calls, 0);

    // A single term needs phrase support but no stored positions.
    const Phrase single{{terms.data(), 1}, {offsets.data(), 1}};
    EXPECT_TRUE(searcher->Search(single, out));
    EXPECT_TRUE(searcher->Search(single, CountCollector{}));
    EXPECT_EQ(calls, 2);
}

TEST(InvertedSearcher, ValidatesQueryInputsBeforeBackendDispatch) {
    int utf8_calls = 0;
    auto utf8_index = InvertedIndex<Utf8>::Impl::FromBackend(
        std::make_shared<CountingIndex<Utf8>>(utf8_calls), 0, false, nullptr);
    auto utf8 = utf8_index->CreateSearcher(nullptr).value();

    const std::array<std::string_view, 2> good_terms{"red", "fox"};
    const std::array<uint32_t, 1> short_offsets{0};
    const std::array<std::string_view, 1> bad_utf8{"\xff"};
    const std::array<uint32_t, 1> one_offset{0};
    const auto bad_kind = static_cast<PatternKind>(99);
    const auto bad_mode = static_cast<BitmapMode>(99);

    const std::array<InvertedQuery<Utf8>, 9> invalid_utf8_queries{
        Phrase{good_terms, short_offsets, 0},
        Phrase{bad_utf8, one_offset, 0},
        Fuzzy{good_terms, 3},
        Fuzzy{bad_utf8, 1},
        Match{bad_utf8, 1},
        In<Utf8>{bad_utf8},
        Range<Utf8>{RangeBound<Utf8>{"\xff"}, std::nullopt},
        Pattern{PatternKind::Prefix, "\xff"},
        Pattern{bad_kind, "ok"},
    };
    for (const auto& q : invalid_utf8_queries) {
        auto sync = utf8->Search(q, BitmapCollector{{{}, 0}});
        auto sync_count = utf8->Search(q, CountCollector{});
        auto async =
            folly::coro::blockingWait(utf8->SearchAsync(q, BitmapCollector{{{}, 0}}));
        auto async_count =
            folly::coro::blockingWait(utf8->SearchAsync(q, CountCollector{}));
        ASSERT_FALSE(sync);
        ASSERT_FALSE(sync_count);
        ASSERT_FALSE(async);
        ASSERT_FALSE(async_count);
        EXPECT_EQ(sync.error().Code(), ErrorCode::InvalidParameter);
        EXPECT_EQ(sync_count.error().Code(), ErrorCode::InvalidParameter);
        EXPECT_EQ(async.error().Code(), ErrorCode::InvalidParameter);
        EXPECT_EQ(async_count.error().Code(), ErrorCode::InvalidParameter);
    }
    auto bad_collector =
        utf8->Search(Match{good_terms, 1}, BitmapCollector{{{}, 0}, bad_mode});
    ASSERT_FALSE(bad_collector);
    EXPECT_EQ(bad_collector.error().Code(), ErrorCode::InvalidParameter);
    EXPECT_EQ(utf8_calls, 0);

    // Bytes queries permit arbitrary binary payloads except in PrefixedUtf8Pattern suffix.
    int bytes_calls = 0;
    auto bytes_index = InvertedIndex<Bytes>::Impl::FromBackend(
        std::make_shared<CountingIndex<Bytes>>(bytes_calls), 0, false, nullptr);
    auto bytes = bytes_index->CreateSearcher(nullptr).value();
    EXPECT_TRUE(bytes->Search(Pattern{PatternKind::Prefix, "\xff"},
                              BitmapCollector{{{}, 0}}));
    EXPECT_EQ(bytes_calls, 1);

    auto bad_suffix = bytes->Search(
        PrefixedUtf8Pattern{"\xff", Pattern{PatternKind::Prefix, "\xff"}},
        BitmapCollector{{{}, 0}});
    ASSERT_FALSE(bad_suffix);
    EXPECT_EQ(bad_suffix.error().Code(), ErrorCode::InvalidParameter);
    EXPECT_EQ(bytes_calls, 1);

    EXPECT_TRUE(bytes->Search(
        PrefixedUtf8Pattern{"\xff", Pattern{PatternKind::Prefix, "valid"}},
        BitmapCollector{{{}, 0}}));
    EXPECT_EQ(bytes_calls, 2);
}
}  // namespace
