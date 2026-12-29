// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <array>
#include <folly/coro/BlockingWait.h>

#include "arrow_helpers.h"
#include "common/OpContext.h"
#include "recording_backend.h"
#include "serialization.h"

namespace avocet::test {
namespace {

using Family = InvertedIndex<int64_t>;

TEST(InvertedIndex, BuildWriteTransferAndSearch) {
    auto state = StartRecording<int64_t>();
    auto writer = InvertedIndexWriter<int64_t>::Create(
                      {.row_count = 2, .options = kOptions})
                      .value();
    const std::array<int64_t, 2> keys{7, 9};
    const auto rows = Array<arrow::Int64Builder, int64_t>({7, 9});
    writer->AddRows(*rows, nullptr).value();
    EXPECT_EQ(state->keys, (std::vector<int64_t>{7, 9}));
    writer->Finish(nullptr).value();
    EXPECT_FALSE(writer->AddRows(*rows, nullptr));
    EXPECT_FALSE(writer->Finish(nullptr));

    static_assert(
        std::same_as<decltype(writer->Finish(nullptr)), Result<void>>);
    static_assert(std::same_as<decltype(std::move(*writer).IntoIndex(nullptr)),
                               Result<std::shared_ptr<Family>>>);
    const IndexWriterBase& serializable = *writer;
    EXPECT_EQ(serializable.MemoryUsage(), 123);
    const inverted::ComponentSink sink =
        [](inverted::ComponentKind, const internal::ComponentProducer&) {};
    for (int attempt = 0; attempt < 2; ++attempt)
        EmitComponents(*writer, sink, nullptr).value();
    auto index = std::move(*writer).IntoIndex(nullptr).value();
    EXPECT_FALSE(DescribeBuild(*writer));
    EXPECT_FALSE(EmitComponents(*writer, sink, nullptr));
    EXPECT_FALSE(std::move(*writer).IntoIndex(nullptr));
    EXPECT_EQ(index->Count(), 2);
    EXPECT_EQ(index->TermCount(), 2);

    const SearchConfig search{.max_scratch_bytes = 4096,
                              .options = {{"private_search", "value"}}};
    std::array<uint64_t, 1> bits{};
    {
        EXPECT_TRUE(index->Supports(In<int64_t>{keys}));
        EXPECT_FALSE(index->Supports(Range<int64_t>{}));
        EXPECT_FALSE(index->Validity());
        auto searcher = index->CreateSearcher(nullptr, search).value();
        static_assert(std::same_as<decltype(searcher),
                                   std::unique_ptr<Family::Searcher>>);
        const auto calls = state->calls;
        for (const auto output : {BitmapView{bits, 1},
                                  BitmapView{bits, 2, 63},
                                  BitmapView{bits, 2, SIZE_MAX}}) {
            const BitmapCollector out{output};
            auto sync = searcher->Search(In<int64_t>{keys}, out);
            auto async = folly::coro::blockingWait(
                searcher->SearchAsync(In<int64_t>{keys}, out));
            ASSERT_FALSE(sync);
            ASSERT_FALSE(async);
            EXPECT_EQ(sync.error().Code(), ErrorCode::InvalidParameter);
            EXPECT_EQ(async.error().Code(), ErrorCode::InvalidParameter);
        }
        EXPECT_EQ(state->calls, calls);
        // A backend can implement just the bitmap hook.
        auto count = searcher->Search(In<int64_t>{keys}, CountCollector{});
        ASSERT_FALSE(count);
        EXPECT_EQ(count.error().Code(), ErrorCode::Unsupported);
        auto async_count = folly::coro::blockingWait(
            searcher->SearchAsync(In<int64_t>{keys}, CountCollector{}));
        ASSERT_FALSE(async_count);
        EXPECT_EQ(async_count.error().Code(), ErrorCode::Unsupported);
        EXPECT_EQ(state->search.options, search.options);
        EXPECT_EQ(state->search.max_scratch_bytes, search.max_scratch_bytes);
        index.reset();
        EXPECT_EQ(state->indexes, 1);
        searcher->Search(In<int64_t>{keys}, BitmapCollector{{bits, 2}}).value();
    }
    EXPECT_EQ(state->indexes, 0);
    EXPECT_EQ(state->calls,
              (std::vector<std::string>{"builder",
                                        "add",
                                        "finish",
                                        "write",
                                        "write",
                                        "index",
                                        "searcher",
                                        "search"}));
}

TEST(InvertedIndex, MovingASearcherKeepsTheIndexAlive) {
    auto state = StartRecording<int64_t>();
    const std::array<int64_t, 2> keys{7, 9};
    std::array<uint64_t, 1> bits{};
    const auto make_searcher = [&] {
        auto next = InvertedIndexWriter<int64_t>::Create(
                        {.row_count = 0, .options = kOptions})
                        .value();
        next->Finish(nullptr).value();
        auto owner = std::move(*next).IntoIndex(nullptr).value();
        return owner->CreateSearcher(nullptr).value();
    };
    const int destroyed = state->destroyed_searchers;
    {
        auto source = make_searcher();
        auto target = make_searcher();
        EXPECT_EQ(state->indexes, 2);
        auto moved = std::move(source);
        EXPECT_EQ(state->destroyed_searchers, destroyed);
        target = std::move(moved);
        EXPECT_EQ(state->destroyed_searchers, destroyed + 1);
        EXPECT_EQ(state->indexes, 1);
        target->Search(In<int64_t>{keys}, BitmapCollector{{bits, 0}}).value();
        auto& alias = target;
        target = std::move(alias);
        EXPECT_EQ(state->destroyed_searchers, destroyed + 1);
        target->Search(In<int64_t>{keys}, BitmapCollector{{bits, 0}}).value();
    }
    EXPECT_EQ(state->destroyed_searchers, destroyed + 2);
    EXPECT_EQ(state->indexes, 0);
}

TEST(InvertedIndex, QueryCancellationFollowsTheRequest) {
    auto state = StartRecording<int64_t>();
    const std::array<int64_t, 2> keys{7, 9};
    std::array<uint64_t, 1> bits{};
    folly::CancellationSource cancellation;
    milvus::OpContext cancelled;
    cancelled.cancellation_token = cancellation.getToken();
    cancellation.requestCancellation();
    auto writer =
        Family::Writer::Create({.row_count = 7, .options = kOptions}).value();
    writer->AddRows(*Take(arrow::MakeArrayOfNull(arrow::int64(), 7)), nullptr)
        .value();
    writer->Finish(nullptr).value();
    auto valid_index = std::move(*writer).IntoIndex(nullptr).value();
    auto before = state->calls;
    ExpectNativeCode(valid_index->CreateSearcher(&cancelled),
                     milvus::FollyCancel);
    EXPECT_EQ(state->calls, before);

    state->null_searcher = true;
    ExpectNativeCode(valid_index->CreateSearcher(nullptr),
                     milvus::UnexpectedError);
    state->null_searcher = false;

    {
        folly::CancellationSource query_cancellation;
        milvus::OpContext query_context;
        query_context.cancellation_token = query_cancellation.getToken();
        auto query_searcher =
            valid_index->CreateSearcher(&query_context).value();
        auto moved = std::move(query_searcher);
        auto valid_searcher = valid_index->CreateSearcher(nullptr).value();
        valid_searcher = std::move(moved);
        valid_searcher->Search(In<int64_t>{keys}, BitmapCollector{{bits, 7}})
            .value();
        const auto n = state->calls.size();
        auto request = std::move(valid_searcher);
        auto pending =
            request->SearchAsync(In<int64_t>{keys}, BitmapCollector{{bits, 7}});
        EXPECT_EQ(state->calls.size(), n);
        valid_searcher =
            std::move(request);  // The pending task borrows the pointee.
        valid_index.reset();
        EXPECT_EQ(state->indexes, 1);
        folly::coro::blockingWait(std::move(pending)).value();
        ASSERT_EQ(state->calls.size(), n + 1);
        EXPECT_EQ(state->calls.back(), "search");

        before = state->calls;
        query_cancellation.requestCancellation();
        EXPECT_FALSE(moved);
        EXPECT_FALSE(query_searcher);
        ExpectNativeCode(
            valid_searcher->Search(In<int64_t>{keys}, CountCollector{}),
            milvus::FollyCancel);
        ExpectNativeCode(folly::coro::blockingWait(valid_searcher->SearchAsync(
                             In<int64_t>{keys}, CountCollector{})),
                         milvus::FollyCancel);
        ExpectNativeCode(folly::coro::blockingWait(valid_searcher->SearchAsync(
                             In<int64_t>{keys}, BitmapCollector{{bits, 7}})),
                         milvus::FollyCancel);
        ExpectNativeCode(valid_searcher->Search(In<int64_t>{keys},
                                                BitmapCollector{{bits, 7}}),
                         milvus::FollyCancel);
        EXPECT_EQ(state->calls, before);
    }
    EXPECT_EQ(state->indexes, 0);
}

TEST(InvertedIndex, ShareOwnershipAcrossFamiliesAndKeepQueriesTyped) {
    struct OtherFamily final : avocet::Index {};

    IndexState state;
    state.caps = {.match = true};
    auto terms = WrapRecordingIndex<Utf8>(state);
    auto other = std::make_shared<OtherFamily>();
    std::weak_ptr<OtherFamily> weak_other = other;
    std::vector<std::shared_ptr<avocet::Index>> indexes{terms, other};
    terms.reset();
    other.reset();
    EXPECT_EQ(state.indexes, 1);
    EXPECT_FALSE(weak_other.expired());

    EXPECT_FALSE(std::dynamic_pointer_cast<InvertedIndex<Utf8>>(indexes.back()));
    auto selected =
        std::dynamic_pointer_cast<InvertedIndex<Utf8>>(indexes.front());
    ASSERT_TRUE(selected);
    auto request = selected->CreateSearcher(nullptr).value();
    selected.reset();
    indexes.clear();
    EXPECT_TRUE(weak_other.expired());
    EXPECT_EQ(state.indexes, 1);
    const InvertedIndex<Utf8>::Query query = Match{};
    EXPECT_TRUE(request->Search(query, BitmapCollector{{{}, 0}}));
    request.reset();
    EXPECT_EQ(state.indexes, 0);
}

TEST(InvertedIndex, PhraseSupportDependsOnTheInvertedIndex) {
    const std::array<std::string_view, 2> terms{"red", "fox"};
    const std::array<uint32_t, 2> offsets{0, 1};
    const InvertedIndex<Utf8>::Query phrase = Phrase{terms, offsets};
    IndexState state;
    state.caps = {.phrase = true};
    auto unpositioned = WrapRecordingIndex<Utf8>(state);
    EXPECT_TRUE(unpositioned->Supports(
        Phrase{{terms.data(), 1}, {offsets.data(), 1}}));
    EXPECT_FALSE(unpositioned->Supports(phrase));
    IndexState with_positions;
    with_positions.caps = {.phrase = true, .positions = true};
    auto positioned = WrapRecordingIndex<Utf8>(with_positions);
    EXPECT_TRUE(positioned->Supports(phrase));
    EXPECT_FALSE(positioned->Supports(Match{terms}));
}

}  // namespace
}  // namespace avocet::test
