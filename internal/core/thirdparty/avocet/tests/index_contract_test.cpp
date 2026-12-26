// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <array>
#include <cstdint>
#include <memory>
#include <string_view>
#include <type_traits>
#include <vector>

#include <folly/coro/BlockingWait.h>
#include <gtest/gtest.h>

#include "avocet/inverted_index.h"
#include "common/OpContext.h"
#include "inverted/recording_index.h"

#if __has_include("avocet/component.h") ||                            \
                  __has_include(                                      \
                      "avocet/storage/file_range.h") ||               \
                      __has_include("avocet/inverted/component.h") || \
                                    __has_include("avocet/inverted/backend.h")
#error "SDK consumers must not inherit the internal include directory"
#endif
#if __has_include("internal/avocet/component.h") ||                  \
                  __has_include(                                     \
                      "internal/avocet/storage/file_range.h") ||     \
                      __has_include(                                 \
                          "internal/avocet/inverted/component.h") || \
                          __has_include("internal/avocet/inverted/backend.h")
#error "SDK consumers must not inherit the source include root"
#endif

namespace {
using namespace avocet;

using test::IndexState;
using test::RecordingIndex;

static_assert(ScalarKey<int64_t> && ScalarKey<Utf8>);
static_assert(!ScalarKey<std::vector<int64_t>>);
using Family = InvertedIndex<int64_t>;
static_assert(IndexContract<Family> && LoadableIndex<Family>);
static_assert(std::same_as<Family::Query, InvertedQuery<int64_t>>);
static_assert(std::same_as<Family::Searcher, InvertedSearcher<int64_t>>);
static_assert(std::same_as<Family::Source, IndexFile>);
static_assert(std::same_as<Family::Writer, InvertedIndexWriter<int64_t>>);
template <class I>
concept ExposesBuildResult = requires { typename I::BuildResult; };
static_assert(!ExposesBuildResult<Family>);
static_assert(!std::copy_constructible<FileKey>);
static_assert(std::has_virtual_destructor_v<avocet::Index> &&
              !std::copy_constructible<avocet::Index>);
static_assert(std::is_abstract_v<IndexWriter<Family>>);
static_assert(std::is_abstract_v<Family::Searcher>);

struct MissingFactory : Family {
    struct Writer : IndexWriter<MissingFactory> {
        using Config = InvertedBuildConfig;
    };
};
struct WrongBuildConfig : Family {
    struct Writer : IndexWriter<WrongBuildConfig> {
        struct Config {};
        static Result<std::unique_ptr<Writer>>
        Create(const InvertedBuildConfig&) noexcept;
    };
};
struct WrongOpen : Family {
    static Result<std::shared_ptr<avocet::Index>>
    Open(Source, const LoadConfig&, milvus::OpContext*) noexcept;
    static folly::coro::Task<Result<std::shared_ptr<WrongOpen>>>
    OpenAsync(Source, LoadConfig, milvus::OpContext*);
};
struct SyncOnly {
    using Source = IndexFile;
    static Result<LoadingResourceUsage>
    EstimateResources(const Properties&, const LoadConfig&) noexcept;
    static Result<std::shared_ptr<SyncOnly>>
    Open(Source, const LoadConfig&, milvus::OpContext*) noexcept;
};
struct WrongAsync : SyncOnly {
    static Result<std::shared_ptr<WrongAsync>>
    Open(Source, const LoadConfig&, milvus::OpContext*) noexcept;
    static folly::coro::Task<Result<std::shared_ptr<SyncOnly>>>
    OpenAsync(Source, LoadConfig, milvus::OpContext*);
};
struct MissingSource : avocet::Index {};
static_assert(!IndexContract<MissingFactory>);
static_assert(!IndexContract<WrongBuildConfig>);
static_assert(!LoadableIndex<MissingSource>);
static_assert(!LoadableIndex<WrongOpen>);
static_assert(!LoadableIndex<SyncOnly>);
static_assert(!LoadableIndex<WrongAsync>);

template <class S>
concept AsyncOnTemporary = requires(S&& s, BitmapCollector out) {
    std::move(s).SearchAsync(In<int64_t>{}, out);
};
static_assert(!AsyncOnTemporary<Family::Searcher>);

// This test family accepts raw text. Only signatures are needed to check
// interoperability with the typed API, so it has no backend or file format.
struct TextQuery {
    std::string_view text;
    std::string_view analyzer;
};

template <class Q>
struct TextIndex : avocet::Index {
    using Query = Q;
    struct Writer : IndexWriter<TextIndex> {
        struct Config {
            uint64_t row_count;
            std::string_view analyzer;
        };
        static Result<std::unique_ptr<Writer>>
        Create(const Config&) noexcept;
    };
    struct Searcher {
        Result<void>
        Search(const TextQuery&, BitmapCollector) noexcept;
        Result<uint64_t>
        Search(const TextQuery&, CountCollector) noexcept;
        folly::coro::Task<Result<void>>
        SearchAsync(TextQuery, BitmapCollector) &;
        folly::coro::Task<Result<uint64_t>>
        SearchAsync(TextQuery, CountCollector) &;
    };
    Result<std::unique_ptr<Searcher>>
    CreateSearcher(milvus::OpContext*, const SearchConfig& = {}) const noexcept;
};

template <class I, class Q>
concept AcceptsQuery =
    requires(typename I::Searcher& s, const Q& q, BitmapCollector out) {
        s.Search(q, out);
    } || requires(typename I::Searcher& s, const Q& q, BitmapCollector out) {
        s.SearchAsync(q, out);
    };

using Text = TextIndex<TextQuery>;
using Terms = InvertedIndex<Utf8>;
static_assert(IndexContract<Text> && !LoadableIndex<Text>);
static_assert(std::same_as<Terms::Writer::Config, InvertedBuildConfig>);
static_assert(std::same_as<Terms::Writer::Config, BuildConfig>);
static_assert(!std::same_as<Text::Writer::Config, Terms::Writer::Config>);
static_assert(IndexContract<Terms> && LoadableIndex<Terms>);
static_assert(!IndexContract<TextIndex<Terms::Query>>);
static_assert(!AcceptsQuery<Terms, TextQuery>);
static_assert(!AcceptsQuery<Text, Terms::Query>);
static_assert(!AcceptsQuery<avocet::Index, TextQuery>);

TEST(AvocetIndex, ShareOwnershipAcrossFamiliesAndKeepQueriesTyped) {
    IndexState state;
    state.caps = {.match = true};
    auto terms = std::make_shared<RecordingIndex<Utf8>>(state);
    auto text = std::make_shared<Text>();
    std::weak_ptr<Text> weak_text = text;
    std::vector<std::shared_ptr<avocet::Index>> indexes{terms, text};
    terms.reset();
    text.reset();
    EXPECT_EQ(state.indexes, 1);
    EXPECT_FALSE(weak_text.expired());

    EXPECT_FALSE(std::dynamic_pointer_cast<Terms>(indexes.back()));
    auto selected = std::dynamic_pointer_cast<Terms>(indexes.front());
    ASSERT_TRUE(selected);
    auto request = selected->CreateSearcher(nullptr).value();
    selected.reset();
    indexes.clear();
    EXPECT_TRUE(weak_text.expired());
    EXPECT_EQ(state.indexes, 1);
    const Terms::Query query = Match{};
    EXPECT_TRUE(request->Search(query, BitmapCollector{{{}, 0}}));
    request.reset();
    EXPECT_EQ(state.indexes, 0);
}

TEST(AvocetIndex, PhraseSupportDependsOnTheInvertedIndex) {
    const std::array<std::string_view, 2> terms{"red", "fox"};
    const std::array<uint32_t, 2> offsets{0, 1};
    const Terms::Query phrase = Phrase{terms, offsets};
    IndexState state;
    state.caps = {.phrase = true};
    RecordingIndex<Utf8> unpositioned(state);
    EXPECT_TRUE(
        unpositioned.Supports(Phrase{{terms.data(), 1}, {offsets.data(), 1}}));
    EXPECT_FALSE(unpositioned.Supports(phrase));
    IndexState with_positions;
    with_positions.caps = {.phrase = true, .positions = true};
    RecordingIndex<Utf8> positioned(with_positions);
    EXPECT_TRUE(positioned.Supports(phrase));
    EXPECT_FALSE(positioned.Supports(Match{terms}));
}

TEST(AvocetValidity, RequiresStorageForEveryRow) {
    const std::array<uint8_t, 1> bitmap{0x80};
    auto view = ValidityView::Create(bitmap, 8).value();
    EXPECT_TRUE(view.IsValid(7).value());
    EXPECT_FALSE(view.IsValid(8));
    EXPECT_TRUE(ValidityView::Create(bitmap, 0).value().DenseBitmap().empty());
    for (auto rows : {uint64_t{9}, UINT64_MAX}) {
        auto short_view = ValidityView::Create(bitmap, rows);
        ASSERT_FALSE(short_view);
        EXPECT_EQ(short_view.error().Code(), ErrorCode::InvalidParameter);
    }
}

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

}  // namespace
