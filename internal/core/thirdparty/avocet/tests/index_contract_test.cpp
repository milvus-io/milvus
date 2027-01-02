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

static_assert(ScalarKey<int64_t> && ScalarKey<Utf8>);
static_assert(!ScalarKey<std::vector<int64_t>>);
using Family = InvertedIndex<int64_t>;
static_assert(IndexContract<Family> && LoadableIndex<Family>);
static_assert(std::same_as<Family::Query, InvertedQuery<int64_t>>);
static_assert(std::same_as<Family::Searcher, InvertedSearcher<int64_t>>);
static_assert(std::same_as<Family::Source, IndexFile>);
static_assert(requires(Family::DirectorySource dir,
                       WriteDirectory& output,
                       std::string_view name,
                       const IndexWriter& writer) {
    {
        Family::Open(dir, {}, nullptr)
    } noexcept -> std::same_as<Result<std::shared_ptr<Family>>>;
    {
        Family::OpenAsync(dir, {}, nullptr)
    } -> std::same_as<folly::coro::Task<Result<std::shared_ptr<Family>>>>;
    {
        writer.WriteTo(output, nullptr)
    } noexcept -> std::same_as<Result<WrittenDirectory>>;
    {
        output.CreateOutput(name, nullptr)
    } noexcept -> std::same_as<Result<OutputFile>>;
    {
        output.FinishOutput(name, nullptr)
    } noexcept -> std::same_as<Result<void>>;
});
static_assert(std::same_as<Family::Writer, InvertedIndexWriter<int64_t>>);
template <class I>
concept ExposesBuildResult = requires { typename I::BuildResult; };
static_assert(!ExposesBuildResult<Family>);
static_assert(!std::copy_constructible<FileKey>);
static_assert(std::has_virtual_destructor_v<avocet::Index> &&
              !std::copy_constructible<avocet::Index>);
static_assert(std::is_abstract_v<IndexWriter>);
static_assert(requires(const Family& index, const IndexWriter& writer) {
    { index.Count() } noexcept -> std::same_as<uint64_t>;
    { writer.FinishedBytes() } noexcept -> std::same_as<size_t>;
});
static_assert(std::is_final_v<Family::Writer> &&
              !std::is_abstract_v<Family::Writer> &&
              !std::is_constructible_v<Family::Writer> &&
              !std::copy_constructible<Family::Writer>);
static_assert(std::is_final_v<Family> && !std::is_constructible_v<Family>);
static_assert(std::is_final_v<Family::Searcher> &&
              !std::is_constructible_v<Family::Searcher>);
template <class T>
concept CompleteType = requires { sizeof(T); };
static_assert(!CompleteType<Family::Impl>);
static_assert(!CompleteType<Family::Writer::Impl>);
static_assert(!CompleteType<Family::Searcher::Impl>);
static_assert(!CompleteType<FileKey::Access>);

struct ContractBase : avocet::Index {
    using Query = InvertedQuery<int64_t>;
    using Source = IndexFile;
    struct Searcher {
        Result<void>
        Search(const Query&, BitmapCollector) noexcept;
        Result<uint64_t>
        Search(const Query&, CountCollector) noexcept;
        folly::coro::Task<Result<void>>
        SearchAsync(Query, BitmapCollector) &;
        folly::coro::Task<Result<uint64_t>>
        SearchAsync(Query, CountCollector) &;
    };
    Result<std::unique_ptr<Searcher>>
    CreateSearcher(milvus::OpContext*, const SearchConfig& = {}) const noexcept;
};

// Vary just the transfer operation so the factory and search checks still pass.
template <class Transfer>
struct TransferFamily : ContractBase {
    struct Writer : IndexWriter, Transfer {
        using Config = InvertedBuildConfig;
        static Result<std::unique_ptr<Writer>>
        Create(const Config&) noexcept;
    };
};
struct MissingTransfer {};
struct WrongTransfer {
    Result<std::shared_ptr<avocet::Index>>
    IntoIndex(milvus::OpContext*) && noexcept;
};
struct ThrowingTransfer {
    Result<std::shared_ptr<TransferFamily<ThrowingTransfer>>>
    IntoIndex(milvus::OpContext*) &&;
};
struct LvalueTransfer {
    Result<std::shared_ptr<TransferFamily<LvalueTransfer>>>
    IntoIndex(milvus::OpContext*) noexcept;
};
struct ValidTransfer {
    Result<std::shared_ptr<TransferFamily<ValidTransfer>>>
    IntoIndex(milvus::OpContext*) && noexcept;
};
static_assert(IndexContract<TransferFamily<ValidTransfer>>);
static_assert(!IndexContract<TransferFamily<MissingTransfer>>);
static_assert(!IndexContract<TransferFamily<WrongTransfer>>);
static_assert(!IndexContract<TransferFamily<ThrowingTransfer>>);
static_assert(!IndexContract<TransferFamily<LvalueTransfer>>);

struct MissingFactory : ContractBase {
    struct Writer : IndexWriter {
        Result<std::shared_ptr<MissingFactory>>
        IntoIndex(milvus::OpContext*) && noexcept;
        using Config = InvertedBuildConfig;
    };
};
struct WrongBuildConfig : ContractBase {
    struct Writer : IndexWriter {
        Result<std::shared_ptr<WrongBuildConfig>>
        IntoIndex(milvus::OpContext*) && noexcept;
        struct Config {};
        static Result<std::unique_ptr<Writer>>
        Create(const InvertedBuildConfig&) noexcept;
    };
};
struct RvalueAsyncSearcher : avocet::Index {
    using Query = InvertedQuery<int64_t>;
    struct Writer : IndexWriter {
        Result<std::shared_ptr<RvalueAsyncSearcher>>
        IntoIndex(milvus::OpContext*) && noexcept;
        using Config = InvertedBuildConfig;
        static Result<std::unique_ptr<Writer>>
        Create(const Config&) noexcept;
    };
    struct Searcher {
        Result<void>
        Search(const Query&, BitmapCollector) noexcept;
        Result<uint64_t>
        Search(const Query&, CountCollector) noexcept;
        folly::coro::Task<Result<void>>
        SearchAsync(Query, BitmapCollector);
        folly::coro::Task<Result<uint64_t>>
        SearchAsync(Query, CountCollector);
    };
    Result<std::unique_ptr<Searcher>>
    CreateSearcher(milvus::OpContext*, const SearchConfig& = {}) const noexcept;
};
struct WrongOpen : ContractBase {
    static Result<LoadingResourceUsage>
    EstimateResources(const Properties&, const LoadConfig&) noexcept;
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
static_assert(!IndexContract<RvalueAsyncSearcher>);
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
    struct Writer : IndexWriter {
        Result<std::shared_ptr<TextIndex>>
        IntoIndex(milvus::OpContext*) && noexcept;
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
static_assert(!std::same_as<Text::Writer::Config, Terms::Writer::Config>);
static_assert(IndexContract<Terms> && LoadableIndex<Terms>);
static_assert(!IndexContract<TextIndex<Terms::Query>>);
static_assert(!AcceptsQuery<Terms, TextQuery>);
static_assert(!AcceptsQuery<Text, Terms::Query>);
static_assert(!AcceptsQuery<avocet::Index, TextQuery>);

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

// Link the application archive for each key. Invalid row counts and
// cancellation fail before backend lookup or any storage access.
template <LoadableIndex I>
void
CheckEntryPoints(milvus::OpContext& context) {
    auto writer = I::Writer::Create({.row_count = (uint64_t{1} << 32) + 1});
    ASSERT_FALSE(writer);
    EXPECT_EQ(writer.error().Code(), ErrorCode::InvalidParameter);

    auto sync = I::Open(IndexFile{nullptr}, {}, &context);
    ASSERT_FALSE(sync);
    EXPECT_EQ(sync.error().Code(), ErrorCode::Cancelled);
    auto async = folly::coro::blockingWait(
        I::OpenAsync(IndexFile{nullptr}, {}, &context));
    ASSERT_FALSE(async);
    EXPECT_EQ(async.error().Code(), ErrorCode::Cancelled);
}

TEST(AvocetIndex, WriterAndBothOpenModesLinkForEveryScalarKey) {
    folly::CancellationSource cancel;
    milvus::OpContext context;
    context.cancellation_token = cancel.getToken();
    cancel.requestCancellation();
    CheckEntryPoints<InvertedIndex<bool>>(context);
    CheckEntryPoints<InvertedIndex<int8_t>>(context);
    CheckEntryPoints<InvertedIndex<int16_t>>(context);
    CheckEntryPoints<InvertedIndex<int32_t>>(context);
    CheckEntryPoints<InvertedIndex<int64_t>>(context);
    CheckEntryPoints<InvertedIndex<float>>(context);
    CheckEntryPoints<InvertedIndex<double>>(context);
    CheckEntryPoints<InvertedIndex<Bytes>>(context);
    CheckEntryPoints<InvertedIndex<Utf8>>(context);
}

}  // namespace
