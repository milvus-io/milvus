// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "../support/serialization.h"
#include "avocet/config.h"
#include "avocet/inverted/backend.h"
#include "avocet/inverted_index.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "filemanager/impl/MemoryOutputStream.h"

#include <folly/coro/BlockingWait.h>
#include <gtest/gtest.h>
#include <algorithm>
#include <array>
#include <exception>
#include <optional>
#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <stdexcept>
#include <cstdio>
#include <cstdlib>
#include <unistd.h>
#include <vector>

namespace {

using namespace avocet;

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
    struct Writer : IndexWriter<MissingFactory> {};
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
static_assert(!LoadableIndex<MissingSource>);
static_assert(!LoadableIndex<WrongOpen>);
static_assert(!LoadableIndex<SyncOnly>);
static_assert(!LoadableIndex<WrongAsync>);

template <class S>
concept AsyncOnTemporary = requires(S&& s, BitmapCollector out) {
    std::move(s).SearchAsync(In<int64_t>{}, out);
};
static_assert(!AsyncOnTemporary<Family::Searcher>);

struct State {
    LoadingResourceUsage estimate{{256, 128}, {64, 8}, {32, 4}};
    std::vector<std::string> calls;
    Properties build;
    SearchConfig search;
    InvertedCapabilities caps{.in = true};
    std::shared_ptr<arrow::ArrayData> last_rows;
    std::vector<int64_t> keys;
    uint64_t documents = 0;
    std::optional<internal::ComponentFormat> position_format;
    int indexes = 0;
    int destroyed_searchers = 0;
    int live_builders = 0;
    int live_payloads = 0;
    std::exception_ptr append_failure;
    bool null_builder = false;
    bool wrong_rows = false;
    bool null_searcher = false;
    bool fail_finish = false;
    bool null_finish = false;
    bool fail_into = false;
    bool null_into = false;
    bool fail_write = false;
    bool supports = true;
};

template <ScalarKey Key>
class RequestState final : public avocet::InvertedSearcher<Key> {
 public:
    RequestState(const InvertedIndex<Key>& index,
                 milvus::OpContext* context,
                 State& state,
                 std::weak_ptr<int> owner_lifetime)
        : InvertedSearcher<Key>(index, context),
          state_(state),
          owner_lifetime_(std::move(owner_lifetime)) {
    }

    ~RequestState() override {
        EXPECT_FALSE(owner_lifetime_.expired());
        ++state_.destroyed_searchers;
    }

    void
    DoSearch(const InvertedQuery<Key>&, BitmapCollector) override {
        EXPECT_EQ(state_.indexes, 1);
        state_.calls.push_back("search");
    }

 private:
    State& state_;
    std::weak_ptr<int> owner_lifetime_;
};

template <ScalarKey Key>
class RecordingIndex final : public InvertedIndex<Key> {
 public:
    explicit RecordingIndex(State& state) : state_(state) {
        ++state_.indexes;
    }

    ~RecordingIndex() override {
        --state_.indexes;
    }

    int64_t
    Count() const noexcept override {
        return state_.documents;
    }

    InvertedCapabilities
    Caps() const noexcept override {
        return state_.caps;
    }
    uint64_t
    TermCount() const noexcept override {
        return state_.keys.size();
    }

    std::unique_ptr<avocet::InvertedSearcher<Key>>
    DoCreateSearcher(milvus::OpContext* context,
                     const SearchConfig& config) const override {
        state_.search = config;
        state_.calls.push_back("searcher");
        if (state_.null_searcher)
            return nullptr;
        return std::make_unique<RequestState<Key>>(
            *this, context, state_, lifetime_);
    }

 private:
    State& state_;
    std::shared_ptr<int> lifetime_ = std::make_shared<int>();
};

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
        static Result<std::unique_ptr<Writer>>
        Create(const BuildConfig&) noexcept;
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
static_assert(IndexContract<Terms> && LoadableIndex<Terms>);
static_assert(!IndexContract<TextIndex<Terms::Query>>);
static_assert(!AcceptsQuery<Terms, TextQuery>);
static_assert(!AcceptsQuery<Text, Terms::Query>);
static_assert(!AcceptsQuery<avocet::Index, TextQuery>);

TEST(AvocetIndex, ShareOwnershipAcrossFamiliesAndKeepQueriesTyped) {
    State state;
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
    State state;
    state.caps = {.phrase = true};
    RecordingIndex<Utf8> unpositioned(state);
    EXPECT_TRUE(
        unpositioned.Supports(Phrase{{terms.data(), 1}, {offsets.data(), 1}}));
    EXPECT_FALSE(unpositioned.Supports(phrase));
    State with_positions;
    with_positions.caps = {.phrase = true, .positions = true};
    RecordingIndex<Utf8> positioned(with_positions);
    EXPECT_TRUE(positioned.Supports(phrase));
    EXPECT_FALSE(positioned.Supports(Match{terms}));
}

template <ScalarKey Key>
class Built final : public inverted::BuildResult<Key> {
 public:
    explicit Built(State& state) : state_(state) {
        ++state_.live_payloads;
    }
    ~Built() override {
        --state_.live_payloads;
    }

    size_t
    PayloadBytes() const noexcept override {
        return 123;
    }

    inverted::ComponentStats
    Describe() const override {
        return {{state_.documents,
                 {"test.dict", 1},
                 {"test.post", 1},
                 state_.position_format},
                64,
                128,
                256};
    }

    void
    WritePayload(const inverted::ComponentWriter&,
                 milvus::OpContext*) const override {
        state_.calls.push_back("write");
        if (state_.fail_write)
            throw milvus::SegcoreError(milvus::FollyCancel,
                                       "injected write cancellation");
    }

    std::shared_ptr<InvertedIndex<Key>>
        OpenBuilt(milvus::OpContext*) && override {
        state_.calls.push_back("index");
        if (state_.fail_into)
            throw milvus::SegcoreError(milvus::FollyCancel,
                                       "injected conversion cancellation");
        if (state_.null_into)
            return nullptr;
        return std::make_shared<RecordingIndex<Key>>(state_);
    }

 private:
    State& state_;
};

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

template <ScalarKey Key>
class Builder final : public inverted::Builder<Key> {
 public:
    Builder(const BuildConfig& config, State& state)
        : inverted::Builder<Key>(config.row_count, config.with_positions),
          state_(state) {
        ++state_.live_builders;
    }
    ~Builder() override {
        --state_.live_builders;
    }

    void
    AddRows(const arrow::Array& rows, milvus::OpContext*) override {
        state_.calls.push_back("add");
        state_.last_rows = rows.data();
        if constexpr (std::same_as<Key, int64_t>) {
            state_.keys.clear();
            if (rows.type_id() == arrow::Type::INT64) {
                const auto& numbers =
                    static_cast<const arrow::Int64Array&>(rows);
                for (int64_t i = 0; i < rows.length(); ++i)
                    if (rows.IsValid(i)) {
                        state_.keys.push_back(numbers.Value(i));
                        if (state_.append_failure)
                            std::rethrow_exception(state_.append_failure);
                    }
            }
        }
    }

    std::unique_ptr<inverted::BuildResult<Key>>
        Finish(milvus::OpContext*) && override {
        state_.calls.push_back("finish");
        if (state_.fail_finish)
            throw std::runtime_error("injected build failure");
        if (state_.null_finish)
            return nullptr;
        return std::make_unique<Built<Key>>(state_);
    }

 private:
    State& state_;
};

template <ScalarKey Key>
inverted::Writer<Key>
MakeWriter(const BuildConfig& config, State& state) {
    return inverted::Writer<Key>(config,
                                 std::make_unique<Builder<Key>>(config, state));
}

TEST(AvocetWriter, FinishReleasesEncoderAndRetainsPayloadUntilTransfer) {
    State state;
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

TEST(AvocetWriter, TerminalFailuresReleaseBuildResources) {
    State state;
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

TEST(AvocetWriter, SerializationGuardsReleaseOnFailure) {
    State state;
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

TEST(AvocetComponents, EmptyIndexPreservesRequestedPositionMode) {
    for (bool positioned : {false, true}) {
        State state;
        auto writer = MakeWriter<Utf8>(
            {.row_count = 0, .with_positions = positioned}, state);
        writer.Finish(nullptr).value();
        for (bool reported : {false, true}) {
            state.position_format.reset();
            if (reported)
                state.position_format =
                    internal::ComponentFormat{"test.positions", 1};
            auto metadata = avocet::test::DescribeBuild(writer);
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

template <ScalarKey Key>
class RecordingBackend final : public inverted::Backend<Key> {
 public:
    explicit RecordingBackend(std::shared_ptr<State> state)
        : state_(std::move(state)) {
    }

    std::unique_ptr<inverted::Builder<Key>>
    CreateBuilder(const BuildConfig& config) const override {
        state_->calls.push_back("builder");
        state_->build = config.options;
        state_->documents = config.row_count;
        if (state_->null_builder)
            return nullptr;
        if (state_->wrong_rows)
            return std::make_unique<Builder<Key>>(
                BuildConfig{.row_count = config.row_count + 1}, *state_);
        return std::make_unique<Builder<Key>>(config, *state_);
    }

    bool
    Supports(const inverted::IndexInfo&) const noexcept override {
        return state_->supports;
    }

    LoadingResourceUsage
    EstimateResources(const inverted::ComponentStats& facts,
                      const LoadConfig& config) const override {
        EXPECT_EQ(config.options, state_->build);
        EXPECT_EQ(facts.dictionary_bytes, 128);
        EXPECT_EQ(facts.info.row_count, state_->documents);
        return state_->estimate;
    }

    std::shared_ptr<InvertedIndex<Key>>
    Open(inverted::Components,
         const LoadConfig&,
         milvus::OpContext*) const override {
        throw std::logic_error("unexpected Open call");
    }

    folly::coro::Task<std::shared_ptr<InvertedIndex<Key>>>
    OpenAsync(inverted::Components source,
              LoadConfig config,
              milvus::OpContext* context) const override {
        co_return Open(std::move(source), config, context);
    }

 private:
    std::shared_ptr<State> state_;
};

// Test fixtures fail immediately if Arrow cannot construct the requested data.
void
CheckArrow(const arrow::Status& status) {
    if (!status.ok())
        throw std::runtime_error(status.ToString());
}

template <typename T>
T
Take(arrow::Result<T> result) {
    CheckArrow(result.status());
    return std::move(result).ValueOrDie();
}

template <typename Builder, typename Value>
std::shared_ptr<arrow::Array>
Array(std::initializer_list<Value> values) {
    Builder builder;
    for (const auto& value : values) CheckArrow(builder.Append(value));
    return Take(builder.Finish());
}

std::shared_ptr<arrow::Array>
PositionedRows(bool null_position = false, uint32_t last_position = 2) {
    auto terms = Array<arrow::StringBuilder, std::string>({"red", "fox"});
    arrow::UInt32Builder positions;
    CheckArrow(positions.Append(0));
    if (null_position)
        CheckArrow(positions.AppendNull());
    else
        CheckArrow(positions.Append(last_position));
    auto tokens = Take(
        arrow::StructArray::Make({terms, Take(positions.Finish())},
                                 std::vector<std::string>{"term", "position"}));
    auto offsets = Array<arrow::Int32Builder, int32_t>({0, 2, 2});
    return Take(arrow::ListArray::FromArrays(*offsets, *tokens));
}

TEST(AvocetArrowInput, CancellableValidationKeepsUtf8Boundaries) {
    folly::CancellationSource source;
    milvus::OpContext context;
    context.cancellation_token = source.getToken();

    // A four-byte code point straddles the first validation boundary.
    const std::string prefix((1 << 20) - 1, 'a');
    const auto valid = prefix + "\xf0\x9f\x8c\x8d";
    const auto make_rows =
        [](const std::string& text,
           bool positioned) -> std::shared_ptr<arrow::Array> {
        auto terms = Array<arrow::LargeStringBuilder, std::string>({text});
        if (!positioned)
            return terms;
        auto tokens = Take(arrow::StructArray::Make(
            {terms, Array<arrow::UInt32Builder, uint32_t>({0})},
            std::vector<std::string>{"term", "position"}));
        return Take(arrow::ListArray::FromArrays(
            *Array<arrow::Int32Builder, int32_t>({0, 1}), *tokens));
    };
    for (bool positioned : {false, true}) {
        State state;
        auto writer = MakeWriter<Utf8>(
            {.row_count = 1, .with_positions = positioned}, state);
        for (const auto& text : {prefix + "\xf0\x9f", valid + "\xff"}) {
            auto bad = writer.AddRows(*make_rows(text, positioned), &context);
            ASSERT_FALSE(bad);
            EXPECT_EQ(bad.error().Code(), ErrorCode::InvalidParameter);
        }
        EXPECT_TRUE(state.calls.empty());
        auto rows = make_rows(valid, positioned);
        ASSERT_TRUE(writer.AddRows(*rows, &context));
        EXPECT_EQ(state.last_rows, rows->data());
    }
}

TEST(AvocetArrowInput, CancellableValidationChecksOffsetsAndNullCounts) {
    folly::CancellationSource source;
    milvus::OpContext context;
    context.cancellation_token = source.getToken();
    State state;
    auto writer = MakeWriter<Bytes>({.row_count = 3}, state);
    auto input = Array<arrow::BinaryBuilder, std::string>({"a", "b", "c"});
    auto offsets = input->data()->Copy();
    offsets->buffers[1] = arrow::Buffer::FromVector<int32_t>({0, 2, 1, 3});
    auto bitmap = input->data()->Copy();
    bitmap->buffers[0] = arrow::Buffer::FromVector<uint8_t>({0x07});
    bitmap->null_count = 1;
    for (const auto& data : {offsets, bitmap}) {
        auto bad = writer.AddRows(*arrow::MakeArray(data), &context);
        ASSERT_FALSE(bad);
        EXPECT_EQ(bad.error().Code(), ErrorCode::InvalidParameter);
    }
    EXPECT_TRUE(state.calls.empty());
    EXPECT_TRUE(writer.AddRows(*input, &context));
}

// Simulate Arrow memory that cannot be dereferenced on the CPU.
class DeviceBuffer final : public arrow::Buffer {
 public:
    explicit DeviceBuffer(int64_t size) : arrow::Buffer(nullptr, size) {
        is_cpu_ = false;
    }
};

void
CheckDeviceBuffers(const Properties& options, State& state) {
    auto writer = InvertedIndexWriter<Utf8>::Create({.row_count = 2,
                                                     .with_positions = true,
                                                     .store_validity = true,
                                                     .options = options})
                      .value();
    const auto before = state.calls;
    auto reject = [&](std::initializer_list<size_t> path, size_t slot) {
        auto data = PositionedRows()->data();
        auto target = data;
        for (auto child : path) target = target->child_data.at(child);
        auto& buffer = target->buffers.at(slot);
        if (slot == 0)
            target->null_count = 1;
        buffer = std::make_shared<DeviceBuffer>(buffer ? buffer->size() : 1);
        auto result = writer->AddRows(*arrow::MakeArray(data), nullptr);
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error().Code(), ErrorCode::InvalidParameter);
        EXPECT_EQ(result.error().NativeCode(), milvus::InvalidParameter);
    };
    reject({}, 0);      // List validity with a known null count.
    reject({}, 1);      // List offsets.
    reject({0}, 0);     // Struct validity.
    reject({0, 0}, 0);  // Term validity.
    reject({0, 0}, 2);  // Term bytes.
    reject({0, 1}, 1);  // Position values.
    EXPECT_EQ(state.calls, before);
    writer->AddRows(*PositionedRows(), nullptr).value();
    EXPECT_TRUE(writer->Finish(nullptr));
}

void
CheckAppendFailures(const Properties& options, State& state) {
    const auto rows = Array<arrow::Int64Builder, int64_t>({7, 9});
    for (bool validity : {false, true}) {
        for (bool cancel : {false, true}) {
            auto writer = InvertedIndexWriter<int64_t>::Create(
                              {.row_count = 2,
                               .store_validity = validity,
                               .options = options})
                              .value();
            state.append_failure =
                cancel ? std::make_exception_ptr(milvus::SegcoreError(
                             milvus::FollyCancel, "injected cancellation"))
                       : std::make_exception_ptr(std::bad_alloc{});
            auto result = writer->AddRows(*rows, nullptr);
            state.append_failure = nullptr;
            ASSERT_FALSE(result);
            EXPECT_FALSE(writer->IsUsable());
            EXPECT_EQ(result.error().Code(),
                      cancel ? ErrorCode::Cancelled : ErrorCode::OutOfMemory);
            EXPECT_EQ(result.error().NativeCode(),
                      cancel ? milvus::FollyCancel : milvus::MemAllocateFailed);
            EXPECT_EQ(state.keys, (std::vector<int64_t>{7}));
            const auto before = state.calls;
            EXPECT_FALSE(writer->AddRows(*rows, nullptr));
            EXPECT_FALSE(writer->Finish(nullptr));
            EXPECT_EQ(state.calls, before);
        }
    }

    auto writer =
        InvertedIndexWriter<int64_t>::Create(
            {.row_count = 2, .store_validity = true, .options = options})
            .value();
    writer->AddRows(*rows->Slice(0, 1), nullptr).value();
    const auto before = state.calls;
    auto missing = writer->Finish(nullptr);
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error().Code(), ErrorCode::InvalidParameter);

    // Capacity takes precedence over validation of the malformed payload.
    auto invalid = rows->data()->Copy();
    invalid->length = 100;
    auto excess = writer->AddRows(*arrow::MakeArray(invalid), nullptr);
    ASSERT_FALSE(excess);
    EXPECT_EQ(excess.error().Code(), ErrorCode::InvalidParameter);
    EXPECT_NE(excess.error().Message().find("declared document count"),
              std::string_view::npos);
    auto negative = rows->Slice(0, 1);
    negative->data()->length = -1;
    auto bad_length = writer->AddRows(*negative, nullptr);
    ASSERT_FALSE(bad_length);
    EXPECT_EQ(bad_length.error().Code(), ErrorCode::InvalidParameter);

    auto inaccessible = rows->Slice(0, 1)->data();
    inaccessible->buffers[0] = std::make_shared<DeviceBuffer>(1);
    inaccessible->null_count = 1;
    auto rejected = writer->AddRows(*arrow::MakeArray(inaccessible), nullptr);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error().Code(), ErrorCode::InvalidParameter);
    EXPECT_EQ(state.calls, before);

    writer->AddRows(*Take(arrow::MakeArrayOfNull(arrow::int64(), 1)), nullptr)
        .value();
    writer->Finish(nullptr).value();
    auto index = std::move(*writer).IntoIndex(nullptr).value();
    auto validity = index->Validity();
    ASSERT_TRUE(validity);
    EXPECT_TRUE(validity->IsValid(0).value());
    EXPECT_FALSE(validity->IsValid(1).value());
}

// A single registry lifecycle keeps this test independent of test execution order.
TEST(AvocetFacadeContract, DispatchOwnershipAndFailure) {
    auto state = std::make_shared<State>();
    auto backend = std::make_shared<RecordingBackend<int64_t>>(state);
    inverted::RegisterBackend<int64_t>("contract-test", backend).value();
    // The last owner of a duplicate can reenter registration on destruction.
    const std::string long_name(80, 'x');
    bool reentered = false;
    auto rejected = std::shared_ptr<RecordingBackend<int64_t>>(
        new RecordingBackend<int64_t>(state),
        [&](RecordingBackend<int64_t>* ptr) {
            delete ptr;
            reentered = inverted::RegisterBackend<int64_t>(long_name, backend)
                            .hasValue();
        });
    EXPECT_FALSE(inverted::RegisterBackend<int64_t>("contract-test",
                                                    std::move(rejected)));
    EXPECT_TRUE(reentered);
    EXPECT_FALSE(inverted::RegisterBackend<int64_t>("", backend));
    EXPECT_FALSE(inverted::RegisterBackend<int64_t>("null", nullptr));

    const avocet::Properties options{{"index_type", "INVERTED"},
                                     {"inverted_backend", "contract-test"},
                                     {"private_key", "value"}};
    for (bool validity : {false, true}) {
        auto too_many =
            Family::Writer::Create({.row_count = (uint64_t{1} << 32) + 1,
                                     .store_validity = validity,
                                     .options = options});
        ASSERT_FALSE(too_many);
        EXPECT_EQ(too_many.error().Code(), ErrorCode::InvalidParameter);
    }
    EXPECT_TRUE(state->calls.empty());
    auto writer = InvertedIndexWriter<int64_t>::Create(
                      {.row_count = 2, .options = options})
                      .value();
    EXPECT_EQ(state->build, options);
    EXPECT_FALSE((InvertedIndexWriter<int64_t>::Create({.row_count = 0})));
    EXPECT_FALSE(inverted::RegisterBackend<int64_t>("late", backend));
    EXPECT_FALSE((InvertedIndexWriter<int64_t>::Create(
        {.row_count = 0, .options = {{"inverted_backend", "unknown"}}})));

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
    const inverted::ComponentWriter sink =
        [](inverted::ComponentKind, const internal::ComponentProducer&) {};
    for (int attempt = 0; attempt < 2; ++attempt)
        avocet::test::EmitComponents(*writer, sink, nullptr).value();

    const auto metadata = avocet::test::DescribeBuild(*writer).value();
    EXPECT_EQ(GetIndexFamily(metadata).value(), IndexFamily::Inverted);
    EXPECT_FALSE(metadata.contains("private_key"));
    const LoadConfig admission{.options = options};
    const auto estimate = [&](const Properties& properties) {
        return InvertedIndex<int64_t>::EstimateResources(properties, admission);
    };
    const auto usage = estimate(metadata).value();
    EXPECT_EQ(usage.resident.memory_bytes, 256);
    EXPECT_EQ(usage.resident.file_bytes, 128);
    EXPECT_EQ(usage.private_overhead.memory_bytes, 64);
    EXPECT_EQ(usage.shared_overhead.memory_bytes, 32);
    EXPECT_EQ(usage.shared_overhead.file_bytes, 4);

    for (const auto& [name, value] : metadata) {
        auto incomplete = metadata;
        incomplete.erase(name);
        EXPECT_FALSE(estimate(incomplete)) << name;
    }
    auto invalid = metadata;
    invalid["avocet.family"] = "other";
    EXPECT_EQ(GetIndexFamily(invalid).error().Code(),
              avocet::ErrorCode::Unsupported);
    EXPECT_FALSE(estimate(invalid));
    invalid = metadata;
    invalid["avocet.version"] = "2";
    EXPECT_EQ(estimate(invalid).error().Code(), avocet::ErrorCode::Unsupported);
    invalid = metadata;
    invalid["avocet.rows"] = "2x";
    EXPECT_EQ(estimate(invalid).error().Code(), avocet::ErrorCode::CorruptData);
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
    EXPECT_EQ(estimate(invalid).error().Code(), avocet::ErrorCode::CorruptData);
    state->estimate.resident.memory_bytes = -1;
    EXPECT_EQ(estimate(metadata).error().Code(), avocet::ErrorCode::Unexpected);
    state->estimate.resident.memory_bytes = INT64_MAX;
    EXPECT_EQ(estimate(metadata).error().Code(), avocet::ErrorCode::Unexpected);
    state->estimate.resident.memory_bytes = 256;
    EXPECT_FALSE(InvertedIndex<Utf8>::EstimateResources(metadata, admission));
    state->supports = false;
    EXPECT_EQ(estimate(metadata).error().Code(),
              avocet::ErrorCode::InvalidConfiguration);
    state->supports = true;

    auto index = std::move(*writer).IntoIndex(nullptr).value();
    EXPECT_FALSE(avocet::test::DescribeBuild(*writer));
    EXPECT_FALSE(avocet::test::EmitComponents(*writer, sink, nullptr));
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
        // Existing extensions can implement just the bitmap hook.
        auto count = searcher->Search(In<int64_t>{keys}, CountCollector{});
        ASSERT_FALSE(count);
        EXPECT_EQ(count.error().Code(), avocet::ErrorCode::Unsupported);
        auto async_count = folly::coro::blockingWait(
            searcher->SearchAsync(In<int64_t>{keys}, CountCollector{}));
        ASSERT_FALSE(async_count);
        EXPECT_EQ(async_count.error().Code(), avocet::ErrorCode::Unsupported);
        EXPECT_EQ(state->search.options, search.options);
        EXPECT_EQ(state->search.max_scratch_bytes, search.max_scratch_bytes);
        index.reset();
        EXPECT_EQ(state->indexes, 1);
        searcher->Search(In<int64_t>{keys}, avocet::BitmapCollector{{bits, 2}})
            .value();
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

    const auto make_view = [&] {
        auto next = InvertedIndexWriter<int64_t>::Create(
                        {.row_count = 0, .options = options})
                        .value();
        next->Finish(nullptr).value();
        auto owner = std::move(*next).IntoIndex(nullptr).value();
        return owner->CreateSearcher(nullptr).value();
    };
    const int destroyed = state->destroyed_searchers;
    {
        auto source = make_view();
        auto target = make_view();
        EXPECT_EQ(state->indexes, 2);
        auto moved = std::move(source);
        EXPECT_EQ(state->destroyed_searchers, destroyed);
        target = std::move(moved);
        EXPECT_EQ(state->destroyed_searchers, destroyed + 1);
        EXPECT_EQ(state->indexes, 1);
        target->Search(In<int64_t>{keys}, avocet::BitmapCollector{{bits, 0}})
            .value();
        auto& alias = target;
        target = std::move(alias);
        EXPECT_EQ(state->destroyed_searchers, destroyed + 1);
        target->Search(In<int64_t>{keys}, avocet::BitmapCollector{{bits, 0}})
            .value();
    }
    EXPECT_EQ(state->destroyed_searchers, destroyed + 2);
    EXPECT_EQ(state->indexes, 0);

    auto expect_code = [](const auto& result, milvus::ErrorCode code) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error().NativeCode(), code);
    };

    const Properties empty_selector{{"inverted_backend", ""}};
    const auto before_config = state->calls;
    expect_code(InvertedIndexWriter<int64_t>::Create(
                    {.row_count = 0, .options = empty_selector}),
                milvus::ConfigInvalid);
    LoadConfig load;
    load.options = empty_selector;
    expect_code(Family::Open(IndexFile{nullptr}, load, nullptr),
                milvus::ConfigInvalid);
    expect_code(folly::coro::blockingWait(
                    Family::OpenAsync(IndexFile{nullptr}, load, nullptr)),
                milvus::ConfigInvalid);

    load.options = {{"inverted_backend", "missing"}};
    // Backend selection must finish before reading the file size.
    expect_code(Family::Open(IndexFile{nullptr}, load, nullptr),
                milvus::Unsupported);
    expect_code(folly::coro::blockingWait(
                    Family::OpenAsync(IndexFile{nullptr}, load, nullptr)),
                milvus::Unsupported);
    EXPECT_EQ(state->calls, before_config);

    state->null_builder = true;
    expect_code(Family::Writer::Create({.row_count = 0, .options = options}),
                milvus::UnexpectedError);
    state->null_builder = false;
    state->wrong_rows = true;
    expect_code(Family::Writer::Create({.row_count = 0, .options = options}),
                milvus::UnexpectedError);
    state->wrong_rows = false;

    // An n-gram caller uses the same inverted-index facade.
    const Properties selection{{"index_type", "NGRAM"},
                               {"inverted_backend", "contract-test"},
                               {"component_option", "opaque"}};
    const Properties long_id{{"inverted_backend", long_name}};
    EXPECT_TRUE(Family::Writer::Create({.row_count = 0, .options = long_id}));
    CheckAppendFailures(options, *state);

    auto selected = InvertedIndexWriter<int64_t>::Create(
                        {.row_count = 0, .options = selection})
                        .value();
    EXPECT_EQ(state->build, selection);

    auto validated = InvertedIndexWriter<int64_t>::Create(
                         {.row_count = 7, .options = options})
                         .value();
    const auto wrong = Array<arrow::Int32Builder, int32_t>({7, 9});
    const auto before_validation = state->calls;
    expect_code(validated->AddRows(*wrong, nullptr), milvus::InvalidParameter);
    auto malformed = rows->data()->Copy();
    malformed->length = 3;  // Valid object, insufficient values buffer.
    expect_code(validated->AddRows(*arrow::MakeArray(malformed), nullptr),
                milvus::InvalidParameter);
    EXPECT_EQ(state->calls, before_validation);

    const auto empty_rows = Array<arrow::Int64Builder, int64_t>({});
    validated->AddRows(*empty_rows, nullptr).value();
    arrow::Int64Builder nullable;
    CheckArrow(nullable.Append(99));
    CheckArrow(nullable.AppendNull());
    CheckArrow(nullable.Append(7));
    CheckArrow(nullable.Append(9));
    auto slice = Take(nullable.Finish())->Slice(1, 2);
    validated->AddRows(*slice, nullptr).value();
    EXPECT_EQ(state->last_rows, slice->data());
    EXPECT_EQ(state->keys, (std::vector<int64_t>{7}));
    EXPECT_EQ(state->last_rows->offset, 1);

    auto list_offsets = Array<arrow::Int32Builder, int32_t>({0, 0, 2});
    auto lists = Take(arrow::ListArray::FromArrays(*list_offsets, *rows));
    validated->AddRows(*lists, nullptr).value();
    EXPECT_EQ(state->last_rows, lists->data());
    auto large_offsets = Array<arrow::Int64Builder, int64_t>({0, 2});
    auto large_lists =
        Take(arrow::LargeListArray::FromArrays(*large_offsets, *rows));
    validated->AddRows(*large_lists, nullptr).value();
    EXPECT_EQ(state->last_rows, large_lists->data());

    auto bad_offsets = Array<arrow::Int32Builder, int32_t>({0, 2, 1, 2});
    auto bad_list_data =
        arrow::ArrayData::Make(arrow::list(arrow::int64()),
                               3,
                               {nullptr, bad_offsets->data()->buffers[1]},
                               {rows->data()});
    expect_code(validated->AddRows(*arrow::MakeArray(bad_list_data), nullptr),
                milvus::InvalidParameter);
    validated->AddRows(*rows, nullptr).value();

    // IPC preserves schema, validity and positions, without repacking the input.
    auto ipc_rows = PositionedRows();
    auto schema = arrow::schema({arrow::field("rows", ipc_rows->type())});
    auto path = ::testing::TempDir() + "avocet-ipc-XXXXXX";
    const int fd = mkstemp(path.data());
    ASSERT_GE(fd, 0);
    struct RemoveFile {
        std::string path;
        ~RemoveFile() {
            std::remove(path.c_str());
        }
    } cleanup{path};

    auto output_result = arrow::io::FileOutputStream::Open(fd);
    if (!output_result.ok())
        close(fd);
    auto output = Take(std::move(output_result));
    auto ipc_writer = Take(arrow::ipc::MakeFileWriter(output, schema));
    CheckArrow(ipc_writer->WriteRecordBatch(
        *arrow::RecordBatch::Make(schema, 2, {ipc_rows})));
    CheckArrow(ipc_writer->Close());
    CheckArrow(output->Close());

    auto input = Take(
        arrow::io::MemoryMappedFile::Open(path, arrow::io::FileMode::READ));
    auto ipc_reader = Take(arrow::ipc::RecordBatchFileReader::Open(input));
    auto restored = Take(ipc_reader->ReadRecordBatch(0))->column(0);
    ipc_reader.reset();
    input.reset();  // Array buffers keep the mapping alive.
    EXPECT_TRUE(restored->Equals(ipc_rows));

    folly::CancellationSource cancellation;
    milvus::OpContext cancelled;
    cancelled.cancellation_token = cancellation.getToken();
    cancellation.requestCancellation();
    auto before = state->calls;
    expect_code(validated->AddRows(*rows, &cancelled), milvus::FollyCancel);
    expect_code(validated->Finish(&cancelled), milvus::FollyCancel);
    EXPECT_EQ(state->calls, before);

    validated->Finish(nullptr).value();
    before = state->calls;
    auto key = FileKey::FromBytes(std::string(16, char(0))).value();
    milvus::MemoryOutputStream unpublished;
    expect_code(validated->WriteTo(unpublished, &cancelled, key.get()),
                milvus::FollyCancel);
    EXPECT_EQ(unpublished.Tell(), 0);
    EXPECT_TRUE(validated->IsUsable());
    expect_code(std::move(*validated).IntoIndex(&cancelled),
                milvus::FollyCancel);
    EXPECT_EQ(state->calls, before);

    expect_code(validated->WriteTo(unpublished, nullptr, key.get()),
                milvus::NotImplemented);
    EXPECT_EQ(unpublished.Tell(), 0);
    EXPECT_TRUE(validated->IsUsable());
    state->fail_write = true;
    expect_code(avocet::test::EmitComponents(*validated, sink, nullptr),
                milvus::FollyCancel);
    state->fail_write = false;
    avocet::test::EmitComponents(*validated, sink, nullptr).value();

    auto valid_index = std::move(*validated).IntoIndex(nullptr).value();
    before = state->calls;
    expect_code(valid_index->CreateSearcher(&cancelled), milvus::FollyCancel);
    EXPECT_EQ(state->calls, before);

    state->null_searcher = true;
    expect_code(valid_index->CreateSearcher(nullptr), milvus::UnexpectedError);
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
        valid_searcher
            ->Search(In<int64_t>{keys}, avocet::BitmapCollector{{bits, 7}})
            .value();
        const auto n = state->calls.size();
        auto request = std::move(valid_searcher);
        auto pending = request->SearchAsync(In<int64_t>{keys},
                                            avocet::BitmapCollector{{bits, 7}});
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
        expect_code(valid_searcher->Search(In<int64_t>{keys}, CountCollector{}),
                    milvus::FollyCancel);
        expect_code(folly::coro::blockingWait(valid_searcher->SearchAsync(
                        In<int64_t>{keys}, CountCollector{})),
                    milvus::FollyCancel);
        expect_code(folly::coro::blockingWait(valid_searcher->SearchAsync(
                        In<int64_t>{keys}, avocet::BitmapCollector{{bits, 7}})),
                    milvus::FollyCancel);
        expect_code(valid_searcher->Search(In<int64_t>{keys},
                                           avocet::BitmapCollector{{bits, 7}}),
                    milvus::FollyCancel);
        EXPECT_EQ(state->calls, before);
    }
    EXPECT_EQ(state->indexes, 0);

    // Validity is emitted by the family before the backend payload.
    for (bool validity : {false, true}) {
        auto concrete =
            InvertedIndexWriter<int64_t>::Create({.row_count = 2,
                                                   .store_validity = validity,
                                                   .options = options})
                .value();
        IndexWriter<Family>& input = *concrete;
        input.AddRows(*rows->Slice(0, 1), nullptr).value();
        const auto calls = state->calls;
        expect_code(input.AddRows(*rows, nullptr), milvus::InvalidParameter);
        expect_code(input.Finish(nullptr), milvus::InvalidParameter);
        EXPECT_EQ(state->calls, calls);
        ASSERT_TRUE(input.IsUsable());
        input.AddRows(*rows->Slice(1, 1), nullptr).value();
        expect_code(input.Finish(&cancelled), milvus::FollyCancel);
        ASSERT_TRUE(input.IsUsable());
        input.Finish(nullptr).value();
        ASSERT_TRUE(input.IsUsable());
        const IndexWriterBase& storage = input;
        EXPECT_GE(storage.MemoryUsage(), 123);
        if (validity) {
            auto failed = avocet::test::EmitComponents(
                input,
                [](inverted::ComponentKind kind,
                   const internal::ComponentProducer&) {
                    EXPECT_EQ(kind, inverted::ComponentKind::Validity);
                    throw milvus::SegcoreError(milvus::FollyCancel, "write");
                },
                nullptr);
            expect_code(failed, milvus::FollyCancel);
        }
        milvus::MemoryOutputStream output;
        avocet::test::EmitComponents(
            input,
            [&](inverted::ComponentKind kind,
                const internal::ComponentProducer& produce) {
                EXPECT_EQ(kind, inverted::ComponentKind::Validity);
                produce(output);
            },
            nullptr)
            .value();
        if (validity) {
            std::array<uint8_t, 17> expected{
                'A', 'V', 'V', 'A', 'L', 'I', 'D', 1};
            expected[8] = 2;      // Row count, little endian.
            expected[16] = 0x03;  // Both rows are valid.
            EXPECT_TRUE(std::ranges::equal(expected, output.GetData()));
        } else {
            EXPECT_EQ(output.Tell(), 0u);
        }
        expect_code(std::move(input).IntoIndex(&cancelled),
                    milvus::FollyCancel);
        ASSERT_TRUE(storage.IsUsable());
        auto opened = std::move(input).IntoIndex(nullptr).value();
        EXPECT_FALSE(storage.IsUsable());
        EXPECT_EQ(storage.MemoryUsage(), 0);
        EXPECT_EQ(opened->Count(), 2);
        EXPECT_EQ(opened->Validity().has_value(), validity);
        auto request = opened->CreateSearcher(nullptr).value();
        request->Search(In<int64_t>{keys}, BitmapCollector{{bits, 2}}).value();
    }

    // A backend that only consumes keys can still expose row validity.
    {
        auto tracking =
            InvertedIndexWriter<int64_t>::Create(
                {.row_count = 4, .store_validity = true, .options = options})
                .value();
        tracking->AddRows(*slice, nullptr).value();
        tracking->AddRows(*rows, nullptr).value();
        tracking->Finish(nullptr).value();
        EXPECT_GT(tracking->MemoryUsage(), 123);
        auto tracked = std::move(*tracking).IntoIndex(nullptr).value();
        const auto validity = tracked->Validity();
        ASSERT_TRUE(validity);
        EXPECT_EQ(validity->RowCount(), 4);
        EXPECT_FALSE(validity->IsValid(0).value());
        EXPECT_TRUE(validity->IsValid(1).value());
        EXPECT_TRUE(validity->IsValid(2).value());
        EXPECT_TRUE(validity->IsValid(3).value());
        ASSERT_EQ(validity->DenseBitmap().size(), 1);
        EXPECT_EQ(validity->DenseBitmap().front(), 0x0e);
    }

    load.options.clear();
    expect_code(Family::Open(IndexFile{nullptr}, load, &cancelled),
                milvus::FollyCancel);
    expect_code(folly::coro::blockingWait(
                    Family::OpenAsync(IndexFile{nullptr}, load, &cancelled)),
                milvus::FollyCancel);
    for (bool return_null : {false, true}) {
        state->fail_finish = !return_null;
        state->null_finish = return_null;
        auto failing = InvertedIndexWriter<int64_t>::Create(
                           {.row_count = 0, .options = options})
                           .value();
        expect_code(failing->Finish(nullptr), milvus::UnexpectedError);
        EXPECT_FALSE(failing->IsUsable());
        before = state->calls;
        expect_code(failing->Finish(nullptr), milvus::UnexpectedError);
        expect_code(failing->AddRows(*empty_rows, nullptr),
                    milvus::UnexpectedError);
        EXPECT_EQ(state->calls, before);
    }
    state->fail_finish = state->null_finish = false;

    // The same validity bitmap constrains saved metadata and a direct transfer.
    {
        auto writer =
            Family::Writer::Create(
                {.row_count = 0, .store_validity = true, .options = options})
                .value();
        writer->Finish(nullptr).value();
        ++state->documents;
        expect_code(avocet::test::DescribeBuild(*writer),
                    milvus::UnexpectedError);
        EXPECT_TRUE(writer->IsUsable());
        expect_code(std::move(*writer).IntoIndex(nullptr),
                    milvus::UnexpectedError);
        EXPECT_FALSE(writer->IsUsable());
        EXPECT_EQ(state->indexes, 0);
    }

    for (bool return_null : {false, true}) {
        auto next = InvertedIndexWriter<int64_t>::Create(
                        {.row_count = 0, .options = options})
                        .value();
        next->Finish(nullptr).value();
        state->fail_into = !return_null;
        state->null_into = return_null;
        expect_code(
            std::move(*next).IntoIndex(nullptr),
            return_null ? milvus::UnexpectedError : milvus::FollyCancel);
        before = state->calls;
        EXPECT_FALSE(next->IsUsable());
        EXPECT_EQ(next->MemoryUsage(), 0);
        expect_code(avocet::test::EmitComponents(*next, sink, nullptr),
                    milvus::UnexpectedError);
        expect_code(std::move(*next).IntoIndex(nullptr),
                    milvus::UnexpectedError);
        EXPECT_EQ(state->calls, before);
    }
    EXPECT_EQ(state->indexes, 0);

    auto text_state = std::make_shared<State>();
    inverted::RegisterBackend<Utf8>(
        "contract-test", std::make_shared<RecordingBackend<Utf8>>(text_state))
        .value();
    CheckDeviceBuffers(options, *text_state);
    const auto strings =
        Array<arrow::StringBuilder, std::string>({"red", "fox"});
    for (bool positioned : {false, true}) {
        const uint64_t count = positioned ? 11 : 3;
        auto source =
            InvertedIndexWriter<Utf8>::Create({.row_count = count,
                                                .with_positions = positioned,
                                                .options = options})
                .value();
        auto text = std::move(source);
        const auto before_text = text_state->calls;
        EXPECT_FALSE(source);
        const auto mismatch = positioned ? strings : restored;
        expect_code(text->AddRows(*mismatch, nullptr),
                    milvus::InvalidParameter);
        if (positioned) {
            expect_code(text->AddRows(*PositionedRows(true), nullptr),
                        milvus::InvalidParameter);
        }
        EXPECT_EQ(text_state->calls, before_text);

        const auto accepted = positioned ? restored : strings;
        text->AddRows(*accepted, nullptr).value();
        EXPECT_EQ(text_state->last_rows, accepted->data());
        text->AddRows(*accepted->Slice(1, 1), nullptr).value();
        if (positioned) {
            text->AddRows(*PositionedRows(false, UINT32_MAX), nullptr).value();
            text->AddRows(*PositionedRows(false, 0), nullptr).value();

            // A bad token outside the selected slice does not invalidate this row.
            EXPECT_NO_THROW(
                text->AddRows(*PositionedRows(true)->Slice(1, 1), nullptr)
                    .value());
            auto null_row = PositionedRows(true)->data()->Copy();
            null_row->buffers[0] =
                arrow::Buffer::FromString(std::string(1, char(2)));
            null_row->null_count = 1;
            EXPECT_NO_THROW(
                text->AddRows(*arrow::MakeArray(null_row), nullptr).value());

            const auto& token_array =
                static_cast<const arrow::ListArray&>(*accepted);
            auto wrong_fields = Take(arrow::StructArray::Make(
                {strings, rows}, std::vector<std::string>{"term", "position"}));
            auto wrong_positions = Take(
                arrow::ListArray::FromArrays(*list_offsets, *wrong_fields));
            expect_code(text->AddRows(*wrong_positions, nullptr),
                        milvus::InvalidParameter);
            auto large_tokens = Take(arrow::LargeListArray::FromArrays(
                *large_offsets, *token_array.values()));
            text->AddRows(*large_tokens, nullptr).value();
        }
    }

    auto text =
        InvertedIndexWriter<Utf8>::Create({.row_count = 4, .options = options})
            .value();
    auto large_strings =
        Array<arrow::LargeStringBuilder, std::string>({"中文", ""});
    text->AddRows(*large_strings, nullptr).value();
    auto invalid_utf8 =
        Array<arrow::StringBuilder, std::string>({std::string(1, char(0xff))});
    expect_code(text->AddRows(*invalid_utf8, nullptr),
                milvus::InvalidParameter);
    auto token_lists =
        Take(arrow::ListArray::FromArrays(*list_offsets, *strings));
    text->AddRows(*token_lists, nullptr).value();

    // Parent slices still share children containing invalid UTF-8.
    const std::string invalid_byte(1, char(0xff));
    auto mixed_terms = Array<arrow::StringBuilder, std::string>(
        {invalid_byte, "fox", invalid_byte});
    auto single_offsets = Array<arrow::Int32Builder, int32_t>({0, 1, 2, 3});
    auto mixed_lists =
        Take(arrow::ListArray::FromArrays(*single_offsets, *mixed_terms));
    auto mixed_tokens = Take(arrow::StructArray::Make(
        {mixed_terms, Array<arrow::UInt32Builder, uint32_t>({0, 1, 2})},
        std::vector<std::string>{"term", "position"}));
    auto single_large_offsets =
        Array<arrow::Int64Builder, int64_t>({0, 1, 2, 3});
    auto mixed_positioned = Take(arrow::LargeListArray::FromArrays(
        *single_large_offsets, *mixed_tokens));

    const auto check_slice = [&](const arrow::Array& input, bool positioned) {
        auto sliced =
            InvertedIndexWriter<Utf8>::Create({.row_count = 2,
                                                .with_positions = positioned,
                                                .options = options})
                .value();
        auto valid = input.Slice(1, 1);
        EXPECT_NO_THROW(sliced->AddRows(*valid, nullptr).value());
        EXPECT_EQ(text_state->last_rows, valid->data());
        const auto before = text_state->calls;
        for (int64_t row : {0, 2}) {
            expect_code(sliced->AddRows(*input.Slice(row, 1), nullptr),
                        milvus::InvalidParameter);
        }
        EXPECT_EQ(text_state->calls, before);
    };
    check_slice(*mixed_lists, false);
    check_slice(*mixed_positioned, true);

    expect_code(
        InvertedIndexWriter<int64_t>::Create(
            {.row_count = 0, .with_positions = true, .options = options}),
        milvus::InvalidParameter);
}

template <ScalarKey Key, typename ArrowBuilder, typename Value>
void
CheckScalarInput(Value value) {
    auto state = std::make_shared<State>();
    inverted::RegisterBackend<Key>(
        "default", std::make_shared<RecordingBackend<Key>>(state))
        .value();
    auto writer = InvertedIndexWriter<Key>::Create({.row_count = 1}).value();
    auto rows = Array<ArrowBuilder, Value>({value});
    writer->AddRows(*rows, nullptr).value();
    EXPECT_EQ(state->last_rows, rows->data());
    writer->Finish(nullptr).value();
    EXPECT_TRUE(InvertedIndex<Key>::EstimateResources(
        avocet::test::DescribeBuild(*writer).value(), {}));
    EXPECT_FALSE((InvertedIndexWriter<Key>::Create(
        {.row_count = 1, .options = {{"inverted_backend", "missing"}}})));
}

TEST(AvocetArrowInput, ScalarTypesAndDefaultBackend) {
    CheckScalarInput<bool, arrow::BooleanBuilder>(true);
    CheckScalarInput<int8_t, arrow::Int8Builder>(int8_t{1});
    CheckScalarInput<int16_t, arrow::Int16Builder>(int16_t{2});
    CheckScalarInput<int32_t, arrow::Int32Builder>(int32_t{3});
    CheckScalarInput<float, arrow::FloatBuilder>(1.5f);
    CheckScalarInput<double, arrow::DoubleBuilder>(2.5);
    CheckScalarInput<Bytes, arrow::BinaryBuilder>(std::string("a\0b", 3));

    auto bytes = InvertedIndexWriter<Bytes>::Create({.row_count = 2}).value();
    auto large = Array<arrow::LargeBinaryBuilder, std::string>(
        {std::string(1, char(0xff))});
    EXPECT_NO_THROW(bytes->AddRows(*large, nullptr).value());
    auto utf8 = Array<arrow::StringBuilder, std::string>({"abc"});
    EXPECT_FALSE(bytes->AddRows(*utf8, nullptr));
}

}  // namespace
