// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/inverted/backend.h"
#include "avocet/inverted_index.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include <folly/coro/BlockingWait.h>
#include <gtest/gtest.h>
#include <array>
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
using namespace avocet::inverted;

struct State {
    std::vector<std::string> calls;
    Properties build, search;
    std::shared_ptr<arrow::ArrayData> last_rows;
    std::vector<int64_t> keys;
    uint64_t documents = 0;
    int indexes = 0;
    int destroyed_views = 0;
    bool fail_finish = false;
    bool null_finish = false;
    bool fail_into = false;
    bool null_into = false;
    bool fail_write = false;
    bool supports = true;
};

template <InvertedKey Key>
class View final : public inverted::ViewImpl<Key> {
 public:
    View(State& state, std::weak_ptr<int> owner_lifetime)
        : state_(state), owner_lifetime_(std::move(owner_lifetime)) {
    }

    ~View() override {
        EXPECT_FALSE(owner_lifetime_.expired());
        ++state_.destroyed_views;
    }

    void
    Execute(const Query<Key>&, BitmapView, ResultMode) override {
        EXPECT_EQ(state_.indexes, 1);
        state_.calls.push_back("execute");
    }

 private:
    State& state_;
    std::weak_ptr<int> owner_lifetime_;
};

template <InvertedKey Key>
class Index final : public inverted::IndexImpl<Key> {
 public:
    explicit Index(State& state) : state_(state) {
        ++state_.indexes;
    }

    ~Index() override {
        --state_.indexes;
    }

    int64_t
    Count() const noexcept override {
        return state_.documents;
    }

    uint64_t
    TermCount() const noexcept override {
        return state_.keys.size();
    }

    std::unique_ptr<inverted::ViewImpl<Key>>
    CreateView(milvus::OpContext*,
               const Properties& options,
               const QueryConfig&) const override {
        state_.search = options;
        state_.calls.push_back("view");
        return std::make_unique<View<Key>>(state_, lifetime_);
    }

 private:
    State& state_;
    std::shared_ptr<int> lifetime_ = std::make_shared<int>();
};

template <InvertedKey Key>
class Built final : public inverted::BuildResultImpl<Key> {
 public:
    explicit Built(State& state) : state_(state) {
    }

    size_t
    MemoryUsage() const noexcept override {
        return 123;
    }

    void
    WriteComponents(const ComponentWriter&, milvus::OpContext*) const override {
        state_.calls.push_back("write");
        if (state_.fail_write)
            throw milvus::SegcoreError(milvus::FollyCancel,
                                       "injected write cancellation");
    }

    std::shared_ptr<inverted::IndexImpl<Key>>
        IntoIndex(milvus::OpContext*) && override {
        state_.calls.push_back("index");
        if (state_.fail_into)
            throw milvus::SegcoreError(milvus::FollyCancel,
                                       "injected conversion cancellation");
        if (state_.null_into)
            return nullptr;
        return std::make_shared<Index<Key>>(state_);
    }

 private:
    State& state_;
};

template <InvertedKey Key>
class Builder final : public inverted::BuilderImpl<Key> {
 public:
    explicit Builder(State& state) : state_(state) {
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
                    if (rows.IsValid(i))
                        state_.keys.push_back(numbers.Value(i));
            }
        }
    }

    std::unique_ptr<inverted::BuildResultImpl<Key>>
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

template <InvertedKey Key>
class Backend final : public inverted::InvertedBackend<Key> {
 public:
    explicit Backend(std::shared_ptr<State> state) : state_(std::move(state)) {
    }

    std::unique_ptr<inverted::BuilderImpl<Key>>
    CreateBuilder(const BuildSpec& spec,
                  const Properties& options) const override {
        state_->calls.push_back("builder");
        state_->build = options;
        state_->documents = spec.row_count;
        return std::make_unique<Builder<Key>>(*state_);
    }

    bool
    Supports(const InvertedIndexInfo&) const noexcept override {
        return state_->supports;
    }

    std::shared_ptr<inverted::IndexImpl<Key>>
    Open(ComponentSource,
         const LoadConfig&,
         milvus::OpContext*) const override {
        throw std::logic_error("unexpected Open call");
    }

    folly::coro::Task<std::shared_ptr<inverted::IndexImpl<Key>>>
    OpenAsync(ComponentSource source,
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

// A single registry lifecycle keeps this test independent of test execution order.
TEST(AvocetFacadeContract, DispatchOwnershipAndFailure) {
    auto state = std::make_shared<State>();
    auto backend = std::make_shared<Backend<int64_t>>(state);
    inverted::RegisterInvertedBackend<int64_t>("contract-test", backend);
    EXPECT_THROW(
        inverted::RegisterInvertedBackend<int64_t>("contract-test", backend),
        milvus::SegcoreError);
    EXPECT_THROW(inverted::RegisterInvertedBackend<int64_t>("", backend),
                 milvus::SegcoreError);
    EXPECT_THROW(inverted::RegisterInvertedBackend<int64_t>("null", nullptr),
                 milvus::SegcoreError);
    const avocet::Properties options{{"index_type", "INVERTED"},
                                     {"inverted_backend", "contract-test"},
                                     {"private_key", "value"}};
    InvertedIndexBuilder<int64_t> builder({2}, options);
    EXPECT_EQ(state->build, options);
    EXPECT_THROW((InvertedIndexBuilder<int64_t>({0}, {})),
                 milvus::SegcoreError);
    EXPECT_THROW(inverted::RegisterInvertedBackend<int64_t>("late", backend),
                 milvus::SegcoreError);
    EXPECT_THROW(
        (InvertedIndexBuilder<int64_t>({0}, {{"inverted_backend", "unknown"}})),
        milvus::SegcoreError);
    const std::array<int64_t, 2> keys{7, 9};
    const auto rows = Array<arrow::Int64Builder, int64_t>({7, 9});
    builder.AddRows(*rows, nullptr);
    EXPECT_EQ(state->keys, (std::vector<int64_t>{7, 9}));
    auto result = std::move(builder).Finish(nullptr);
    EXPECT_THROW(builder.AddRows(*rows, nullptr), milvus::SegcoreError);
    EXPECT_THROW((void)std::move(builder).Finish(nullptr),
                 milvus::SegcoreError);
    static_assert(
        std::same_as<decltype(result), InvertedIndexBuildResult<int64_t>>);
    static_assert(std::same_as<decltype(std::move(result).IntoIndex(nullptr)),
                               std::shared_ptr<InvertedIndex<int64_t>>>);
    const InvertedIndexBuildResultBase& serializable = result;
    EXPECT_EQ(serializable.MemoryUsage(), 123);
    const ComponentWriter writer = [](ComponentKind, const ComponentProducer&) {
    };
    serializable.WriteComponents(writer, nullptr);
    result.WriteComponents(writer, nullptr);
    auto index = std::move(result).IntoIndex(nullptr);
    EXPECT_THROW(result.WriteComponents(writer, nullptr), milvus::SegcoreError);
    EXPECT_THROW((void)std::move(result).IntoIndex(nullptr),
                 milvus::SegcoreError);
    EXPECT_EQ(index->Count(), 2);
    EXPECT_EQ(index->TermCount(), 2);
    const Properties search{{"private_search", "value"}};
    std::array<uint64_t, 1> bits{};
    {
        auto view = index->CreateView(nullptr, search);
        static_assert(std::same_as<decltype(view), InvertedIndexView<int64_t>>);
        EXPECT_EQ(state->search, search);
        index.reset();
        EXPECT_EQ(state->indexes, 1);
        view.Execute(In<int64_t>{keys}, {bits, 2});
    }
    EXPECT_EQ(state->indexes, 0);
    EXPECT_EQ(state->calls,
              (std::vector<std::string>{"builder",
                                        "add",
                                        "finish",
                                        "write",
                                        "write",
                                        "index",
                                        "view",
                                        "execute"}));
    const auto make_view = [&] {
        InvertedIndexBuilder<int64_t> next({0}, options);
        auto built = std::move(next).Finish(nullptr);
        auto owner = std::move(built).IntoIndex(nullptr);
        return owner->CreateView(nullptr);
    };
    const int destroyed = state->destroyed_views;
    {
        auto source = make_view();
        auto target = make_view();
        EXPECT_EQ(state->indexes, 2);
        InvertedIndexView<int64_t> moved(std::move(source));
        EXPECT_EQ(state->destroyed_views, destroyed);
        target = std::move(moved);
        EXPECT_EQ(state->destroyed_views, destroyed + 1);
        EXPECT_EQ(state->indexes, 1);
        target.Execute(In<int64_t>{keys}, {bits, 2});
        auto& alias = target;
        target = std::move(alias);
        EXPECT_EQ(state->destroyed_views, destroyed + 1);
        target.Execute(In<int64_t>{keys}, {bits, 2});
    }
    EXPECT_EQ(state->destroyed_views, destroyed + 2);
    EXPECT_EQ(state->indexes, 0);
    auto expect_code = [](auto&& operation, milvus::ErrorCode code) {
        try {
            operation();
            FAIL() << "Expected SegcoreError";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), code);
        } catch (const std::exception& error) {
            ADD_FAILURE() << "Unexpected exception: " << error.what();
        }
    };

    const Properties empty_selector{{"inverted_backend", ""}};
    const InvertedIndexInfo info{0, {}, {}, std::nullopt};
    const auto before_config = state->calls;
    expect_code(
        [&] { InvertedIndexBuilder<int64_t> invalid({0}, empty_selector); },
        milvus::ConfigInvalid);
    expect_code(
        [&] { ValidateInvertedIndexBackend<int64_t>(info, empty_selector); },
        milvus::ConfigInvalid);
    LoadConfig load;
    load.options = empty_selector;
    expect_code([&] { (void)OpenInvertedIndex<int64_t>({}, load, nullptr); },
                milvus::ConfigInvalid);
    expect_code(
        [&] {
            folly::coro::blockingWait(
                OpenInvertedIndexAsync<int64_t>({}, load, nullptr));
        },
        milvus::ConfigInvalid);
    expect_code(
        [&] {
            ValidateInvertedIndexBackend<int64_t>(
                info, {{"inverted_backend", "missing"}});
        },
        milvus::Unsupported);
    load.options = {{"inverted_backend", "missing"}};
    expect_code([&] { (void)OpenInvertedIndex<int64_t>({}, load, nullptr); },
                milvus::Unsupported);
    expect_code(
        [&] {
            folly::coro::blockingWait(
                OpenInvertedIndexAsync<int64_t>({}, load, nullptr));
        },
        milvus::Unsupported);
    EXPECT_EQ(state->calls, before_config);
    // An n-gram caller uses the same inverted-index facade.
    const Properties selection{{"index_type", "NGRAM"},
                               {"inverted_backend", "contract-test"},
                               {"component_option", "opaque"}};
    InvertedIndexBuilder<int64_t> selected({0}, selection);
    EXPECT_EQ(state->build, selection);
    ValidateInvertedIndexBackend<int64_t>(info, selection);
    state->supports = false;
    expect_code([&] { ValidateInvertedIndexBackend<int64_t>(info, options); },
                milvus::ConfigInvalid);
    state->supports = true;

    InvertedIndexBuilder<int64_t> validated({2}, options);
    const auto wrong = Array<arrow::Int32Builder, int32_t>({7, 9});
    const auto before_validation = state->calls;
    expect_code([&] { validated.AddRows(*wrong, nullptr); },
                milvus::InvalidParameter);
    auto malformed = rows->data()->Copy();
    malformed->length = 100;  // Valid object, insufficient values buffer.
    expect_code(
        [&] { validated.AddRows(*arrow::MakeArray(malformed), nullptr); },
        milvus::InvalidParameter);
    EXPECT_EQ(state->calls, before_validation);
    const auto empty_rows = Array<arrow::Int64Builder, int64_t>({});
    validated.AddRows(*empty_rows, nullptr);
    arrow::Int64Builder nullable;
    CheckArrow(nullable.Append(99));
    CheckArrow(nullable.AppendNull());
    CheckArrow(nullable.Append(7));
    CheckArrow(nullable.Append(9));
    auto slice = Take(nullable.Finish())->Slice(1, 2);
    validated.AddRows(*slice, nullptr);
    EXPECT_EQ(state->last_rows, slice->data());
    EXPECT_EQ(state->keys, (std::vector<int64_t>{7}));
    EXPECT_EQ(state->last_rows->offset, 1);
    auto list_offsets = Array<arrow::Int32Builder, int32_t>({0, 0, 2});
    auto lists = Take(arrow::ListArray::FromArrays(*list_offsets, *rows));
    validated.AddRows(*lists, nullptr);
    EXPECT_EQ(state->last_rows, lists->data());
    auto large_offsets = Array<arrow::Int64Builder, int64_t>({0, 2});
    auto large_lists =
        Take(arrow::LargeListArray::FromArrays(*large_offsets, *rows));
    validated.AddRows(*large_lists, nullptr);
    EXPECT_EQ(state->last_rows, large_lists->data());
    auto bad_offsets = Array<arrow::Int32Builder, int32_t>({0, 2, 1, 2});
    auto bad_list_data =
        arrow::ArrayData::Make(arrow::list(arrow::int64()),
                               3,
                               {nullptr, bad_offsets->data()->buffers[1]},
                               {rows->data()});
    expect_code(
        [&] { validated.AddRows(*arrow::MakeArray(bad_list_data), nullptr); },
        milvus::InvalidParameter);
    validated.AddRows(*rows, nullptr);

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
    expect_code([&] { validated.AddRows(*rows, &cancelled); },
                milvus::FollyCancel);
    expect_code([&] { (void)std::move(validated).Finish(&cancelled); },
                milvus::FollyCancel);
    EXPECT_EQ(state->calls, before);
    auto validated_result = std::move(validated).Finish(nullptr);
    before = state->calls;
    expect_code(
        [&] { validated_result.WriteComponents(ComponentWriter{}, nullptr); },
        milvus::InvalidParameter);
    expect_code([&] { validated_result.WriteComponents(writer, &cancelled); },
                milvus::FollyCancel);
    expect_code(
        [&] { (void)std::move(validated_result).IntoIndex(&cancelled); },
        milvus::FollyCancel);
    EXPECT_EQ(state->calls, before);
    state->fail_write = true;
    expect_code([&] { validated_result.WriteComponents(writer, nullptr); },
                milvus::FollyCancel);
    state->fail_write = false;
    validated_result.WriteComponents(writer, nullptr);
    auto valid_index = std::move(validated_result).IntoIndex(nullptr);
    before = state->calls;
    expect_code([&] { (void)valid_index->CreateView(&cancelled); },
                milvus::FollyCancel);
    EXPECT_EQ(state->calls, before);
    {
        folly::CancellationSource query_cancellation;
        milvus::OpContext query_context;
        query_context.cancellation_token = query_cancellation.getToken();
        auto query_view = valid_index->CreateView(&query_context);
        InvertedIndexView<int64_t> moved(std::move(query_view));
        auto valid_view = valid_index->CreateView(nullptr);
        valid_view = std::move(moved);
        valid_view.Execute(In<int64_t>{keys}, {bits, 2});
        before = state->calls;
        query_cancellation.requestCancellation();
        expect_code(
            [&] {
                query_view.Execute(In<int64_t>{keys}, {bits, 2});
            },
            milvus::UnexpectedError);
        expect_code(
            [&] {
                moved.Execute(In<int64_t>{keys}, {bits, 2});
            },
            milvus::UnexpectedError);
        expect_code(
            [&] {
                valid_view.Execute(In<int64_t>{keys}, {bits, 2});
            },
            milvus::FollyCancel);
        EXPECT_EQ(state->calls, before);
    }
    valid_index.reset();
    load.options.clear();
    expect_code([&] { (void)avocet::InspectInvertedIndex({}, &cancelled); },
                milvus::FollyCancel);
    expect_code(
        [&] {
            folly::coro::blockingWait(
                avocet::InspectInvertedIndexAsync({}, &cancelled));
        },
        milvus::FollyCancel);
    expect_code([&] { (void)OpenInvertedIndex<int64_t>({}, load, &cancelled); },
                milvus::FollyCancel);
    expect_code(
        [&] {
            folly::coro::blockingWait(
                OpenInvertedIndexAsync<int64_t>({}, load, &cancelled));
        },
        milvus::FollyCancel);

    for (bool return_null : {false, true}) {
        state->fail_finish = !return_null;
        state->null_finish = return_null;
        InvertedIndexBuilder<int64_t> failing({0}, options);
        if (return_null)
            expect_code([&] { (void)std::move(failing).Finish(nullptr); },
                        milvus::UnexpectedError);
        else
            EXPECT_THROW((void)std::move(failing).Finish(nullptr),
                         std::runtime_error);
        before = state->calls;
        expect_code([&] { (void)std::move(failing).Finish(nullptr); },
                    milvus::UnexpectedError);
        expect_code([&] { failing.AddRows(*empty_rows, nullptr); },
                    milvus::UnexpectedError);
        EXPECT_EQ(state->calls, before);
    }
    state->fail_finish = state->null_finish = false;
    for (bool return_null : {false, true}) {
        InvertedIndexBuilder<int64_t> next({0}, options);
        auto built = std::move(next).Finish(nullptr);
        state->fail_into = !return_null;
        state->null_into = return_null;
        expect_code(
            [&] { (void)std::move(built).IntoIndex(nullptr); },
            return_null ? milvus::UnexpectedError : milvus::FollyCancel);
        before = state->calls;
        EXPECT_EQ(built.MemoryUsage(), 0);
        expect_code([&] { built.WriteComponents(writer, nullptr); },
                    milvus::UnexpectedError);
        expect_code([&] { (void)std::move(built).IntoIndex(nullptr); },
                    milvus::UnexpectedError);
        EXPECT_EQ(state->calls, before);
    }
    EXPECT_EQ(state->indexes, 0);

    auto text_state = std::make_shared<State>();
    inverted::RegisterInvertedBackend<Utf8>(
        "contract-test", std::make_shared<Backend<Utf8>>(text_state));
    const auto strings =
        Array<arrow::StringBuilder, std::string>({"red", "fox"});
    for (bool positioned : {false, true}) {
        InvertedIndexBuilder<Utf8> source({2, positioned}, options);
        auto text = std::move(source);
        const auto before_text = text_state->calls;
        expect_code([&] { source.AddRows(*strings, nullptr); },
                    milvus::UnexpectedError);
        const auto mismatch = positioned ? strings : restored;
        expect_code([&] { text.AddRows(*mismatch, nullptr); },
                    milvus::InvalidParameter);
        if (positioned) {
            expect_code([&] { text.AddRows(*PositionedRows(true), nullptr); },
                        milvus::InvalidParameter);
        }
        EXPECT_EQ(text_state->calls, before_text);
        const auto accepted = positioned ? restored : strings;
        text.AddRows(*accepted, nullptr);
        EXPECT_EQ(text_state->last_rows, accepted->data());
        text.AddRows(*accepted->Slice(1, 1), nullptr);
        if (positioned) {
            text.AddRows(*PositionedRows(false, UINT32_MAX), nullptr);
            text.AddRows(*PositionedRows(false, 0), nullptr);
            // A bad token outside the selected slice does not invalidate this row.
            EXPECT_NO_THROW(
                text.AddRows(*PositionedRows(true)->Slice(1, 1), nullptr));
            auto null_row = PositionedRows(true)->data()->Copy();
            null_row->buffers[0] =
                arrow::Buffer::FromString(std::string(1, char(2)));
            null_row->null_count = 1;
            EXPECT_NO_THROW(text.AddRows(*arrow::MakeArray(null_row), nullptr));
            const auto& token_array =
                static_cast<const arrow::ListArray&>(*accepted);
            auto wrong_fields = Take(arrow::StructArray::Make(
                {strings, rows}, std::vector<std::string>{"term", "position"}));
            auto wrong_positions = Take(
                arrow::ListArray::FromArrays(*list_offsets, *wrong_fields));
            expect_code([&] { text.AddRows(*wrong_positions, nullptr); },
                        milvus::InvalidParameter);
            auto large_tokens = Take(arrow::LargeListArray::FromArrays(
                *large_offsets, *token_array.values()));
            text.AddRows(*large_tokens, nullptr);
        }
    }
    InvertedIndexBuilder<Utf8> text({2}, options);
    auto large_strings =
        Array<arrow::LargeStringBuilder, std::string>({"中文", ""});
    text.AddRows(*large_strings, nullptr);
    auto invalid_utf8 =
        Array<arrow::StringBuilder, std::string>({std::string(1, char(0xff))});
    expect_code([&] { text.AddRows(*invalid_utf8, nullptr); },
                milvus::InvalidParameter);
    auto token_lists =
        Take(arrow::ListArray::FromArrays(*list_offsets, *strings));
    text.AddRows(*token_lists, nullptr);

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
        InvertedIndexBuilder<Utf8> sliced({1, positioned}, options);
        auto valid = input.Slice(1, 1);
        EXPECT_NO_THROW(sliced.AddRows(*valid, nullptr));
        EXPECT_EQ(text_state->last_rows, valid->data());
        const auto before = text_state->calls;
        for (int64_t row : {0, 2}) {
            expect_code([&] { sliced.AddRows(*input.Slice(row, 1), nullptr); },
                        milvus::InvalidParameter);
        }
        EXPECT_EQ(text_state->calls, before);
    };
    check_slice(*mixed_lists, false);
    check_slice(*mixed_positioned, true);
    expect_code(
        [&] {
            InvertedIndexBuilder<int64_t> invalid({0, true}, options);
        },
        milvus::InvalidParameter);
}

template <InvertedKey Key, typename ArrowBuilder, typename Value>
void
CheckScalarInput(Value value) {
    auto state = std::make_shared<State>();
    inverted::RegisterInvertedBackend<Key>(
        "default", std::make_shared<Backend<Key>>(state));
    InvertedIndexBuilder<Key> builder({1}, {});
    auto rows = Array<ArrowBuilder, Value>({value});
    builder.AddRows(*rows, nullptr);
    EXPECT_EQ(state->last_rows, rows->data());
    ValidateInvertedIndexBackend<Key>({1, {}, {}, std::nullopt}, {});
    EXPECT_THROW(
        (InvertedIndexBuilder<Key>({1}, {{"inverted_backend", "missing"}})),
        milvus::SegcoreError);
}
TEST(AvocetArrowInput, ScalarTypesAndDefaultBackend) {
    CheckScalarInput<bool, arrow::BooleanBuilder>(true);
    CheckScalarInput<int8_t, arrow::Int8Builder>(int8_t{1});
    CheckScalarInput<int16_t, arrow::Int16Builder>(int16_t{2});
    CheckScalarInput<int32_t, arrow::Int32Builder>(int32_t{3});
    CheckScalarInput<float, arrow::FloatBuilder>(1.5f);
    CheckScalarInput<double, arrow::DoubleBuilder>(2.5);
    CheckScalarInput<Bytes, arrow::BinaryBuilder>(std::string("a\0b", 3));
    InvertedIndexBuilder<Bytes> bytes({1}, {});
    auto large = Array<arrow::LargeBinaryBuilder, std::string>(
        {std::string(1, char(0xff))});
    EXPECT_NO_THROW(bytes.AddRows(*large, nullptr));
    auto utf8 = Array<arrow::StringBuilder, std::string>({"abc"});
    EXPECT_THROW(bytes.AddRows(*utf8, nullptr), milvus::SegcoreError);
}

}  // namespace
