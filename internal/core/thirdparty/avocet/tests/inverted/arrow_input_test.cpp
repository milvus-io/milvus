// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <cstdio>
#include <cstdlib>
#include <unistd.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>

#include "arrow_helpers.h"
#include "common/OpContext.h"
#include "recording_backend.h"
#include "serialization.h"

namespace avocet::test {
namespace {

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

TEST(InvertedWriter, ChecksPositionModeBeforeReturningIndex) {
    for (bool positioned : {false, true}) {
        for (bool empty : {false, true}) {
            for (bool reported : {false, true}) {
                auto state = StartRecording<Utf8>();
                state->caps.positions = reported;
                auto writer = InvertedIndexWriter<Utf8>::Create(
                                  {.row_count = empty ? 0u : 2u,
                                   .with_positions = positioned,
                                   .options = kOptions})
                                  .value();
                if (!empty) {
                    auto rows = positioned
                                    ? PositionedRows()
                                    : Array<arrow::StringBuilder, std::string>(
                                          {"red", "fox"});
                    ASSERT_TRUE(writer->AddRows(*rows, nullptr));
                }
                ASSERT_TRUE(writer->Finish(nullptr));
                auto index = std::move(*writer).IntoIndex(nullptr);
                EXPECT_FALSE(writer->IsUsable());
                if (positioned == reported) {
                    ASSERT_TRUE(index);
                    EXPECT_EQ((*index)->Caps().positions, positioned);
                } else {
                    ExpectNativeCode(index, milvus::UnexpectedError);
                    EXPECT_EQ(state->indexes, 0);
                }
            }
        }
    }
}

TEST(InvertedArrowInput, CancellableValidationKeepsUtf8Boundaries) {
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
        auto state = StartRecording<Utf8>();
        auto writer_owner =
            InvertedIndexWriter<Utf8>::Create({.row_count = 1,
                                               .with_positions = positioned,
                                               .options = kOptions})
                .value();
        auto& writer = *writer_owner;
        for (const auto& text : {prefix + "\xf0\x9f", valid + "\xff"}) {
            auto bad = writer.AddRows(*make_rows(text, positioned), &context);
            ASSERT_FALSE(bad);
            EXPECT_EQ(bad.error().Code(), ErrorCode::InvalidParameter);
        }
        EXPECT_EQ(state->calls, (std::vector<std::string>{"builder"}));
        auto rows = make_rows(valid, positioned);
        ASSERT_TRUE(writer.AddRows(*rows, &context));
        EXPECT_EQ(state->last_rows, rows->data());
    }
}

TEST(InvertedArrowInput, CancellableValidationChecksOffsetsAndNullCounts) {
    folly::CancellationSource source;
    milvus::OpContext context;
    context.cancellation_token = source.getToken();
    auto state = StartRecording<Bytes>();
    auto writer_owner =
        InvertedIndexWriter<Bytes>::Create({.row_count = 3}).value();
    auto& writer = *writer_owner;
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
    EXPECT_EQ(state->calls, (std::vector<std::string>{"builder"}));
    EXPECT_TRUE(writer.AddRows(*input, &context));
}

// Simulate Arrow memory that cannot be dereferenced on the CPU.
class DeviceBuffer final : public arrow::Buffer {
 public:
    explicit DeviceBuffer(int64_t size) : arrow::Buffer(nullptr, size) {
        is_cpu_ = false;
    }
};

TEST(InvertedArrowInput, RejectsDeviceBuffersBeforeReadingPositions) {
    auto state = StartRecording<Utf8>();
    auto writer = InvertedIndexWriter<Utf8>::Create({.row_count = 2,
                                                     .with_positions = true,
                                                     .store_validity = true,
                                                     .options = kOptions})
                      .value();
    const auto before = state->calls;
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
    EXPECT_EQ(state->calls, before);
    writer->AddRows(*PositionedRows(), nullptr).value();
    EXPECT_TRUE(writer->Finish(nullptr));
}

TEST(InvertedArrowInput, ChecksLengthsAndCpuBuffersBeforeAppending) {
    auto state = StartRecording<int64_t>();
    const auto rows = Array<arrow::Int64Builder, int64_t>({7, 9});
    auto writer =
        InvertedIndexWriter<int64_t>::Create(
            {.row_count = 2, .store_validity = true, .options = kOptions})
            .value();
    writer->AddRows(*rows->Slice(0, 1), nullptr).value();
    const auto before = state->calls;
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
    EXPECT_EQ(state->calls, before);

    writer->AddRows(*Take(arrow::MakeArrayOfNull(arrow::int64(), 1)), nullptr)
        .value();
    writer->Finish(nullptr).value();
    auto index = std::move(*writer).IntoIndex(nullptr).value();
    auto validity = index->Validity();
    ASSERT_TRUE(validity);
    EXPECT_TRUE(validity->IsValid(0).value());
    EXPECT_FALSE(validity->IsValid(1).value());
}

TEST(InvertedArrowInput, ValidatesAndAppendsNullableSlicesAndLists) {
    auto state = StartRecording<int64_t>();
    const auto rows = Array<arrow::Int64Builder, int64_t>({7, 9});
    auto validated = InvertedIndexWriter<int64_t>::Create(
                         {.row_count = 7, .options = kOptions})
                         .value();
    const auto wrong = Array<arrow::Int32Builder, int32_t>({7, 9});
    const auto before_validation = state->calls;
    ExpectNativeCode(validated->AddRows(*wrong, nullptr),
                     milvus::InvalidParameter);
    auto malformed = rows->data()->Copy();
    malformed->length = 3;  // Valid object, insufficient values buffer.
    ExpectNativeCode(validated->AddRows(*arrow::MakeArray(malformed), nullptr),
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
    ExpectNativeCode(
        validated->AddRows(*arrow::MakeArray(bad_list_data), nullptr),
        milvus::InvalidParameter);
    validated->AddRows(*rows, nullptr).value();
    folly::CancellationSource cancellation;
    milvus::OpContext cancelled;
    cancelled.cancellation_token = cancellation.getToken();
    cancellation.requestCancellation();
    auto before = state->calls;
    ExpectNativeCode(validated->AddRows(*rows, &cancelled),
                     milvus::FollyCancel);
    ExpectNativeCode(validated->Finish(&cancelled), milvus::FollyCancel);
    EXPECT_EQ(state->calls, before);

    validated->Finish(nullptr).value();
}

TEST(InvertedArrowInput, AcceptsMappedTokensWithPositions) {
    auto text_state = StartRecording<Utf8>();
    const auto rows = Array<arrow::Int64Builder, int64_t>({7, 9});
    auto list_offsets = Array<arrow::Int32Builder, int32_t>({0, 0, 2});
    auto large_offsets = Array<arrow::Int64Builder, int64_t>({0, 2});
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

    const auto strings =
        Array<arrow::StringBuilder, std::string>({"red", "fox"});
    for (bool positioned : {false, true}) {
        const uint64_t count = positioned ? 11 : 3;
        auto source =
            InvertedIndexWriter<Utf8>::Create({.row_count = count,
                                               .with_positions = positioned,
                                               .options = kOptions})
                .value();
        auto text = std::move(source);
        const auto before_text = text_state->calls;
        EXPECT_FALSE(source);
        const auto mismatch = positioned ? strings : restored;
        ExpectNativeCode(text->AddRows(*mismatch, nullptr),
                         milvus::InvalidParameter);
        if (positioned) {
            ExpectNativeCode(text->AddRows(*PositionedRows(true), nullptr),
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
            ExpectNativeCode(text->AddRows(*wrong_positions, nullptr),
                             milvus::InvalidParameter);
            auto large_tokens = Take(arrow::LargeListArray::FromArrays(
                *large_offsets, *token_array.values()));
            text->AddRows(*large_tokens, nullptr).value();
        }
    }
}

TEST(InvertedArrowInput, ValidatesUtf8InLargeStringsAndLists) {
    StartRecording<Utf8>();
    const auto strings =
        Array<arrow::StringBuilder, std::string>({"red", "fox"});
    auto list_offsets = Array<arrow::Int32Builder, int32_t>({0, 0, 2});
    auto text =
        InvertedIndexWriter<Utf8>::Create({.row_count = 4, .options = kOptions})
            .value();
    auto large_strings =
        Array<arrow::LargeStringBuilder, std::string>({"中文", ""});
    text->AddRows(*large_strings, nullptr).value();
    auto invalid_utf8 =
        Array<arrow::StringBuilder, std::string>({std::string(1, char(0xff))});
    ExpectNativeCode(text->AddRows(*invalid_utf8, nullptr),
                     milvus::InvalidParameter);
    auto token_lists =
        Take(arrow::ListArray::FromArrays(*list_offsets, *strings));
    text->AddRows(*token_lists, nullptr).value();
}

TEST(InvertedArrowInput, ChecksOnlyTermsInTheSelectedSlice) {
    auto text_state = StartRecording<Utf8>();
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
                                               .options = kOptions})
                .value();
        auto valid = input.Slice(1, 1);
        EXPECT_NO_THROW(sliced->AddRows(*valid, nullptr).value());
        EXPECT_EQ(text_state->last_rows, valid->data());
        const auto before = text_state->calls;
        for (int64_t row : {0, 2}) {
            ExpectNativeCode(sliced->AddRows(*input.Slice(row, 1), nullptr),
                             milvus::InvalidParameter);
        }
        EXPECT_EQ(text_state->calls, before);
    };
    check_slice(*mixed_lists, false);
    check_slice(*mixed_positioned, true);
}

template <ScalarKey Key, typename ArrowBuilder, typename Value>
void
CheckScalarInput(Value value) {
    auto state = StartRecording<Key>();
    auto writer = InvertedIndexWriter<Key>::Create({.row_count = 1}).value();
    auto rows = Array<ArrowBuilder, Value>({value});
    writer->AddRows(*rows, nullptr).value();
    EXPECT_EQ(state->last_rows, rows->data());
    writer->Finish(nullptr).value();
    EXPECT_TRUE(InvertedIndex<Key>::EstimateResources(
        DescribeBuild(*writer).value(), {}));
    EXPECT_FALSE((InvertedIndexWriter<Key>::Create(
        {.row_count = 1, .options = {{"inverted_backend", "missing"}}})));
}

TEST(InvertedArrowInput, ScalarTypesAndDefaultBackend) {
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
}  // namespace avocet::test
