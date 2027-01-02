// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "storage/VoeStream.h"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <future>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "cachinglayer/LoadAdmissionController.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "folly/CancellationToken.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"
#include "nlohmann/json.hpp"
#include "storage/Crc32cUtil.h"
#include "storage/EntryStreamUtils.h"
#include "storage/IndexEntryDirectStreamWriter.h"
#include "storage/IndexEntryEncryptedLocalWriter.h"
#include "storage/IndexEntryReader.h"
#include "storage/LoadConfig.h"
#include "storage/LoadScheduling.h"
#include "storage/PluginLoader.h"
#include "storage/VoeFileReader.h"
#include "storage/VoeFileWriter.h"
#include "storage/VoeFormat.h"
#include "storage/test_utils/V3FileTestUtils.h"
#include "test_utils/AsyncLoadTestUtils.h"

using namespace milvus::storage;
using namespace milvus::storage::v3_test;

using VoeStreamTest = V3FileTest;
using VoeStreamEncryptedTest = EncryptedV3FileTest;

static VoeFileReader::OpenInput
ReuseInput(std::shared_ptr<milvus::InputStream> input) {
    return
        [input](
            bool) -> folly::coro::Task<std::shared_ptr<milvus::InputStream>> {
            co_return input;
        };
}

static bool
CanReserveBytes(size_t bytes) {
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    if (!budget.TryAcquire({bytes, 0}, milvus::LoadSchedulingPriority::High)) {
        return false;
    }
    budget.Release({bytes, 0});
    return true;
}

TEST(VoeFormatTest, StreamKeys) {
    EXPECT_EQ(VoeStreamKey(101, 0, false), "validity/101");
    EXPECT_EQ(VoeStreamKey(102, 2, true), "offsets/102[][]");
}

TEST_F(VoeStreamTest, ReadsOnlyCellsCoveringLogicalRange) {
    constexpr int64_t full_bytes = 1 << 20;
    const std::string first_path = "voe_first";
    const std::string last_path = "voe_last";
    constexpr int64_t boundary = full_bytes * 8;
    {
        std::vector<uint8_t> bits(full_bytes, 0);
        bits.back() = 0x80;
        const int64_t offsets[] = {0, 2, 2};
        const VoeFileWriter::Input streams[] = {
            {.key = "validity/101", .bit_count = boundary, .bitmap = bits},
            {.key = "offsets/102", .offsets = offsets},
            {.key = "offsets/103", .offsets = {offsets, 1}}};
        VoeFileWriter::Write(fs_, first_path, nullptr, streams);
    }
    {
        const int64_t offsets[] = {2, 3};
        const uint8_t bits[] = {0x06};
        const VoeFileWriter::Input streams[] = {
            {.key = "offsets/102", .begin = 3, .offsets = offsets},
            {.key = "validity/101",
             .begin = boundary,
             .bit_count = 3,
             .bitmap = bits}};
        VoeFileWriter::Write(fs_, last_path, nullptr, streams);
    }

    auto first =
        std::make_shared<RecordingInputStream>(CreateInputStream(first_path));
    auto last =
        std::make_shared<RecordingInputStream>(CreateInputStream(last_path));
    // The manifest file order need not match the stream order.
    VoeDirectory files;
    files.AddFile(ReuseInput(last));
    const auto bytes = files.MemoryUsage();
    EXPECT_GT(bytes, 0);
    EXPECT_THROW(VoeStream::Open(files, "validity/101", boundary + 3),
                 milvus::SegcoreError);
    files.AddFile(ReuseInput(first));
    EXPECT_GT(files.MemoryUsage(), bytes);
    const size_t first_metadata = first->ReadRanges().size();
    const size_t last_metadata = last->ReadRanges().size();
    auto validity = VoeStream::Open(files, "validity/101", boundary + 3);
    auto offsets = VoeStream::Open(files, "offsets/102", 5);
    ASSERT_TRUE(validity);
    ASSERT_TRUE(offsets);
    EXPECT_FALSE(VoeStream::Open(files, "validity/104", 1));
    EXPECT_THROW(validity->CellIndex(-1), milvus::SegcoreError);
    EXPECT_THROW(validity->CellIndex(boundary + 3), milvus::SegcoreError);
    EXPECT_THROW(offsets->CellIndex(std::numeric_limits<int64_t>::max()),
                 milvus::SegcoreError);
    EXPECT_EQ(first->ReadRanges().size(), first_metadata);
    EXPECT_EQ(last->ReadRanges().size(), last_metadata);

    const auto& left = validity->Cells()[validity->CellIndex(boundary - 1)];
    EXPECT_EQ(left.file_index, 1);
    const auto bitmap = left.Read();
    ASSERT_EQ(bitmap.size(), full_bytes);
    EXPECT_EQ(static_cast<uint8_t>(bitmap.back()), 0x80);
    const auto& right = validity->Cells()[validity->CellIndex(boundary)];
    EXPECT_EQ(right.file_index, 0);
    EXPECT_EQ(right.Read(), "\x06");
    size_t head_bytes = 0;
    for (size_t i = first_metadata; i < first->ReadRanges().size(); ++i) {
        const auto range = first->ReadRanges()[i];
        EXPECT_GE(range.offset, MILVUS_V3_MAGIC_SIZE);
        EXPECT_LE(range.offset + range.size, MILVUS_V3_MAGIC_SIZE + full_bytes);
        head_bytes += range.size;
    }
    EXPECT_EQ(head_bytes, full_bytes);
    ASSERT_EQ(last->ReadRanges().size(), last_metadata + 1);
    EXPECT_EQ(last->ReadRanges().back().offset,
              MILVUS_V3_MAGIC_SIZE + 2 * sizeof(int64_t));
    EXPECT_EQ(last->ReadRanges().back().size, 1);

    const auto check_offset =
        [&](const VoeStream& stream, int64_t position, int64_t expected) {
            const auto& cell = stream.Cells()[stream.CellIndex(position)];
            const auto data = cell.Read();
            const auto offset = (position - cell.begin) * sizeof(int64_t);
            ASSERT_GE(data.size(), offset + sizeof(int64_t));
            int64_t value;
            std::memcpy(&value, data.data() + offset, sizeof(value));
            EXPECT_EQ(value, expected);
        };
    // The boundaries for row 2 live in different files.
    check_offset(*offsets, 2, 2);
    const auto first_reads = first->ReadRanges().size();
    check_offset(*offsets, 3, 2);
    check_offset(*offsets, 4, 3);
    EXPECT_EQ(first->ReadRanges().size(), first_reads);

    auto empty_offsets = VoeStream::Open(files, "offsets/103", 1);
    ASSERT_TRUE(empty_offsets);
    check_offset(*empty_offsets, 0, 0);
}

TEST_F(VoeStreamTest, CellOutlivesDirectoryAndOpenRequest) {
    const std::string path = "voe/local";
    const uint8_t bits = 0x05;
    const VoeFileWriter::Input input{
        .key = "validity/101", .bit_count = 3, .bitmap = {&bits, 1}};
    VoeFileWriter::Write(fs_, path, nullptr, {&input, 1});
    auto reader =
        IndexEntryReader::Open(CreateInputStream(path), GetFileSize(path));
    EXPECT_EQ(reader->IndexMeta().at("voe_version"), 1);
    EXPECT_EQ(reader->ReadEntry("p0").data, std::vector<uint8_t>{bits});

    int opens = 0;
    folly::CancellationSource source;
    milvus::OpContext ctx(source.getToken());
    auto stream = [&] {
        VoeDirectory files;
        files.AddFile(
            [&](bool)
                -> folly::coro::Task<std::shared_ptr<milvus::InputStream>> {
                ++opens;
                co_return CreateInputStream(path);
            },
            0,
            &ctx);
        return VoeStream::Open(files, input.key, input.bit_count);
    }();
    ASSERT_TRUE(stream);
    ASSERT_EQ(opens, 1);
    auto cell = stream->Cells().front();
    stream.reset();
    source.requestCancellation();
    try {
        cell.Read(&ctx);
        FAIL() << "Cancelled read succeeded";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::FollyCancel);
    }
    EXPECT_EQ(opens, 1);
    std::weak_ptr<const VoeFileReader> reader_ref = cell.file;
    auto pending = cell.ReadAsync(nullptr);
    cell.file.reset();
    ASSERT_FALSE(reader_ref.expired());
    EXPECT_EQ(folly::coro::blockingWait(std::move(pending)),
              std::string(1, bits));
    EXPECT_TRUE(reader_ref.expired());
    EXPECT_EQ(opens, 2);
}

TEST_F(VoeStreamTest, AsyncReadUsesCurrentRequestAndDrainsOnCancellation) {
    const std::string path = "voe_async";
    const uint8_t bits[] = {5};
    const VoeFileWriter::Input input{
        .key = "validity/101", .bit_count = 3, .bitmap = bits};
    VoeFileWriter::Write(fs_, path, nullptr, {&input, 1});
    std::vector<uint8_t> data(GetFileSize(path));
    ASSERT_EQ(CreateInputStream(path)->ReadAt(data.data(), 0, data.size()),
              data.size());
    auto direct = std::make_shared<milvus::test::ControlledDirectReadFile>(
        std::move(data));
    auto source = std::make_shared<RemoteInputStream>(direct);
    const bool previous = LoadAsyncReadEnabled();
    auto restore = folly::makeGuard([&] { SetLoadAsyncReadEnabled(previous); });
    SetLoadAsyncReadEnabled(true);
    constexpr size_t capacity = 64 * 1024;
    milvus::test::ScopedLoadTransientBudget limit(capacity);
    milvus::OpContext opener;
    milvus::OpContext query;
    query.runtime_load_priority = milvus::LoadSchedulingPriority::Urgent;
    auto* expected = &opener;
    VoeDirectory files;
    files.AddFile(
        [&](bool async)
            -> folly::coro::Task<std::shared_ptr<milvus::InputStream>> {
            auto* executor = co_await folly::coro::co_current_executor;
            EXPECT_TRUE(async);
            EXPECT_EQ(GetLoadSequence(executor),
                      expected ? expected->sequence_id : 0);
            EXPECT_EQ(
                ResolveLoadSchedulingPriority(
                    executor, milvus::LoadSchedulingPriority::High),
                milvus::cachinglayer::LoadAdmissionController::ResolvePriority(
                    expected));
            co_return source;
        },
        0,
        &opener);
    auto stream = VoeStream::Open(files, input.key, input.bit_count);
    ASSERT_TRUE(stream);
    EXPECT_EQ(direct->DirectReadCalls().size(), 3);
    EXPECT_EQ(direct->ReadAtCalls(), 0);
    const auto& cell = stream->Cells().front();
    expected = nullptr;
    direct->ResetCounters();
    direct->SetAutoComplete(false);
    folly::CancellationSource cancel;
    auto read = std::async(std::launch::async, [&] {
        return folly::coro::blockingWait(folly::coro::co_withCancellation(
            cancel.getToken(), cell.ReadAsync(nullptr)));
    });
    const auto issued = direct->WaitForCallCount(1);
    cancel.requestCancellation();
    direct->SetAutoComplete(true);
    if (!direct->DirectReadCalls().empty()) {
        EXPECT_EQ(read.wait_for(std::chrono::milliseconds(20)),
                  std::future_status::timeout);
        EXPECT_FALSE(CanReserveBytes(capacity));
        direct->Complete(0);
    }
    ASSERT_TRUE(issued);
    try {
        read.get();
        FAIL() << "Cancelled async read succeeded";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::FollyCancel);
    }
    EXPECT_TRUE(CanReserveBytes(capacity));
    expected = &query;
    EXPECT_EQ(cell.Read(&query), std::string(1, bits[0]));
    EXPECT_EQ(direct->DirectReadCalls().size(), 2);
    EXPECT_EQ(direct->ReadAtCalls(), 0);
}

TEST_F(VoeStreamTest, CancelledMetadataLoadLeavesNoRangesAndCanRetry) {
    const std::string path = "voe_cancel";
    const uint8_t bits[] = {1};
    const VoeFileWriter::Input input{
        .key = "validity/101", .bit_count = 1, .bitmap = bits};
    VoeFileWriter::Write(fs_, path, nullptr, {&input, 1});
    folly::CancellationSource cancel;
    auto source = std::make_shared<DelayedFailingInputStream>(
        CreateInputStream(path),
        std::vector<DelayedFailingInputStream::Rule>{
            {MILVUS_V3_MAGIC_SIZE + sizeof(bits),
             std::chrono::milliseconds(0),
             false,
             [&] { cancel.requestCancellation(); }}});
    VoeDirectory files;
    try {
        milvus::OpContext ctx(cancel.getToken());
        files.AddFile(ReuseInput(source), 0, &ctx);
        FAIL() << "Cancelled metadata load succeeded";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::FollyCancel);
    }
    EXPECT_FALSE(files.Contains(input.key));
    files.AddFile(fs_, path);
    EXPECT_TRUE(VoeStream::Open(files, input.key, input.bit_count));
}

TEST_F(VoeStreamTest, RejectsInvalidRangeDirectoriesBeforeDataIO) {
    const std::string path = "voe_directory";
    nlohmann::json streams = {
        {"offset/101", {{"x", {0, 3}}}},
        {"validity/missing_head", {{"x", {1, 3}}}},
        {"validity/missing_tail", {{"x", {0, 2}}}},
        {"validity/gap", {{"x", {0, 1}}, {"y", {2, 3}}}},
        {"validity/overlap", {{"x", {0, 2}}, {"y", {1, 3}}}},
        {"validity/empty_cell", {{"x", {0, 0}}}},
        {"validity/reserved", {{"__meta__", {0, 3}}}},
        {"validity/missing_entry", {{"z", {0, 3}}}},
        {"validity/fraction", {{"x", {0, 3.0}}}},
        {"validity/overflow",
         {{"x", {0, std::numeric_limits<uint64_t>::max()}}}},
        {"validity/wrong_shape", {{"x", {0}}}}};
    for (const auto& [name, ranges] : streams.items()) {
        SCOPED_TRACE(name);
        IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
        const uint8_t data = 0;
        writer.WriteEntry("x", &data, 1);
        writer.WriteEntry("y", &data, 1);
        writer.WriteEntry("valid", &data, 1);
        writer.PutMeta("voe",
                       nlohmann::json{{name, ranges},
                                      {"validity/101", {{"valid", {0, 3}}}}});
        writer.Finish();
        auto input =
            std::make_shared<RecordingInputStream>(CreateInputStream(path));
        VoeDirectory files;
        files.AddFile(ReuseInput(input));
        const auto metadata_reads = input->ReadRanges().size();
        ASSERT_TRUE(VoeStream::Open(files, "validity/101", 3));
        try {
            (void)VoeStream::Open(files, name, 3);
            FAIL() << "Invalid Cell directory accepted";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(),
                      milvus::ErrorCode::DataFormatBroken);
        }
        EXPECT_EQ(input->ReadRanges().size(), metadata_reads);
    }
}

TEST_F(VoeStreamTest, EmptyAndMalformedStreamsDoNotConsumeDataEntries) {
    const std::string path = "voe_empty_stream";
    IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
    writer.WriteEntry("x", "a", 1);
    writer.PutMeta("voe",
                   nlohmann::json{{"validity/100", nlohmann::json::object()},
                                  {"validity/101", {{"x", {0, 8}}}},
                                  {"validity/102", 42},
                                  {"validity/103",
                                   {{"missing", {0, 4}}, {"absent", {4, 8}}}}});
    writer.Finish();
    VoeDirectory files;
    files.AddFile(fs_, path);
    EXPECT_TRUE(VoeStream::Open(files, "validity/101", 8));
    EXPECT_THROW(VoeStream::Open(files, "validity/100", 8),
                 milvus::SegcoreError);
    EXPECT_THROW(VoeStream::Open(files, "validity/102", 8),
                 milvus::SegcoreError);
    EXPECT_THROW(VoeStream::Open(files, "validity/103", 8),
                 milvus::SegcoreError);
}

TEST_F(VoeStreamTest, LargeDirectoryReplacesSingleSlotBeforeGrowing) {
    const std::string path = "voe_large_directory";
    IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
    writer.WriteEntry(std::string(kIndexEntryTailReadBytes, 'x'), "a", 1);
    writer.Finish();
    auto input = CreateInputStream(path);
    const auto directory =
        ReadIndexEntryDirectory(input, GetFileSize(path), {}).first;
    const auto& meta = directory.At(MILVUS_V3_META_ENTRY_NAME);
    const auto start = std::get<PlainEntrySource>(meta.source).remote_offset +
                       meta.plaintext_size;

    constexpr size_t capacity = 2 * kIndexEntryTailReadBytes;
    milvus::test::ScopedLoadTransientBudget limit(capacity);
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    const auto previous = budget.CapacitySlots();
    auto restore = folly::makeGuard([&] { budget.SetCapacitySlots(previous); });
    budget.SetCapacitySlots(1);
    for (bool fail : {true, false}) {
        bool extended = false;
        auto source = std::make_shared<DelayedFailingInputStream>(
            input,
            std::vector<DelayedFailingInputStream::Rule>{
                {start, std::chrono::milliseconds(0), fail, [&] {
                     extended = true;
                     EXPECT_FALSE(CanReserveBytes(1));
                 }}});
        VoeFileReader reader(ReuseInput(source), 0);
        auto open = [&] { reader.Open(nullptr, [](const auto&) {}); };
        if (fail) {
            EXPECT_THROW(open(), milvus::SegcoreError);
        } else {
            open();
        }
        EXPECT_TRUE(extended);
        EXPECT_TRUE(CanReserveBytes(capacity));
    }
}

TEST_F(VoeStreamTest, HoldsMetadataBudgetDuringConversion) {
    const std::string path = "voe_metadata_budget";
    IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
    writer.PutMeta("padding", std::string(1024, 'x'));
    writer.Finish();
    milvus::test::ScopedLoadTransientBudget limit(64 * 1024);
    VoeFileReader reader(ReuseInput(CreateInputStream(path)), 0);
    reader.Open(nullptr,
                [](const auto&) { EXPECT_FALSE(CanReserveBytes(48 * 1024)); });
    EXPECT_TRUE(CanReserveBytes(48 * 1024));
    // This file only contains __meta__.
    EXPECT_THROW(folly::coro::blockingWait(reader.ReadCellAsync(0, nullptr)),
                 milvus::SegcoreError);
    EXPECT_THROW(folly::coro::blockingWait(reader.ReadCellAsync(1, nullptr)),
                 milvus::SegcoreError);
}

TEST_F(VoeStreamTest, RejectsDuplicateMetadataKeysWithValidChecksum) {
    const std::string path = "voe_duplicate_key";
    IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
    writer.WriteEntry("x", "a", 1);
    writer.WriteEntry("y", "b", 1);
    writer.PutMeta("voe",
                   nlohmann::json{{"validity/100", {{"x", {0, 8}}}},
                                  {"validity/101", {{"y", {0, 8}}}}});
    writer.Finish();

    // Give both members the same name without changing the V3 layout.
    std::string data(GetFileSize(path), '\0');
    auto input = CreateInputStream(path);
    ASSERT_EQ(input->ReadAt(data.data(), 0, data.size()), data.size());
    const auto directory =
        ReadIndexEntryDirectory(input, data.size(), {}).first;
    const auto& meta = directory.At(MILVUS_V3_META_ENTRY_NAME);
    const auto start = std::get<PlainEntrySource>(meta.source).remote_offset;
    const std::string original = "validity/101";
    const auto key = data.find(original, start);
    const auto crc =
        data.find(Crc32cToHex(meta.expected_crc), start + meta.plaintext_size);
    ASSERT_NE(key, std::string::npos);
    ASSERT_NE(crc, std::string::npos);
    data.replace(key, original.size(), "validity/100");
    const auto updated =
        Crc32cToHex(Crc32cValue(data.data() + start, meta.plaintext_size));
    data.replace(crc, updated.size(), updated);
    auto output = CreateOutputStream(path);
    output->Write(data.data(), data.size());
    output->Close();

    VoeDirectory files;
    try {
        files.AddFile(fs_, path);
        FAIL() << "Accepted a duplicate stream key";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::DataFormatBroken);
        EXPECT_NE(std::string(error.what()).find("Duplicate VOE metadata key"),
                  std::string::npos);
    }
    EXPECT_FALSE(files.Contains("validity/100"));
}

TEST_F(VoeStreamTest, RejectsDuplicateEntryOwnersBeforePublishingFile) {
    const std::string path = "voe_extra_ranges";
    VoeDirectory files;
    EXPECT_THROW(files.AddFile(nullptr, path), milvus::SegcoreError);
    for (bool unused_entry : {false, true}) {
        IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
        writer.WriteEntry("x", "a", 1);
        if (unused_entry) {
            writer.WriteEntry("y", "b", 1);
        }
        writer.PutMeta("voe",
                       nlohmann::json{{"validity/101", {{"x", {0, 1}}}},
                                      {"validity/102", {{"x", {0, 1}}}}});
        writer.Finish();
        try {
            files.AddFile(fs_, path);
            FAIL() << "Accepted two streams sharing an entry";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(),
                      milvus::ErrorCode::DataFormatBroken);
        }
        EXPECT_FALSE(files.Contains("validity/101"));
        EXPECT_FALSE(files.Contains("validity/102"));
    }
}

TEST_F(VoeStreamTest, PropagatesEntryFailuresBeforeDelivery) {
    const std::string path = "voe_failure";
    const uint8_t value = 0;
    const VoeFileWriter::Input inputs[] = {
        {.key = "validity/101", .bit_count = 1, .bitmap = {&value, 1}},
        {.key = "validity/101",
         .begin = 1,
         .bit_count = 1,
         .bitmap = {&value, 1}}};
    VoeFileWriter::Write(fs_, path, nullptr, inputs);
    {
        std::fstream file(GetRootPath() + "/" + path,
                          std::ios::in | std::ios::out | std::ios::binary);
        file.seekp(MILVUS_V3_MAGIC_SIZE + 1);
        file.put(1);
        ASSERT_TRUE(file.good());
    }
    const auto verify = [&](std::shared_ptr<milvus::InputStream> input,
                            milvus::ErrorCode expected) {
        VoeDirectory files;
        files.AddFile(ReuseInput(input));
        auto stream = VoeStream::Open(files, "validity/101", 2);
        ASSERT_TRUE(stream);
        int delivered = 0;
        try {
            for (const auto& cell : stream->Cells()) {
                cell.Read();
                ++delivered;
            }
            FAIL() << "Expected the second Cell to fail";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), expected);
        }
        EXPECT_EQ(delivered, 1);
    };
    verify(CreateInputStream(path), milvus::ErrorCode::DataFormatBroken);
    auto short_read = std::make_shared<DelayedFailingInputStream>(
        CreateInputStream(path),
        std::vector<DelayedFailingInputStream::Rule>{
            {MILVUS_V3_MAGIC_SIZE + 1, std::chrono::milliseconds(0), true}});
    verify(short_read, milvus::ErrorCode::FileReadFailed);
}

TEST_F(VoeStreamTest, WritesDisjointFragmentsInFileOrder) {
    const uint8_t bits[] = {0x05};
    const int64_t boundaries[] = {12, 15, 18};
    const VoeFileWriter::Input inputs[] = {
        {.key = "validity/101", .begin = 9, .bit_count = 3, .bitmap = bits},
        {.key = "offsets/101", .begin = 10, .offsets = boundaries},
        {.key = "validity/101", .bit_count = 4, .bitmap = bits}};
    const std::string path = "voe_fragments";
    VoeFileWriter::Write(fs_, path, nullptr, inputs);
    auto reader =
        IndexEntryReader::Open(CreateInputStream(path), GetFileSize(path));
    const auto& ranges = reader->IndexMeta().at("voe");
    EXPECT_EQ(ranges.at("validity/101").at("p0"),
              nlohmann::json::array({9, 12}));
    EXPECT_EQ(ranges.at("offsets/101").at("p1"),
              nlohmann::json::array({10, 13}));
    EXPECT_EQ(ranges.at("validity/101").at("p2"),
              nlohmann::json::array({0, 4}));
    EXPECT_EQ(reader->ReadEntry("p0").data, std::vector<uint8_t>{0x05});
    EXPECT_EQ(reader->ReadEntry("p1").data.size(), sizeof(boundaries));
}

TEST_F(VoeStreamTest, RejectsInvalidInputsBeforeOpeningOutput) {
    const uint8_t bits[] = {1};
    const uint8_t extra[] = {1, 0};
    const int64_t boundaries[] = {0, 1};
    // Byte length alone can match an offsets payload while the input is a bitmap.
    constexpr int64_t positions = (1 << 20) / sizeof(int64_t) + 1;
    const std::vector<uint8_t> wrong_type(positions * sizeof(int64_t));
    const int64_t nonzero[] = {1, 2};
    const int64_t negative[] = {-1, 0};
    const int64_t decreasing[] = {0, 3, 2};
    const VoeFileWriter::Input invalid[] = {
        {.key = "offsets/101", .offsets = nonzero},
        {.key = "offsets/101", .begin = 9, .offsets = negative},
        {.key = "offsets/101", .offsets = decreasing},
        {.key = "offsets/101", .bit_count = positions, .bitmap = wrong_type},
        {.key = "validty/101", .bit_count = 1, .bitmap = bits},
        {.key = "offsets/101", .bit_count = 1, .bitmap = bits},
        {.key = "validity/101", .offsets = boundaries},
        {.key = "validity/101", .bit_count = 0, .bitmap = bits},
        {.key = "validity/101", .begin = -1, .bit_count = 1, .bitmap = bits},
        {.key = "validity/101",
         .begin = std::numeric_limits<int64_t>::max(),
         .bit_count = 1,
         .bitmap = bits},
        {.key = "validity/101", .bit_count = 9, .bitmap = bits},
        {.key = "validity/101", .bit_count = 8, .bitmap = extra},
        {.key = "validity/101", .bit_count = 1},
        {.key = "offsets/101", .bitmap = bits, .offsets = boundaries},
        {.key = "offsets/101", .bit_count = 1, .offsets = boundaries}};
    const std::string path = "voe_bad_input";
    const VoeFileWriter::Input valid{.key = "offsets/101",
                                     .offsets = boundaries};
    EXPECT_THROW(VoeFileWriter::Write(nullptr, path, nullptr, {&valid, 1}),
                 milvus::SegcoreError);
    EXPECT_THROW(VoeFileWriter::Write(fs_, path, nullptr, {}),
                 milvus::SegcoreError);
    for (const auto& input : invalid) {
        EXPECT_THROW(VoeFileWriter::Write(fs_, path, nullptr, {&input, 1}),
                     milvus::SegcoreError);
    }
    const VoeFileWriter::Input overlapping[] = {
        {.key = "validity/101", .begin = 4, .bit_count = 3, .bitmap = bits},
        {.key = "validity/101", .bit_count = 5, .bitmap = bits}};
    EXPECT_THROW(VoeFileWriter::Write(fs_, path, nullptr, overlapping),
                 milvus::SegcoreError);
    const VoeFileWriter::Input reversed_bounds[] = {
        {.key = "offsets/101", .begin = 2, .offsets = boundaries},
        {.key = "offsets/101", .offsets = boundaries}};
    EXPECT_THROW(VoeFileWriter::Write(fs_, path, nullptr, reversed_bounds),
                 milvus::SegcoreError);
    const auto info = fs_->GetFileInfo(path);
    ASSERT_TRUE(info.ok());
    EXPECT_EQ(info.ValueOrDie().type(), arrow::fs::FileType::NotFound);
}

TEST_F(VoeStreamTest, SplitsLargeInputsAndRejectsOversizedStoredCells) {
    constexpr size_t limit = 1 << 20;
    const std::vector<uint8_t> bits(limit + 1);
    constexpr int64_t count = limit * 8 + 1;
    const VoeFileWriter::Input input{
        .key = "validity/101", .bit_count = count, .bitmap = bits};
    VoeFileWriter::Write(fs_, "voe_split", nullptr, {&input, 1});
    VoeDirectory files;
    files.AddFile(fs_, "voe_split");
    const auto stream = VoeStream::Open(files, input.key, count);
    ASSERT_TRUE(stream);
    ASSERT_EQ(stream->Cells().size(), 2);
    EXPECT_EQ(stream->Cells()[0].end, limit * 8);
    EXPECT_EQ(stream->Cells()[1].begin, limit * 8);

    // A generic V3 writer can store an oversized Cell with a valid bit count.
    const std::string path = "voe_oversized_entry";
    {
        IndexEntryDirectStreamWriter packed(CreateOutputStream(path));
        packed.WriteEntry("bits", bits.data(), bits.size());
        packed.PutMeta("voe",
                       nlohmann::json{{input.key, {{"bits", {0, count}}}}});
        packed.PutMeta("padding", std::string(limit, 'x'));
        packed.Finish();
    }
    auto source =
        std::make_shared<RecordingInputStream>(CreateInputStream(path));
    VoeDirectory oversized;
    oversized.AddFile(ReuseInput(source));
    const auto reads = source->ReadRanges().size();
    EXPECT_THROW(VoeStream::Open(oversized, input.key, count),
                 milvus::SegcoreError);
    EXPECT_EQ(source->ReadRanges().size(), reads);
}

TEST_F(VoeStreamEncryptedTest, UsesRegisteredAndTaskKeys) {
    auto context = PluginLoader::GetInstance().registerCipherPluginContext(
        1, 100, "test-key");
    ASSERT_EQ(context->key, nullptr);
    const auto bits = GeneratePattern(256);
    const VoeFileWriter::Input stream{
        .key = "validity/101",
        .bit_count = static_cast<int64_t>(bits.size() * 8),
        .bitmap = bits};
    const auto write = [&](const std::string& path) {
        VoeFileWriter::Write(fs_, path, context.get(), {&stream, 1});
        auto input = CreateInputStream(path);
        auto reader = IndexEntryReader::Open(input, input->Size(), 100);
        const auto& meta = reader->Directory().At(MILVUS_V3_META_ENTRY_NAME);
        ASSERT_TRUE(std::holds_alternative<EncryptedEntrySource>(meta.source));
        uint32_t stored_size = 0;
        ASSERT_EQ(
            input->ReadAt(&stored_size, input->Size() - 8, sizeof(stored_size)),
            sizeof(stored_size));
        EXPECT_EQ(stored_size, meta.plaintext_size + kMockTagSize);
        EXPECT_EQ(reader->IndexMeta().at("voe").at(stream.key).at("p0"),
                  nlohmann::json::array({0, stream.bit_count}));
        ASSERT_TRUE(std::holds_alternative<EncryptedEntrySource>(
            reader->Directory().At("p0").source));
        const auto entry = reader->ReadEntry("p0");
        EXPECT_EQ(entry.data, bits);

        VoeDirectory files;
        files.AddFile(fs_, path, 100);
        const auto validity =
            VoeStream::Open(files, stream.key, stream.bit_count);
        ASSERT_TRUE(validity);
        const auto& file = validity->Cells().front().file;
        EXPECT_GT(static_cast<size_t>(files.MemoryUsage()),
                  file->MemoryUsage());
        EXPECT_EQ(validity->Cells().front().Read(),
                  std::string(bits.begin(), bits.end()));
    };
    write("voe/registered");
    EXPECT_EQ(mock_cipher_->keyset_calls.load(), 0);
    char key[] = "test-key";
    context->key = key;
    const bool previous = LoadAsyncReadEnabled();
    auto restore = folly::makeGuard([&] { SetLoadAsyncReadEnabled(previous); });
    SetLoadAsyncReadEnabled(true);
    write("voe/task");
    EXPECT_EQ(mock_cipher_->keyset_calls.load(), 1);
    key[0] = '\0';
    EXPECT_THROW(write("voe/empty"), milvus::SegcoreError);
}

TEST_F(VoeStreamEncryptedTest,
       WriterPreservesCipherErrorCodeWithoutKeyMaterial) {
    struct FailingCipher : MockCipherPlugin {
        std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>
        GetEncryptorForKeyset(int64_t,
                              int64_t,
                              const std::string& key) override {
            throw milvus::SegcoreError(milvus::ErrorCode::StorageTransientError,
                                       key);
        }
    };
    PluginLoader::GetInstance().registerPluginForTest(
        std::make_shared<FailingCipher>());
    const CPluginContext context{1, 100, "test-keyset-marker"};
    const int64_t offsets[] = {0};
    const VoeFileWriter::Input input{.key = VoeStreamKey(101, 0, true),
                                     .offsets = offsets};
    try {
        VoeFileWriter::Write(fs_, "voe_cipher_failure", &context, {&input, 1});
        FAIL() << "Expected the cipher plugin to fail";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(),
                  milvus::ErrorCode::StorageTransientError);
        EXPECT_EQ(std::string(error.what()).find(context.key),
                  std::string::npos);
    }
}

TEST_F(VoeStreamEncryptedTest, ReadsIndexWriterSlices) {
    const std::string path = "voe_slices";
    const auto data = GeneratePattern(kStreamSliceAlignment + 7);
    IndexEntryEncryptedLocalWriter packed(
        path, fs_, mock_cipher_, 1, 100, GetRootPath(), kStreamSliceAlignment);
    packed.WriteEntry("bits", data.data(), data.size());
    packed.PutMeta(
        "voe",
        nlohmann::json{{"validity/101", {{"bits", {0, data.size() * 8}}}}});
    packed.Finish();

    VoeDirectory files;
    files.AddFile(fs_, path, 100);
    auto stream = VoeStream::Open(files, "validity/101", data.size() * 8);
    ASSERT_TRUE(stream);
    EXPECT_EQ(stream->Cells().front().Read(),
              std::string(data.begin(), data.end()));
}
