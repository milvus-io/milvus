// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <limits>
#include <stdexcept>

#include "storage/IndexEntryDirectStreamWriter.h"
#include "filemanager/impl/LocalOutputStream.h"

namespace milvus::storage::test {
namespace {

class RecordingOutput final : public OutputStream {
 public:
    std::string bytes;
    size_t max_write = std::numeric_limits<size_t>::max();
    size_t fail_after = std::numeric_limits<size_t>::max();
    bool overreport = false;
    bool fail_close = false;
    bool closed = false;

    size_t
    Tell() const override {
        return bytes.size();
    }
    size_t
    Write(const void* data, size_t size) override {
        if (bytes.size() >= fail_after) {
            ThrowInfo(FileWriteFailed, "injected output failure");
        }
        if (overreport)
            return size + 1;
        const auto count =
            std::min({size, max_write, fail_after - bytes.size()});
        bytes.append(static_cast<const char*>(data), count);
        return count;
    }
    size_t
    Write(int, size_t) override {
        throw std::logic_error("unused");
    }
    void
    Close() override {
        if (fail_close)
            ThrowInfo(FileWriteFailed, "injected close failure");
        closed = true;
    }
};

template <typename Action>
void
ExpectCode(Action&& action, ErrorCode code) {
    try {
        action();
        FAIL() << "expected SegcoreError " << code;
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), code);
    }
}

nlohmann::json
Directory(const std::string& bytes) {
    if (bytes.size() < 32)
        throw std::runtime_error("truncated footer");
    uint16_t version;
    uint32_t directory_size;
    std::memcpy(&version, bytes.data() + bytes.size() - 32, sizeof(version));
    EXPECT_EQ(version, 3);
    std::memcpy(&directory_size, bytes.data() + bytes.size() - 4, 4);
    if (directory_size > bytes.size() - 32)
        throw std::runtime_error("truncated directory");
    return nlohmann::json::parse(
        bytes.substr(bytes.size() - 32 - directory_size, directory_size));
}

TEST(IndexEntryStreamWriterTest, RecordsRelativeOffsetsLengthAndCrc) {
    auto output = std::make_shared<RecordingOutput>();
    output->max_write = 2;
    IndexEntryDirectStreamWriter writer(output, 3);
    static_cast<IndexEntryWriter&>(writer).WriteEntryStream(
        "first", [&](OutputStream& entry) {
            EXPECT_EQ(entry.Tell(), 0);
            EXPECT_EQ(entry.Write("a", 1), 1);
            EXPECT_EQ(entry.Tell(), 1);
            EXPECT_EQ(entry.Write("bc", 2), 2);
            EXPECT_EQ(entry.Tell(), 3);
            EXPECT_FALSE(output->closed);
        });
    writer.WriteEntryStream("empty", [](OutputStream& entry) {
        EXPECT_EQ(entry.Write(nullptr, 0), 0);
    });
    writer.WriteEntry("old", "def", 3);
    writer.PutMeta("engine", "avocet");
    writer.Finish();
    EXPECT_TRUE(output->closed);
    EXPECT_EQ(writer.GetTotalBytesWritten(), output->bytes.size());
    EXPECT_EQ(output->bytes.substr(0, 14), "MVSIDXV3abcdef");
    const auto entries = Directory(output->bytes).at("entries");
    EXPECT_EQ(entries[0]["offset"], 0);
    EXPECT_EQ(entries[0]["size"], 3);
    EXPECT_EQ(entries[0]["crc32"], "364B3FB7");
    EXPECT_EQ(entries[1]["offset"], 3);
    EXPECT_EQ(entries[1]["size"], 0);
    EXPECT_EQ(entries[1]["crc32"], "00000000");
    EXPECT_EQ(entries[2]["offset"], 3);
    EXPECT_EQ(entries[2]["size"], 3);
    EXPECT_EQ(entries[3]["name"], "__meta__");
    EXPECT_THROW(writer.WriteEntryStream("late", [](OutputStream&) {}),
                 SegcoreError);
}

TEST(IndexEntryStreamWriterTest, ProducerFailurePreventsPublication) {
    auto output = std::make_shared<RecordingOutput>();
    IndexEntryDirectStreamWriter writer(output, 3);
    EXPECT_THROW(
        writer.WriteEntryStream("partial",
                                [](OutputStream& entry) {
                                    entry.Write("abc", 3);
                                    throw std::runtime_error("producer failed");
                                }),
        std::runtime_error);
    const auto partial = output->bytes;
    EXPECT_THROW(writer.Finish(), SegcoreError);
    EXPECT_THROW(writer.WriteEntry("later", "x", 1), SegcoreError);
    EXPECT_EQ(output->bytes, partial);
    EXPECT_FALSE(output->closed);
    EXPECT_EQ(writer.GetTotalBytesWritten(), 0);
}

TEST(IndexEntryStreamWriterTest, OutputFailureSurvivesProducerCatch) {
    auto output = std::make_shared<RecordingOutput>();
    IndexEntryDirectStreamWriter writer(output, 3);
    output->fail_after = 9;  // One payload byte succeeds before the failure.
    EXPECT_THROW(writer.WriteEntryStream("partial",
                                         [](OutputStream& entry) {
                                             ExpectCode(
                                                 [&] { entry.Write("abc", 3); },
                                                 FileWriteFailed);
                                         }),
                 SegcoreError);
    EXPECT_EQ(output->bytes, "MVSIDXV3a");
    EXPECT_THROW(writer.Finish(), SegcoreError);
    EXPECT_FALSE(output->closed);
}

TEST(IndexEntryStreamWriterTest, RejectsZeroProgressAndOverreportedWrites) {
    for (const bool overreport : {false, true}) {
        auto output = std::make_shared<RecordingOutput>();
        IndexEntryDirectStreamWriter writer(output, 3);
        output->max_write = 0;
        output->overreport = overreport;
        ExpectCode(
            [&] {
                writer.WriteEntryStream(
                    "bad", [](OutputStream& entry) { entry.Write("abc", 3); });
            },
            FileWriteFailed);
        EXPECT_THROW(writer.Finish(), SegcoreError);
        EXPECT_FALSE(output->closed);
    }
}

TEST(IndexEntryStreamWriterTest, StreamsFileDescriptorsAndRejectsTruncation) {
    auto file = std::unique_ptr<FILE, decltype(&std::fclose)>(std::tmpfile(),
                                                              std::fclose);
    ASSERT_NE(file, nullptr);
    ASSERT_EQ(std::fwrite("abcdef", 1, 6, file.get()), 6);
    ASSERT_EQ(std::fflush(file.get()), 0);
    std::rewind(file.get());
    auto output = std::make_shared<RecordingOutput>();
    IndexEntryDirectStreamWriter writer(output, 2);
    writer.WriteEntryStream("file", [&](OutputStream& entry) {
        EXPECT_EQ(entry.Write(fileno(file.get()), 6), 6);
        EXPECT_EQ(entry.Tell(), 6);
    });
    writer.Finish();
    EXPECT_EQ(output->bytes.substr(8, 6), "abcdef");
    std::rewind(file.get());
    auto failed_output = std::make_shared<RecordingOutput>();
    IndexEntryDirectStreamWriter failed(failed_output, 2);
    ExpectCode([&] { failed.WriteEntry("short", fileno(file.get()), 7); },
               FileReadFailed);
    EXPECT_THROW(failed.Finish(), SegcoreError);
}

TEST(IndexEntryStreamWriterTest,
     CloseFailureCannotBeRetriedOrReportedComplete) {
    auto output = std::make_shared<RecordingOutput>();
    IndexEntryDirectStreamWriter writer(output, 3);
    writer.WriteEntry("data", "abc", 3);
    output->fail_close = true;
    ExpectCode([&] { writer.Finish(); }, FileWriteFailed);
    const auto partial = output->bytes;
    EXPECT_THROW(writer.Finish(), SegcoreError);
    EXPECT_EQ(output->bytes, partial);
    EXPECT_EQ(writer.GetTotalBytesWritten(), 0);
}

TEST(IndexEntryStreamWriterTest, ValidatesStreamAndReservedNames) {
    EXPECT_THROW(IndexEntryDirectStreamWriter(nullptr), SegcoreError);
    auto output = std::make_shared<RecordingOutput>();
    EXPECT_THROW(IndexEntryDirectStreamWriter(output, 0), SegcoreError);
    IndexEntryDirectStreamWriter writer(output, 3);
    EXPECT_THROW(writer.WriteEntry("__meta__", "x", 1), SegcoreError);
    writer.WriteEntryStream("data", [](OutputStream&) {});
    EXPECT_THROW(writer.WriteEntryStream("data", [](OutputStream&) {}),
                 SegcoreError);
    writer.Finish();
}

TEST(IndexEntryStreamWriterTest,
     ProducerCannotCloseBorrowedStreamOrOverflowSize) {
    for (const bool close : {false, true}) {
        auto output = std::make_shared<RecordingOutput>();
        IndexEntryDirectStreamWriter writer(output, 3);
        EXPECT_THROW(writer.WriteEntryStream(
                         "bad",
                         [&](OutputStream& entry) {
                             if (close)
                                 entry.Close();
                             else
                                 entry.Write(
                                     "x", std::numeric_limits<size_t>::max());
                         }),
                     SegcoreError);
        EXPECT_EQ(output->bytes, "MVSIDXV3");
        EXPECT_THROW(writer.Finish(), SegcoreError);
    }
}

TEST(IndexEntryStreamWriterTest, FinishWriteFailuresPreventRetry) {
    auto complete = std::make_shared<RecordingOutput>();
    IndexEntryDirectStreamWriter reference(complete, 3);
    reference.WriteEntry("data", "abc", 3);
    reference.Finish();
    for (const size_t offset :
         {size_t{11}, size_t{12}, size_t{13}, complete->bytes.size() - 1}) {
        auto output = std::make_shared<RecordingOutput>();
        IndexEntryDirectStreamWriter writer(output, 3);
        writer.WriteEntry("data", "abc", 3);
        output->fail_after = offset;
        ExpectCode([&] { writer.Finish(); }, FileWriteFailed);
        const auto partial = output->bytes;
        EXPECT_THROW(writer.Finish(), SegcoreError);
        EXPECT_EQ(output->bytes, partial);
        EXPECT_EQ(writer.GetTotalBytesWritten(), 0);
        EXPECT_FALSE(output->closed);
    }
}

TEST(IndexEntryStreamWriterTest, PreservesProducerCancellationCode) {
    auto output = std::make_shared<RecordingOutput>();
    IndexEntryDirectStreamWriter writer(output, 3);
    ExpectCode(
        [&] {
            writer.WriteEntryStream("cancelled", [](OutputStream& entry) {
                entry.Write("abc", 3);
                ThrowInfo(FollyCancel, "injected cancellation");
            });
        },
        FollyCancel);
    EXPECT_THROW(writer.Finish(), SegcoreError);
    EXPECT_FALSE(output->closed);
}

#if defined(__linux__)
TEST(IndexEntryStreamWriterTest, RealLocalOutputFailureCannotPublish) {
    auto output = std::make_shared<LocalOutputStream>("/dev/full");
    IndexEntryDirectStreamWriter writer(output, 3);
    ExpectCode(
        [&] {
            writer.WriteEntryStream(
                "data", [](OutputStream& entry) { entry.Write("abc", 3); });
            writer
                .Finish();  // Small writes may fail only when the stream closes.
        },
        FileWriteFailed);
    EXPECT_THROW(writer.Finish(), SegcoreError);
    EXPECT_EQ(writer.GetTotalBytesWritten(), 0);
}
#endif

}  // namespace
}  // namespace milvus::storage::test
