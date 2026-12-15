// Copyright (C) 2026 Zilliz. All rights reserved.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

#include "storage/AsyncLoadExecutor.h"
#include "storage/LegacyIndexFileIO.h"
#include "arrow/filesystem/localfs.h"
#include "common/Slice.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/Baton.h"
#include "folly/system/ThreadName.h"
#include "storage/Event.h"
#include "storage/FileWriter.h"
#include "storage/LocalChunkManager.h"
#include "storage/FileManager.h"
#include "storage/artifact/FileSource.h"
#include "storage/LocalFileIOPool.h"
#include "storage/PluginLoader.h"
#include "storage/Util.h"
#include "test_utils/AsyncLoadTestUtils.h"
#include "test_utils/PlannerCipherPlugin.h"
#include "test_utils/TmpPath.h"
#include <array>
#include <atomic>
#include <fstream>
#include <future>
#include <gtest/gtest.h>
#include <map>
#include <numeric>
#include <optional>

namespace milvus::storage {
using cachinglayer::LoadAdmissionController;
using cachinglayer::LoadAdmissionLease;

namespace {
constexpr auto kPriority = proto::common::LoadPriority::HIGH;

std::vector<uint8_t>
Encode(const std::vector<uint8_t>& payload,
       DataType type = DataType::NONE,
       std::shared_ptr<CPluginContext> encryption = {}) {
    std::unique_ptr<IndexData> codec;
    const uint8_t empty_payload = 0;
    if (type == DataType::NONE) {
        codec = std::make_unique<IndexData>(
            payload.empty() ? &empty_payload : payload.data(), payload.size());
    } else {
        auto field = CreateFieldData(type, DataType::NONE, false);
        if (type == DataType::STRING) {
            const std::string value(payload.begin(), payload.end());
            field->FillFieldData(&value, 1);
        } else {
            field->FillFieldData(payload.data(), payload.size());
        }
        auto reader = std::make_shared<PayloadReader>(field);
        codec = std::make_unique<IndexData>(reader);
    }
    codec->SetFieldDataMeta({1, 2, 3, 101});
    codec->set_index_meta({3, 101, 1000, 1});
    return codec->serialize_to_remote_file(std::move(encryption));
}

std::vector<uint8_t>
EncodeLargeDescriptor() {
    const auto original = Encode({1, 2, 3});
    auto buffer = std::shared_ptr<uint8_t[]>(new uint8_t[original.size()]);
    std::memcpy(buffer.get(), original.data(), original.size());
    auto reader = std::make_shared<BinlogReader>(buffer, original.size());
    ReadMediumType(reader);
    DescriptorEvent descriptor(reader);
    const auto old_offset = reader->Tell();
    EventHeader event(reader);
    descriptor.event_data.extras["padding"] = std::string(64 * 1024, 'x');
    auto result = descriptor.Serialize();
    const auto new_offset = result.size();
    result.insert(result.end(), original.begin() + old_offset, original.end());
    if (event.next_position_ != 0)
        event.next_position_ += static_cast<int32_t>(new_offset - old_offset);
    const auto event_header = event.Serialize();
    std::copy(
        event_header.begin(), event_header.end(), result.begin() + new_offset);
    return result;
}

class LegacyIndexFileIOTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        old_slots_ = budget_.CapacitySlots();
        old_threads_ = GetAsyncLoadThreadPoolSize();
        budget_.SetCapacitySlots(1);
        SetAsyncLoadThreadPoolSize(1);
    }
    void
    TearDown() override {
        budget_.SetCapacitySlots(1);
        const bool acquired =
            budget_.TryAcquire({1, 1}, LoadSchedulingPriority::High);
        EXPECT_TRUE(acquired);
        if (acquired) {
            budget_.Release({1, 1});
        }
        budget_.SetCapacitySlots(old_slots_);
        SetAsyncLoadThreadPoolSize(old_threads_);
    }
    void
    ExpectReserved() {
        const bool acquired =
            budget_.TryAcquire({1, 1}, LoadSchedulingPriority::High);
        if (acquired) {
            budget_.Release({1, 1});
        }
        EXPECT_FALSE(acquired);
    }
    template <typename T>
    T
    Run(folly::coro::Task<T> task,
        proto::common::LoadPriority priority = kPriority) {
        return folly::coro::blockingWait(folly::coro::co_withExecutor(
            ResolveLoadExecutor({}, priority), std::move(task)));
    }
    std::shared_ptr<RemoteInputStream>
    Open(std::vector<uint8_t> content) {
        file_ = std::make_shared<test::ControlledDirectReadFile>(
            std::move(content));
        std::shared_ptr<arrow::io::RandomAccessFile> arrow_file = file_;
        return std::make_shared<RemoteInputStream>(std::move(arrow_file));
    }
    std::vector<uint8_t>
    Read(RemoteInputStream& input, const LegacyIndexFileInfo& info) {
        std::vector<uint8_t> output(info.payload_bytes);
        const EntryTarget consumer =
            MemoryEntryTarget{nullptr, output.data(), output.size()};
        Run(StreamLegacyIndexFileAsync(input, info, consumer, kPriority));
        return output;
    }
    LoadAdmissionController& budget_ = LoadAdmissionController::GetInstance();
    test::ScopedLoadTransientBudget bytes_guard_{1024 * 1024};
    size_t old_slots_{};
    int old_threads_{};
    std::shared_ptr<test::ControlledDirectReadFile> file_;
};

TEST_F(LegacyIndexFileIOTest, RawRangesAndEmptyPayload) {
    for (const size_t size : {size_t{0}, DefaultStreamSliceSize() * 2 + 19}) {
        std::vector<uint8_t> payload(size);
        std::iota(payload.begin(), payload.end(), uint8_t{0});
        auto input = Open(Encode(payload));
        auto info = Run(InspectLegacyIndexFileAsync(*input, kPriority));
        ASSERT_TRUE(info.raw_payload);
        ASSERT_EQ(info.payload_bytes, size);
        file_->ResetCounters();
        EXPECT_EQ(Read(*input, info), payload);
        for (const auto& call : file_->DirectReadCalls()) {
            EXPECT_LE(call.nbytes, DefaultStreamSliceSize());
        }
        EXPECT_EQ(file_->DirectReadCalls().size(), size == 0 ? 0 : 3);
        EXPECT_LE(file_->PeakInflight(), 1);
        EXPECT_EQ(file_->ReadAtCalls(), 0);
        EXPECT_EQ(file_->AsyncReadCalls(), 0);
    }
}

TEST_F(LegacyIndexFileIOTest, PrefixReadsOnlyRequestedRawRange) {
    std::vector<uint8_t> payload(1024 * 1024, 42);
    auto input = Open(Encode(payload));
    const auto info = Run(InspectLegacyIndexFileAsync(*input, kPriority));
    file_->ResetCounters();
    EXPECT_EQ(Run(ReadLegacyIndexPrefixAsync(*input, info, 4, kPriority)),
              std::vector<uint8_t>(4, 42));
    const auto calls = file_->DirectReadCalls();
    ASSERT_EQ(calls.size(), 1);
    EXPECT_EQ(calls.front().nbytes, 4);
    EXPECT_EQ(file_->ReadAtCalls(), 0);
}

TEST_F(LegacyIndexFileIOTest, SourceStreamsIntoCallerMemoryWithoutStaging) {
    test::TmpPath directory;
    auto manager =
        std::make_shared<LocalChunkManager>(directory.get().string());
    const std::vector<uint8_t> payload{0, 127, 128, 255, 0, 42};
    for (const auto type : {DataType::NONE, DataType::INT8, DataType::STRING}) {
        const auto path = (directory.get() / "memory_entry").string();
        auto encoded = Encode(payload, type);
        manager->Write(path, encoded.data(), encoded.size());
        FileManagerContext context(
            {1, 2, 3, 101}, {3, 101, 1000, 1}, manager, {});
        for (bool async : {false, true}) {
            V1RemoteSource source(context, {path});
            EXPECT_EQ(
                Run(source.ReadEntryPrefixAsync("memory_entry", 4, async)),
                (std::vector<uint8_t>{0, 127, 128, 255}));
            EXPECT_EQ(
                Run(source.ReadEntryPrefixAsync("memory_entry", 99, async)),
                payload);
            ASSERT_EQ(Run(source.EntrySizeAsync("memory_entry", async)),
                      payload.size());
            auto output =
                std::make_shared<std::vector<uint8_t>>(payload.size() + 2, 99);
            Run(source.ReadEntryToMemoryAsync(
                "memory_entry",
                MemoryEntryTarget{output, output->data() + 1, payload.size()},
                async));
            EXPECT_EQ(
                std::vector<uint8_t>(output->begin() + 1, output->end() - 1),
                payload);
            EXPECT_EQ(output->front(), 99);
            EXPECT_EQ(output->back(), 99);
            for (size_t size : {payload.size() - 1, payload.size() + 1}) {
                EXPECT_THROW(
                    Run(source.ReadEntryToMemoryAsync(
                        "memory_entry",
                        MemoryEntryTarget{output, output->data(), size},
                        async)),
                    SegcoreError);
            }
            folly::CancellationSource cancel;
            cancel.requestCancellation();
            EXPECT_THROW(
                Run(folly::coro::co_withCancellation(
                    cancel.getToken(),
                    source.ReadEntryPrefixAsync("memory_entry", 4, async))),
                SegcoreError);
            EXPECT_THROW(Run(folly::coro::co_withCancellation(
                             cancel.getToken(),
                             source.ReadEntryToMemoryAsync(
                                 "memory_entry",
                                 MemoryEntryTarget{
                                     output, output->data(), payload.size()},
                                 async))),
                         SegcoreError);
        }
    }
}

TEST_F(LegacyIndexFileIOTest, SourceAssemblesSlicesIntoCallerMemory) {
    test::TmpPath directory;
    auto manager =
        std::make_shared<LocalChunkManager>(directory.get().string());
    std::vector<std::string> paths;
    std::vector<uint8_t> expected;
    for (int i = 0; i < 3; ++i) {
        const auto path =
            (directory.get() / ("engine_" + std::to_string(i))).string();
        const std::vector<uint8_t> payload(17 + i, static_cast<uint8_t>(i + 1));
        auto encoded =
            Encode(payload, i == 1 ? DataType::INT8 : DataType::NONE);
        manager->Write(path, encoded.data(), encoded.size());
        paths.insert(paths.begin(), path);
        expected.insert(expected.end(), payload.begin(), payload.end());
    }
    const auto metadata =
        Config{{META,
                Config::array({Config{{NAME, "engine"},
                                      {SLICE_NUM, paths.size()},
                                      {TOTAL_LEN, expected.size()}}})}}
            .dump();
    auto encoded_meta =
        Encode(std::vector<uint8_t>(metadata.begin(), metadata.end()));
    const auto meta_path = (directory.get() / INDEX_FILE_SLICE_META).string();
    manager->Write(meta_path, encoded_meta.data(), encoded_meta.size());
    paths.push_back(meta_path);
    FileManagerContext context({1, 2, 3, 101}, {3, 101, 1000, 1}, manager, {});
    for (bool async : {false, true}) {
        V1RemoteSource source(context, paths);
        for (const size_t count :
             {size_t{0}, size_t{4}, size_t{18}, expected.size() + 1}) {
            const auto end =
                expected.begin() + std::min(count, expected.size());
            EXPECT_EQ(Run(source.ReadEntryPrefixAsync("engine", count, async)),
                      std::vector<uint8_t>(expected.begin(), end));
        }
        ASSERT_EQ(Run(source.EntrySizeAsync("engine", async)), expected.size());
        auto output = std::make_shared<std::vector<uint8_t>>(expected.size());
        Run(source.ReadEntryToMemoryAsync(
            "engine",
            MemoryEntryTarget{output, output->data(), output->size()},
            async));
        EXPECT_EQ(*output, expected);
    }
}

TEST_F(LegacyIndexFileIOTest, ParquetInt8AndOldString) {
    for (const auto& payload :
         std::vector<std::vector<uint8_t>>{{}, {0, 127, 128, 255, 0, 42}}) {
        for (const auto type : {DataType::INT8, DataType::STRING}) {
            auto input = Open(Encode(payload, type));
            auto info = Run(InspectLegacyIndexFileAsync(*input, kPriority));
            ASSERT_FALSE(info.raw_payload);
            EXPECT_GE(info.max_transient_bytes,
                      info.file_bytes + info.payload_bytes);
            EXPECT_EQ(Read(*input, info), payload);
        }
    }
}

TEST_F(LegacyIndexFileIOTest,
       SyncDownloadValidatesRawEncodedAndEncryptedFiles) {
    test::TmpPath directory;
    LocalChunkManager manager(directory.get().string());
    const auto path = (directory.get() / "legacy").string();
    auto& plugins = PluginLoader::GetInstance();
    plugins.registerPluginForTest(
        std::make_shared<test::CollectionBoundPlannerCipherPlugin>(1));
    auto cleanup = folly::makeGuard(
        [&] { plugins.unregisterPluginForTest("CipherPlugin"); });
    auto encryption = std::make_shared<CPluginContext>();
    encryption->collection_id = 1;
    encryption->ez_id = 2;
    for (bool encrypted : {false, true}) {
        for (auto type : {DataType::NONE, DataType::INT8, DataType::STRING}) {
            for (const auto& payload : std::vector<std::vector<uint8_t>>{
                     {}, {0, 127, 128, 255, 42}}) {
                auto encoded =
                    Encode(payload, type, encrypted ? encryption : nullptr);
                manager.Write(path, encoded.data(), encoded.size());
                auto codec = ReadLegacyIndexFile(manager, path, kPriority);
                ASSERT_EQ(codec->PayloadSize(), payload.size());
                auto input = Open(encoded);
                auto info = Run(InspectLegacyIndexFileAsync(*input, kPriority));
                EXPECT_EQ(
                    Run(ReadLegacyIndexPrefixAsync(*input, info, 4, kPriority)),
                    std::vector<uint8_t>(
                        payload.begin(),
                        payload.begin() + std::min(size_t{4}, payload.size())));
                if (!payload.empty())
                    EXPECT_EQ(std::vector<uint8_t>(
                                  codec->PayloadData(),
                                  codec->PayloadData() + codec->PayloadSize()),
                              payload);
                for (const size_t truncated :
                     {size_t{0}, size_t{20}, encoded.size() - 1}) {
                    manager.Write(path, encoded.data(), truncated);
                    try {
                        ReadLegacyIndexFile(manager, path, kPriority);
                        FAIL() << "expected truncated envelope to fail";
                    } catch (const SegcoreError& error) {
                        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
                    }
                }
                encoded[0] ^= 1;
                manager.Write(path, encoded.data(), encoded.size());
                try {
                    ReadLegacyIndexFile(manager, path, kPriority);
                    FAIL() << "expected invalid magic to fail";
                } catch (const SegcoreError& error) {
                    EXPECT_EQ(error.get_error_code(), DataFormatBroken);
                }
            }
        }
    }
}

TEST_F(LegacyIndexFileIOTest, AsyncBatchDeduplicatesWithOneAdmissionSlot) {
    test::TmpPath directory;
    auto manager =
        std::make_shared<LocalChunkManager>(directory.get().string());
    std::vector<std::string> paths;
    for (size_t i = 0; i < 3; ++i) {
        paths.push_back((directory.get() / std::to_string(i)).string());
        auto bytes = Encode(std::vector<uint8_t>(i + 1, 42));
        manager->Write(paths.back(), bytes.data(), bytes.size());
    }
    paths.push_back(paths.front());
    auto infos =
        Run(InspectLegacyIndexFilesAsync(paths, manager, {}, kPriority));
    ASSERT_EQ(infos->size(), 3);
    for (size_t i = 0; i < 3; ++i)
        EXPECT_EQ(infos->at(paths[i]).payload_bytes, i + 1);
    paths.clear();
    EXPECT_TRUE(Run(InspectLegacyIndexFilesAsync(paths, manager, {}, kPriority))
                    ->empty());
}

TEST_F(LegacyIndexFileIOTest, SyncDownloadRejectsShortReads) {
    class ShortReadManager : public LocalChunkManager {
     public:
        using LocalChunkManager::LocalChunkManager;
        uint64_t
        Read(const std::string& path, void* data, uint64_t bytes) override {
            return LocalChunkManager::Read(path, 0, data, bytes - 1);
        }
    };
    test::TmpPath directory;
    ShortReadManager manager(directory.get().string());
    const auto path = (directory.get() / "legacy").string();
    auto bytes = Encode({1, 2, 3});
    manager.Write(path, bytes.data(), bytes.size());
    try {
        ReadLegacyIndexFile(manager, path, kPriority);
        FAIL() << "expected short read to fail";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
}

TEST_F(LegacyIndexFileIOTest, PayloadAdmissionRemainsCancellable) {
    auto input = Open(Encode({1, 2, 3}));
    const auto info = Run(InspectLegacyIndexFileAsync(*input, kPriority));
    file_->ResetCounters();
    std::vector<uint8_t> output(info.payload_bytes);
    const EntryTarget target =
        MemoryEntryTarget{nullptr, output.data(), output.size()};
    auto lease = Run([&]() -> folly::coro::Task<LoadAdmissionLease> {
        co_return co_await budget_.AcquireAsync({1, 1},
                                                LoadSchedulingPriority::High);
    }());
    folly::CancellationSource cancel;
    auto task = std::async(std::launch::async, [&] {
        return Run(StreamLegacyIndexFileAsync(
            *input, info, target, kPriority, cancel.getToken()));
    });
    EXPECT_EQ(task.wait_for(std::chrono::milliseconds(30)),
              std::future_status::timeout);
    cancel.requestCancellation();
    EXPECT_THROW(task.get(), SegcoreError);
    EXPECT_TRUE(file_->DirectReadCalls().empty());
}

TEST_F(LegacyIndexFileIOTest, SmallMetadataUsesSlotWithoutChargingBytes) {
    auto lease = Run([&]() -> folly::coro::Task<LoadAdmissionLease> {
        co_return co_await budget_.AcquireAsync({budget_.CapacityBytes(), 0},
                                                LoadSchedulingPriority::High);
    }());
    auto input = Open(Encode({1, 2, 3}));
    const auto info = Run(InspectLegacyIndexFileAsync(*input, kPriority));
    EXPECT_EQ(info.payload_bytes, 3);
}

TEST_F(LegacyIndexFileIOTest, MetadataSlotWaitCancelsBeforeReading) {
    auto lease = Run(AcquireMetadataLoadSlotAsync(kPriority));
    auto input = Open(Encode({1, 2, 3}));
    folly::CancellationSource cancel;
    auto pending = std::async(std::launch::async, [&] {
        return Run(
            InspectLegacyIndexFileAsync(*input, kPriority, cancel.getToken()));
    });
    auto cleanup = folly::makeGuard([&] {
        cancel.requestCancellation();
        lease.Release();
        if (pending.valid())
            pending.wait();
    });
    EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(30)),
              std::future_status::timeout);
    EXPECT_TRUE(file_->DirectReadCalls().empty());
    cancel.requestCancellation();
    try {
        pending.get();
        FAIL() << "expected cancelled metadata admission";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), FollyCancel);
    }
    EXPECT_TRUE(file_->DirectReadCalls().empty());
    lease.Release();
    EXPECT_EQ(Run(InspectLegacyIndexFileAsync(*input, kPriority)).payload_bytes,
              3);
}

TEST_F(LegacyIndexFileIOTest, StreamingOpenWaitHonorsExplicitCancellation) {
    auto input = Open(Encode({1, 2, 3}));
    const auto info = Run(InspectLegacyIndexFileAsync(*input, kPriority));
    for (const size_t count : {1, 2}) {
        std::vector<LegacyIndexFile> files(count, {"unused", info});
        std::vector<uint8_t> data(count * info.payload_bytes);
        const EntryTarget target =
            MemoryEntryTarget{nullptr, data.data(), data.size()};
        auto lease = Run(AcquireMetadataLoadSlotAsync(kPriority));
        folly::CancellationSource cancel;
        auto pending = std::async(std::launch::async, [&] {
            Run(StreamLegacyIndexFilesAsync(
                files, nullptr, nullptr, target, kPriority, cancel.getToken()));
        });
        auto cleanup = folly::makeGuard([&] {
            cancel.requestCancellation();
            lease.Release();
            if (pending.valid())
                pending.wait();
        });
        EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(30)),
                  std::future_status::timeout);
        cancel.requestCancellation();
        ASSERT_EQ(pending.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        try {
            pending.get();
            FAIL() << "expected cancellation while waiting to open";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FollyCancel);
        }
    }
}

TEST_F(LegacyIndexFileIOTest, PathInspectionPreservesParentCancellation) {
    auto lease = Run(AcquireMetadataLoadSlotAsync(kPriority));
    folly::CancellationSource cancel;
    const std::string path = "unused";
    const ChunkManagerPtr manager;
    const milvus_storage::ArrowFileSystemPtr fs;
    const std::shared_ptr<const LegacyIndexFileInfos> infos;
    auto pending = std::async(std::launch::async, [&] {
        return Run(folly::coro::co_withCancellation(
            cancel.getToken(),
            InspectLegacyIndexFileAsync(path, manager, fs, infos, kPriority)));
    });
    auto cleanup = folly::makeGuard([&] {
        cancel.requestCancellation();
        lease.Release();
        if (pending.valid())
            pending.wait();
    });
    EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(30)),
              std::future_status::timeout);
    cancel.requestCancellation();
    ASSERT_EQ(pending.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    try {
        pending.get();
        FAIL() << "expected inherited cancellation while waiting to inspect";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), FollyCancel);
    }
}

TEST_F(LegacyIndexFileIOTest, AwaitableSyncMetadataInheritsCancellation) {
    test::TmpPath directory;
    auto manager =
        std::make_shared<LocalChunkManager>(directory.get().string());
    const auto path = (directory.get() / "legacy").string();
    auto encoded = EncodeLargeDescriptor();
    manager->Write(path, encoded.data(), encoded.size());
    FileManagerContext context({1, 2, 3, 101}, {3, 101, 1000, 1}, manager, {});
    V1RemoteSource source(context, {path});
    for (int operation : {0, 1, 2}) {
        SCOPED_TRACE(operation);
        auto held = Run([&]() -> folly::coro::Task<LoadAdmissionLease> {
            co_return co_await budget_.AcquireAsync(
                {budget_.CapacityBytes(), 0}, LoadSchedulingPriority::High);
        }());
        folly::CancellationSource cancel;
        std::promise<void> entered;
        auto read = [&]() -> folly::coro::Task<void> {
            entered.set_value();
            if (operation == 0) {
                co_await ReadLegacyIndexFileAsync(*manager, path, kPriority);
            } else if (operation == 1) {
                co_await InspectLegacyIndexFileSyncAsync(
                    manager, {}, path, kPriority);
            } else {
                co_await source.EntrySizeAsync("legacy", false);
            }
        };
        auto load = std::async(std::launch::async, [&] {
            Run(folly::coro::co_withCancellation(cancel.getToken(), read()));
        });
        auto cleanup = folly::makeGuard([&] {
            cancel.requestCancellation();
            held.Release();
            if (load.valid())
                load.wait();
        });
        ASSERT_EQ(entered.get_future().wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        EXPECT_EQ(load.wait_for(std::chrono::milliseconds(30)),
                  std::future_status::timeout);
        cancel.requestCancellation();
        const auto status = load.wait_for(std::chrono::seconds(2));
        held.Release();
        EXPECT_EQ(status, std::future_status::ready);
        try {
            load.get();
            FAIL() << "expected cancelled descriptor admission";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FollyCancel);
        }
    }
}

TEST_F(LegacyIndexFileIOTest, LargeDescriptorWaitIsCancellable) {
    auto lease = Run([&]() -> folly::coro::Task<LoadAdmissionLease> {
        co_return co_await budget_.AcquireAsync({budget_.CapacityBytes(), 0},
                                                LoadSchedulingPriority::High);
    }());
    auto input = Open(EncodeLargeDescriptor());
    folly::CancellationSource cancel;
    auto task = std::async(std::launch::async, [&] {
        return Run(
            InspectLegacyIndexFileAsync(*input, kPriority, cancel.getToken()));
    });
    auto cleanup = folly::makeGuard([&] {
        cancel.requestCancellation();
        lease.Release();
        if (task.valid())
            task.wait();
    });
    ASSERT_TRUE(file_->WaitForCallCount(1));
    EXPECT_EQ(task.wait_for(std::chrono::milliseconds(30)),
              std::future_status::timeout);
    cancel.requestCancellation();
    EXPECT_THROW(task.get(), SegcoreError);
    cleanup.dismiss();
    EXPECT_EQ(file_->DirectReadCalls().size(), 1);
    lease.Release();
    EXPECT_EQ(Run(InspectLegacyIndexFileAsync(*input, kPriority)).payload_bytes,
              3);
}

TEST_F(LegacyIndexFileIOTest, LargeDescriptorCancellationDrainsRead) {
    auto input = Open(EncodeLargeDescriptor());
    file_->SetAutoComplete(false);
    folly::CancellationSource cancel;
    auto task = std::async(std::launch::async, [&] {
        return Run(
            InspectLegacyIndexFileAsync(*input, kPriority, cancel.getToken()));
    });
    auto cleanup = folly::makeGuard([&] {
        cancel.requestCancellation();
        file_->SetAutoComplete(true);
        for (size_t i = 0; i < file_->DirectReadCalls().size(); ++i)
            file_->Complete(i);
        if (task.valid())
            task.wait();
    });
    ASSERT_TRUE(file_->WaitForCallCount(1));
    file_->Complete(0);
    ASSERT_TRUE(file_->WaitForCallCount(2));
    ExpectReserved();
    cancel.requestCancellation();
    EXPECT_EQ(task.wait_for(std::chrono::milliseconds(30)),
              std::future_status::timeout);
    file_->Complete(1);
    EXPECT_THROW(task.get(), SegcoreError);
}

TEST_F(LegacyIndexFileIOTest, LargeDescriptorParseFailureReleasesAdmission) {
    auto encoded = EncodeLargeDescriptor();
    EventHeader header;
    const auto json_offset = sizeof(MAGIC_NUM) + GetEventHeaderSize(header) +
                             GetEventFixPartSize(EventType::DescriptorEvent) +
                             static_cast<size_t>(EventType::EventTypeEnd) +
                             sizeof(int32_t);
    encoded[json_offset] = '!';
    auto input = Open(std::move(encoded));
    try {
        Run(InspectLegacyIndexFileAsync(*input, kPriority));
        FAIL() << "expected malformed descriptor JSON";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
    // TearDown also verifies that no admission lease remains held.
}

TEST_F(LegacyIndexFileIOTest, CancellationDrainsIssuedRead) {
    auto input = Open(Encode({1, 2, 3}));
    auto info = Run(InspectLegacyIndexFileAsync(*input, kPriority));
    file_->ResetCounters();
    file_->SetAutoComplete(false);
    folly::CancellationSource cancel;
    std::vector<uint8_t> output(3, 255);
    const EntryTarget consumer =
        MemoryEntryTarget{nullptr, output.data(), output.size()};
    auto load = std::async(std::launch::async, [&] {
        Run(StreamLegacyIndexFileAsync(
            *input, info, consumer, kPriority, cancel.getToken()));
    });
    auto cleanup = folly::makeGuard([&] {
        if (file_->WaitForCallCount(1)) {
            file_->Complete(0);
        }
        load.wait();
    });
    ASSERT_TRUE(file_->WaitForCallCount(1));
    cancel.requestCancellation();
    EXPECT_EQ(load.wait_for(std::chrono::milliseconds(30)),
              std::future_status::timeout);
    ExpectReserved();
    file_->Complete(0);
    EXPECT_THROW(load.get(), SegcoreError);
    EXPECT_EQ(output, std::vector<uint8_t>(3, 255));
    cleanup.dismiss();
}

TEST_F(LegacyIndexFileIOTest, ReadAndTargetFailuresReleaseAdmission) {
    auto input = Open(Encode({1, 2, 3}));
    auto info = Run(InspectLegacyIndexFileAsync(*input, kPriority));
    file_->SetNextCompletion(arrow::Status::IOError("injected prefix failure"));
    EXPECT_THROW(Run(ReadLegacyIndexPrefixAsync(*input, info, 2, kPriority)),
                 SegcoreError);
    file_->SetNextCompletion(arrow::Status::IOError("injected read failure"));
    EXPECT_THROW(Read(*input, info), SegcoreError);
    std::vector<uint8_t> output(2);
    const EntryTarget fail =
        MemoryEntryTarget{nullptr, output.data(), output.size()};
    try {
        Run(StreamLegacyIndexFileAsync(*input, info, fail, kPriority));
        FAIL() << "expected target overflow";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), UnexpectedError);
    }
}

TEST_F(LegacyIndexFileIOTest, EncodedEventLengthValidatedBeforeDecoding) {
    const std::vector<uint8_t> payload(1024, 42);
    auto& plugins = PluginLoader::GetInstance();
    plugins.registerPluginForTest(
        std::make_shared<test::CollectionBoundPlannerCipherPlugin>(1));
    auto cleanup = folly::makeGuard(
        [&] { plugins.unregisterPluginForTest("CipherPlugin"); });
    auto encryption = std::make_shared<CPluginContext>();
    encryption->collection_id = 1;
    encryption->ez_id = 2;
    // The identity cipher lets us corrupt the decrypted event header directly.
    for (bool encrypted : {false, true}) {
        auto encoded =
            Encode(payload, DataType::INT8, encrypted ? encryption : nullptr);
        auto input = Open(encoded);
        const auto info = Run(InspectLegacyIndexFileAsync(*input, kPriority));
        EXPECT_EQ(Read(*input, info), payload);
        const int32_t invalid_length = -1;
        std::memcpy(encoded.data() + info.payload_offset + sizeof(Timestamp) +
                        sizeof(EventType),
                    &invalid_length,
                    sizeof(invalid_length));
        input = Open(std::move(encoded));
        EXPECT_THROW(Read(*input, info), SegcoreError);
    }
}

TEST_F(LegacyIndexFileIOTest, RejectMalformedDescriptorAndRawEvent) {
    auto encoded = Encode({1, 2, 3});
    for (const size_t size : {size_t{0}, size_t{20}}) {
        auto input =
            Open(std::vector<uint8_t>(encoded.begin(), encoded.begin() + size));
        EXPECT_THROW(Run(InspectLegacyIndexFileAsync(*input, kPriority)),
                     SegcoreError);
    }
    auto input = Open(encoded);
    const auto info = Run(InspectLegacyIndexFileAsync(*input, kPriority));
    // Corrupt the raw event length, keeping descriptor metadata intact.
    EventHeader header;
    const size_t event_offset = info.payload_offset -
                                GetEventHeaderSize(header) -
                                2 * sizeof(Timestamp);
    const int32_t invalid_length = -1;
    std::memcpy(
        encoded.data() + event_offset + sizeof(Timestamp) + sizeof(EventType),
        &invalid_length,
        sizeof(invalid_length));
    input = Open(std::move(encoded));
    EXPECT_THROW(Run(InspectLegacyIndexFileAsync(*input, kPriority)),
                 SegcoreError);
}

TEST_F(LegacyIndexFileIOTest,
       UnalignedConcatenationUsesExplicitBufferedTarget) {
    test::TmpPath directory;
    const auto previous_mode = FileWriter::GetMode();
    FileWriter::Configure(FileWriter::WriteMode::DIRECT,
                          FileWriter::GetBufferSize());
    LocalFileIOPool::GetInstance().Configure(1);
    auto restore = folly::makeGuard([&] {
        LocalFileIOPool::GetInstance().Configure(0);
        FileWriter::Configure(previous_mode, FileWriter::GetBufferSize());
    });
    auto manager =
        std::make_shared<LocalChunkManager>(directory.get().string());
    const std::vector<std::vector<uint8_t>> payloads{{1, 2, 3},
                                                     {4, 5, 6, 7, 8}};
    std::vector<LegacyIndexFile> files;
    for (size_t i = 0; i < payloads.size(); ++i) {
        const auto path = (directory.get() / std::to_string(i)).string();
        auto encoded = Encode(payloads[i]);
        manager->Write(path, encoded.data(), encoded.size());
        auto source = Run(OpenLegacyIndexInputAsync(manager, {}, path));
        files.push_back(
            {path, Run(InspectLegacyIndexFileAsync(*source, kPriority))});
    }
    auto file =
        std::make_shared<IndexFileTarget>((directory.get() / "joined").string(),
                                          8,
                                          true,
                                          FileWriter::WriteMode::BUFFERED);
    const EntryTarget target = FileEntryTarget{file, 0, 8};
    // LOW uses the global DIRECT policy without the explicit target override.
    Run(ReadLegacyIndexFilesAsync(
        files, manager, {}, target, proto::common::LoadPriority::LOW));
    std::vector<uint8_t> actual(8);
    ASSERT_EQ(manager->Size(file->path), actual.size());
    manager->Read(file->path, actual.data(), actual.size());
    EXPECT_EQ(actual, (std::vector<uint8_t>{1, 2, 3, 4, 5, 6, 7, 8}));
    EXPECT_FALSE(file->Committed());
    Run(RunLocalFileIOAsync([&] { file->Cleanup(); }, kPriority));
    EXPECT_FALSE(std::filesystem::exists(file->path));
}

class CheckingLocalChunkManager : public LocalChunkManager {
 public:
    using LocalChunkManager::LocalChunkManager;
    uint64_t
    Size(const std::string& path) override {
        EXPECT_TRUE(
            folly::getCurrentThreadName().value_or("").starts_with("SEGC_IO_"));
        return LocalChunkManager::Size(path);
    }
    uint64_t
    Read(const std::string& path,
         uint64_t offset,
         void* data,
         uint64_t bytes) override {
        EXPECT_TRUE(
            folly::getCurrentThreadName().value_or("").starts_with("SEGC_IO_"));
        return LocalChunkManager::Read(path, offset, data, bytes);
    }
};

TEST_F(LegacyIndexFileIOTest, LocalSizeAndReadsRunOnLocalFilePool) {
    LocalFileIOPool::GetInstance().Configure(1);
    auto restore =
        folly::makeGuard([] { LocalFileIOPool::GetInstance().Configure(0); });
    test::TmpPath directory;
    auto manager =
        std::make_shared<CheckingLocalChunkManager>(directory.get().string());
    const auto path = (directory.get() / "local").string();
    const std::vector<uint8_t> expected{3, 2, 1};
    auto encoded = Encode(expected);
    manager->Write(path, encoded.data(), encoded.size());
    auto input = Run(OpenLegacyIndexInputAsync(manager, {}, path));
    const auto info = Run(InspectLegacyIndexFileAsync(*input, kPriority));
    std::vector<uint8_t> output(expected.size());
    const EntryTarget target =
        MemoryEntryTarget{nullptr, output.data(), output.size()};
    Run(StreamLegacyIndexFileAsync(*input, info, target, kPriority));
    EXPECT_EQ(output, expected);
}
// Remote ChunkManagers implement only whole-object reads.
class WholeObjectChunkManager : public LocalChunkManager {
 public:
    using LocalChunkManager::LocalChunkManager;
    uint64_t
    Read(const std::string&, uint64_t, void*, uint64_t) override {
        ThrowInfo(NotImplemented, "Read with offset not implement");
    }
};

TEST_F(LegacyIndexFileIOTest, SyncInspectOpensObjectsLikeAsyncInspect) {
    test::TmpPath directory;
    auto manager =
        std::make_shared<WholeObjectChunkManager>(directory.get().string());
    const auto path = (directory.get() / "legacy").string();
    std::vector<uint8_t> payload(DefaultStreamSliceSize() + 7);
    std::iota(payload.begin(), payload.end(), uint8_t{0});
    auto encoded = Encode(payload);
    manager->Write(path, encoded.data(), encoded.size());
    auto local = std::make_shared<arrow::fs::LocalFileSystem>();
    for (const auto& fs : {milvus_storage::ArrowFileSystemPtr{},
                           milvus_storage::ArrowFileSystemPtr{local}}) {
        try {
            InspectLegacyIndexFile(manager, fs, path, kPriority);
            FAIL() << "expected the ChunkManager to serve ranges";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), NotImplemented);
        }
    }
    const milvus_storage::ArrowFileSystemPtr remote =
        std::make_shared<arrow::fs::SubTreeFileSystem>("", local);
    const auto info = InspectLegacyIndexFile(manager, remote, path, kPriority);
    auto input = Open(encoded);
    const auto expected = Run(InspectLegacyIndexFileAsync(*input, kPriority));
    EXPECT_EQ(info.file_bytes, expected.file_bytes);
    EXPECT_EQ(info.payload_bytes, expected.payload_bytes);
    EXPECT_EQ(info.payload_offset, expected.payload_offset);
    EXPECT_EQ(info.max_transient_bytes, expected.max_transient_bytes);
    EXPECT_EQ(info.raw_payload, expected.raw_payload);
    const auto missing = path + ".missing";
    std::optional<ErrorCode> async_code;
    try {
        Run(OpenLegacyIndexInputAsync(manager, remote, missing));
        FAIL() << "expected a missing object";
    } catch (const SegcoreError& error) {
        async_code = error.get_error_code();
    }
    try {
        InspectLegacyIndexFile(manager, remote, missing, kPriority);
        FAIL() << "expected a missing object";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), async_code);
    }
}

class FailingSizeFile : public test::AsyncTrackingRandomAccessFile {
 public:
    explicit FailingSizeFile(ErrorCode code)
        : AsyncTrackingRandomAccessFile({}), code_(code) {
    }
    arrow::Result<int64_t>
    GetSize() override {
        ThrowInfo(code_, "injected GetSize failure");
    }

 private:
    ErrorCode code_;
};

class SingleInputFileSystem : public arrow::fs::SubTreeFileSystem {
 public:
    explicit SingleInputFileSystem(
        std::shared_ptr<arrow::io::RandomAccessFile> input)
        : SubTreeFileSystem("", std::make_shared<arrow::fs::LocalFileSystem>()),
          input_(std::move(input)) {
    }
    arrow::Future<std::shared_ptr<arrow::io::RandomAccessFile>>
    OpenInputFileAsync(const std::string&) override {
        return arrow::Future<
            std::shared_ptr<arrow::io::RandomAccessFile>>::MakeFinished(input_);
    }

 private:
    std::shared_ptr<arrow::io::RandomAccessFile> input_;
};

TEST_F(LegacyIndexFileIOTest, GenericFilesystemSizeKeepsThrownErrorCode) {
    for (const auto code : {FileReadFailed, ConfigInvalid}) {
        auto fs = std::make_shared<SingleInputFileSystem>(
            std::make_shared<FailingSizeFile>(code));
        try {
            Run(OpenLegacyIndexInputAsync({}, fs, "legacy"));
            FAIL() << "expected GetSize failure";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), code);
        }
    }
}
}  // namespace
}  // namespace milvus::storage
