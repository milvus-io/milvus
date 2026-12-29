// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "storage/AsyncFileIO.h"
#include "storage/IoUringExecutor.h"
#include "storage/LoadScheduling.h"
#include "folly/io/async/EventBaseManager.h"
#include "common/ChunkWritePlan.h"
#include "common/ChunkTarget.h"
#include "storage/FileWriter.h"
#include "storage/IndexEntryTarget.h"
#include "storage/LocalFileIOPool.h"
#include "storage/storage_c.h"

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <limits>
#include <string>
#include <unistd.h>
#include <vector>

#include "folly/coro/Baton.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/Collect.h"
#include "folly/coro/WithCancellation.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/executors/ManualExecutor.h"
#ifdef __linux__
#include <liburing.h>
#include <linux/ioprio.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/syscall.h>
#endif
#include "gtest/gtest.h"

namespace milvus::storage {

class AsyncFileWriterTestAccessor {
 public:
    static AsyncFileIO::Backend
    Backend(const auto& writer) {
        return writer.file_.async_backend_;
    }

    static int&
    Descriptor(PositionedFileWriter& writer) {
        return writer.file_.fd_;
    }

    static auto
    WriteChunk(PositionedFileWriter& writer, const ChunkWritePlan& plan) {
        return MmapChunkTarget::WriteChunkAsync(writer, plan);
    }

    static auto
    Map(PositionedFileWriter& writer) {
        return writer.FinishAndMapAsync(false);
    }

    static auto
    Batch(PositionedFileWriter& writer) {
        return PositionedFileWriter::WriteBatch(writer);
    }

    static auto&
    Waits(PositionedFileWriter::WriteBatch& batch) {
        return batch.waits_;
    }

    static void
    SetWriteHook(auto& writer,
                 decltype(detail::FileHandle::write_hook_for_test_) hook) {
        writer.file_.write_hook_for_test_ = std::move(hook);
    }
};

class AsyncFileIOTestAccessor {
 public:
    static std::unique_ptr<AsyncFileIO>
    NativeBackend(int (*submit)(io_uring*) = nullptr,
                  int (*register_eventfd)(io_uring*, int) = nullptr) {
        return std::unique_ptr<AsyncFileIO>(
            new AsyncFileIO(true, submit, register_eventfd));
    }

    static std::unique_ptr<AsyncFileIO>
    PWriteBackend() {
        return std::unique_ptr<AsyncFileIO>(new AsyncFileIO(false));
    }
};

namespace {
using folly::coro::blockingWait;
using Mode = WriteMode;

class FileWriterAsyncTest : public testing::Test {
 protected:
    void
    SetUp() override {
        char path[] = "/tmp/milvus-uring-test-XXXXXX";
        const auto* created = mkdtemp(path);
        ASSERT_NE(created, nullptr);
        dir_ = created;
        AsyncFileIO::SetBackend(AsyncFileIO::Backend::IoUring);
        io::WriteRateLimiter::GetInstance().Configure(
            100000, 81920, 327680, -1, -1, -1);
    }
    void
    TearDown() override {
        AsyncFileIO::SetBackend(AsyncFileIO::Backend::Pool);
        LocalFileIOPool::GetInstance().Configure(0);
        io::WriteRateLimiter::GetInstance().Configure(
            100000, 81920, 327680, -1, -1, -1);
        std::filesystem::remove_all(dir_);
    }
    std::string
    Path(const std::string& name = "data") const {
        return (dir_ / name).string();
    }
    std::string
    Read(const std::string& name = "data") const {
        std::ifstream file(Path(name), std::ios::binary);
        return {std::istreambuf_iterator<char>(file), {}};
    }
    template <typename F>
    void
    ExpectCode(F&& operation, ErrorCode code) {
        try {
            operation();
            FAIL() << "expected SegcoreError";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), code);
        }
    }
    static std::promise<void>
    BlockFileWorker() {
        auto& pool = LocalFileIOPool::GetInstance();
        pool.Configure(1);
        std::promise<void> started, release;
        pool.GetExecutor()->add([&started, wait = release.get_future()] {
            started.set_value();
            wait.wait();
        });
        started.get_future().wait();
        return release;
    }

    std::filesystem::path dir_;
};

TEST_F(FileWriterAsyncTest, SequentialWritesKeepOffsetsAndTrimTail) {
    const std::string large(FileWriterConfig::Get().buffer_size * 2 + 9, 'x');
    for (auto backend :
         {AsyncFileIO::Backend::Pool, AsyncFileIO::Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        for (auto mode : {Mode::BUFFERED, Mode::DIRECT}) {
            auto writer = blockingWait(SequentialFileWriter::OpenAsync(
                Path(), {io::Priority::LOW, backend, mode}));
            blockingWait(writer->WriteAsync(nullptr, 0));
            writer->Write("head", 4);
            blockingWait(writer->WriteAsync(large.data(), large.size()));
            blockingWait(writer->WriteAsync("tail", 4));
            EXPECT_EQ(blockingWait(writer->FinishAsync()), large.size() + 8);
            EXPECT_EQ(writer->Finish(), large.size() + 8);
            EXPECT_EQ(Read(), "head" + large + "tail");
            EXPECT_THROW(blockingWait(writer->WriteAsync("z", 1)),
                         SegcoreError);
        }
    }
}

template <typename T>
concept CanAppend = requires(T& writer) {
                        writer.Write("x", 1);
                        writer.WriteAsync("x", 1);
                    };

template <typename T>
concept CanWriteAt = requires(T& writer) { writer.WriteAtAsync(0, "x", 1); };

template <typename T>
concept CanMap = requires(T& writer) { writer.FinishAndMapAsync(false); };

static_assert(CanAppend<SequentialFileWriter> &&
              !CanWriteAt<SequentialFileWriter>);
static_assert(!CanMap<PositionedFileWriter> && !CanMap<SequentialFileWriter>);
static_assert(CanWriteAt<PositionedFileWriter> &&
              !CanAppend<PositionedFileWriter>);

TEST_F(FileWriterAsyncTest, EmptyPositionedFileIsNotSequential) {
    const FileWriterOptions options{io::Priority::HIGH,
                                    AsyncFileIO::GetBackend()};
    auto positioned =
        blockingWait(PositionedFileWriter::OpenAsync(Path(), 0, options));
    blockingWait(positioned->WriteAtAsync(0, nullptr, 0));
    positioned->Finish();
    EXPECT_EQ(std::filesystem::file_size(Path()), 0);

    auto sequential = SequentialFileWriter::Open(Path("sequential"), options);
    EXPECT_EQ(blockingWait(sequential->FinishAsync()), 0);
}

TEST_F(FileWriterAsyncTest, NativeAppendBypassesBusyLocalWorker) {
    if (!AsyncFileIO::GetInstance(AsyncFileIO::Backend::IoUring).UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";
    auto release = BlockFileWorker();
    auto done = std::async(std::launch::async, [&] {
        auto writer = blockingWait(SequentialFileWriter::OpenAsync(
            Path(),
            {.priority = io::Priority::HIGH,
             .backend = AsyncFileIO::GetBackend(),
             .fdatasync_on_finish = true}));
        EXPECT_EQ(AsyncFileWriterTestAccessor::Backend(*writer),
                  AsyncFileIO::Backend::IoUring);
        AsyncFileIO::SetBackend(AsyncFileIO::Backend::Pool);
        const std::string data(FileWriterConfig::Get().buffer_size + 1, 'x');
        blockingWait(writer->WriteAsync(data.data(), data.size()));
        blockingWait(writer->FinishAsync());
        EXPECT_EQ(Read(), data);
    });
    EXPECT_EQ(done.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    release.set_value();
    done.get();
}

TEST_F(FileWriterAsyncTest, CancelledAppendDrainsBeforeDiscardingTail) {
    auto writer = blockingWait(SequentialFileWriter::OpenAsync(
        Path(), {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::DIRECT}));
    folly::CancellationSource cancel;
    AsyncFileWriterTestAccessor::SetWriteHook(
        *writer,
        [&](int, const void* data, size_t size, size_t offset)
            -> folly::coro::Task<int> {
            cancel.requestCancellation();
            EXPECT_FALSE((co_await folly::coro::co_current_cancellation_token)
                             .canBeCancelled());
            EXPECT_EQ(offset, 0);
            EXPECT_EQ(size, FileWriterConfig::Get().buffer_size);
            EXPECT_EQ(static_cast<const char*>(data)[0], 'a');
            co_return size;
        });
    writer->Write("a", 1);
    const std::string data(FileWriterConfig::Get().buffer_size, 'b');
    ExpectCode(
        [&] {
            blockingWait(folly::coro::co_withCancellation(
                cancel.getToken(),
                writer->WriteAsync(data.data(), data.size())));
        },
        ErrorCode::FollyCancel);
    EXPECT_THROW(writer->Write("c", 1), SegcoreError);
    EXPECT_THROW(writer->Finish(), SegcoreError);
}

TEST_F(FileWriterAsyncTest, ChunkMapsOriginalFileAfterRename) {
    for (auto backend :
         {AsyncFileIO::Backend::Pool, AsyncFileIO::Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        auto target = blockingWait(MmapChunkTarget::CreateAsync(
            Path(),
            false,
            4097,
            io::Priority::HIGH,
            MmapChunkWritebackMode::FdatasyncOnFinish,
            {}));
        std::filesystem::rename(Path(), Path("original"));
        std::ofstream(Path()) << "replacement";
        target->WriteView("abc", 3);
        auto* data = blockingWait(target->ReleaseAsync());
        ASSERT_EQ(std::filesystem::file_size(Path("original")), 4097);
        EXPECT_EQ(std::string(data, 3), "abc");
        EXPECT_EQ(data[4096], 0);
        EXPECT_EQ(Read(), "replacement");
        target->TransferOwnership();
        EXPECT_EQ(munmap(data, 4097), 0);
    }
}

TEST_F(FileWriterAsyncTest, CancelledOpenPreservesExistingFile) {
    for (auto backend :
         {AsyncFileIO::Backend::Pool, AsyncFileIO::Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        std::ofstream(Path()) << "original";
        folly::CancellationSource cancel;
        cancel.requestCancellation();
        ExpectCode(
            [&] {
                MmapChunkTarget target(Path(),
                                       false,
                                       4096,
                                       io::Priority::HIGH,
                                       MmapChunkWritebackMode::Disabled,
                                       {cancel.getToken(), {}});
            },
            ErrorCode::FollyCancel);
        EXPECT_EQ(Read(), "original");
        ExpectCode(
            [&] {
                blockingWait(MmapChunkTarget::CreateAsync(
                    Path(),
                    false,
                    4096,
                    io::Priority::HIGH,
                    MmapChunkWritebackMode::Disabled,
                    {cancel.getToken(), {}}));
            },
            ErrorCode::FollyCancel);
        EXPECT_EQ(Read(), "original");
    }
}

TEST_F(FileWriterAsyncTest, RejectsEmptyOrShortChunkBeforeMapping) {
    std::ofstream(Path()) << "original";
    ExpectCode(
        [&] { MmapChunkTarget target(Path(), false, 0, io::Priority::HIGH); },
        ErrorCode::MmapError);
    EXPECT_EQ(Read(), "original");

    auto writer = PositionedFileWriter::Open(
        Path(), 8192, {io::Priority::HIGH, AsyncFileIO::Backend::Pool});
    blockingWait(writer->WriteAtAsync(0, "x", 1));
    ExpectCode(
        [&] {
            auto* mapped =
                blockingWait(AsyncFileWriterTestAccessor::Map(*writer));
            munmap(mapped, 8192);
        },
        ErrorCode::MmapError);
    EXPECT_EQ(Read(), "x");
}

TEST_F(FileWriterAsyncTest, DirectChunkStripsAlignedPadding) {
    for (auto backend :
         {AsyncFileIO::Backend::Pool, AsyncFileIO::Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        std::string data(4097, 'z');
        auto writer = blockingWait(PositionedFileWriter::OpenAsync(
            Path(), data.size(), {io::Priority::LOW, backend, Mode::DIRECT}));
        blockingWait(writer->WriteAtAsync(0, data.data(), data.size()));
        auto* mapped = blockingWait(AsyncFileWriterTestAccessor::Map(*writer));
        EXPECT_EQ(Read(), data);
        EXPECT_EQ(mapped[4096], 'z');
        EXPECT_EQ(munmap(mapped, data.size()), 0);
    }
}

TEST_F(FileWriterAsyncTest, IndexFilesKeepBackendAndUrgentSequence) {
    const LocalFileWriteContext writes{{LoadSchedulingPriority::Urgent, 1},
                                       AsyncFileIO::Backend::Pool};
    AsyncFileIO::SetBackend(AsyncFileIO::Backend::IoUring);
    for (bool preopen : {true, false}) {
        SCOPED_TRACE(preopen);
        IndexFileTarget target(Path(), 4096, false, Mode::BUFFERED);
        if (preopen)
            target.Prepare(io::Priority::HIGH, writes);
        blockingWait(target.PrepareAsync(proto::common::HIGH, writes, {}));
        auto release = BlockFileWorker();
        std::promise<size_t> observed;
        ResolveLoadExecutor(LocalFileIOPool::GetInstance().GetExecutor(),
                            LoadSchedulingPriority::Urgent,
                            2)
            ->add([&] {
                observed.set_value(std::filesystem::file_size(Path()));
            });
        folly::ManualExecutor executor;
        auto task =
            folly::coro::co_withExecutor(&executor, target.FinishAsync({}))
                .start();
        executor.drain();
        EXPECT_FALSE(task.isReady());
        EXPECT_EQ(std::filesystem::file_size(Path()), 0);
        release.set_value();
        executor.waitFor(task);
        std::move(task).get();
        EXPECT_EQ(observed.get_future().get(), 4096);
    }
}

TEST_F(FileWriterAsyncTest, AsyncIndexPreservesUnwrittenTail) {
    for (auto backend :
         {AsyncFileIO::Backend::Pool, AsyncFileIO::Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        IndexFileTarget target(Path(), 4097, false, Mode::BUFFERED);
        blockingWait(
            target.PrepareAsync(proto::common::HIGH, {{}, backend}, {}));
        blockingWait(target.WriteAtAsync(0, "a", 1));
        blockingWait(target.FinishAsync({}));
        EXPECT_EQ(Read(), "a" + std::string(4096, '\0'));
    }
}

TEST_F(FileWriterAsyncTest,
       QueuedIndexFinishUsesPinnedPoolAndChecksCancellation) {
    LocalFileIOPool::GetInstance().Configure(1);
    IndexFileTarget target(Path(), 4096, false, Mode::BUFFERED);
    blockingWait(target.PrepareAsync(
        proto::common::HIGH, {{}, AsyncFileIO::Backend::Pool}, {}));

    auto release = BlockFileWorker();
    folly::CancellationSource cancel;
    folly::ManualExecutor executor;
    auto task = folly::coro::co_withExecutor(
                    &executor, target.FinishAsync(cancel.getToken()))
                    .start();
    executor.drain();
    EXPECT_FALSE(task.isReady());
    cancel.requestCancellation();
    release.set_value();
    executor.waitFor(task);
    ExpectCode([&] { std::move(task).get(); }, ErrorCode::FollyCancel);
    EXPECT_EQ(std::filesystem::file_size(Path()), 0);
}

TEST_F(FileWriterAsyncTest, CancelledChunkReleaseRemovesPartialFile) {
    for (auto backend :
         {AsyncFileIO::Backend::Pool, AsyncFileIO::Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        {
            folly::CancellationSource cancel;
            MmapChunkTarget target(
                Path(),
                false,
                4096,
                io::Priority::HIGH,
                MmapChunkWritebackMode::Disabled,
                ChunkWriteContext{cancel.getToken(), std::nullopt});
            target.WriteZeros(4096);
            cancel.requestCancellation();
            ExpectCode([&] { target.Release(); }, ErrorCode::FollyCancel);
        }
        EXPECT_FALSE(std::filesystem::exists(Path()));
    }
}

TEST_F(FileWriterAsyncTest, AsyncReleaseHonorsCallerCancellation) {
    for (const auto backend :
         {AsyncFileIO::Backend::Pool, AsyncFileIO::Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        {
            MmapChunkTarget target(Path(), false, 4096, io::Priority::HIGH);
            target.WriteZeros(4096);
            folly::CancellationSource cancel;
            cancel.requestCancellation();
            ExpectCode(
                [&] {
                    blockingWait(folly::coro::co_withCancellation(
                        cancel.getToken(), target.ReleaseAsync()));
                },
                ErrorCode::FollyCancel);
        }
        EXPECT_FALSE(std::filesystem::exists(Path()));
    }
}

TEST_F(FileWriterAsyncTest, BlockWritesRetainWaitBudget) {
    auto& limiter = io::WriteRateLimiter::GetInstance();
    for (const auto backend :
         {AsyncFileIO::Backend::Pool, AsyncFileIO::Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        auto writer = PositionedFileWriter::Open(
            Path(),
            2,
            {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::BUFFERED});
        auto batch = AsyncFileWriterTestAccessor::Batch(*writer);
        auto& waits = AsyncFileWriterTestAccessor::Waits(batch);
        waits.empty_loops = io::WriteRateLimiter::MAX_EMPTY_LOOPS;
        auto write = [&](size_t offset) {
            const uint8_t byte[] = {'x'};
            if (AsyncFileIO::GetInstance(backend).UsingIoUring())
                blockingWait(batch.WriteAtAsync(offset, byte, {}));
            else
                batch.WriteAtInline(offset, byte, {});
        };
        limiter.Configure(100000, 81920, 327680, -1, -1, -1);
        write(0);
        EXPECT_EQ(waits.empty_loops, io::WriteRateLimiter::MAX_EMPTY_LOOPS);
        // The next miss on an empty bucket must advance and reset the budget.
        limiter.Configure(1000000, 4096, 4096, 1, 1, 1);
        write(1);
        EXPECT_EQ(waits.empty_loops, 0);
        writer->Finish();
        EXPECT_EQ(Read(), "xx");
    }
}

TEST_F(FileWriterAsyncTest, RejectsIncompleteChunkBeforeWriting) {
    ChunkWritePlan plan;
    plan.AppendView("a", 1);
    auto writer = PositionedFileWriter::Open(
        Path(),
        4096,
        {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::BUFFERED});
    EXPECT_ANY_THROW(
        blockingWait(AsyncFileWriterTestAccessor::WriteChunk(*writer, plan)));
    EXPECT_EQ(std::filesystem::file_size(Path()), 0);
}

TEST_F(FileWriterAsyncTest, ChunkPlanBorrowsEligibleBlocks) {
    if (!AsyncFileIO::GetInstance(AsyncFileIO::Backend::IoUring)
             .UsingIoUring()) {
        GTEST_SKIP() << "io_uring unavailable";
    }
    constexpr size_t block = ChunkWritePlan::kBlockBytes;
    std::unique_ptr<char, decltype(&std::free)> source(
        static_cast<char*>(
            std::aligned_alloc(FileWriterConfig::ALIGNMENT_BYTES, 3 * block)),
        std::free);
    ASSERT_NE(source, nullptr);
    std::memset(source.get(), 'x', 3 * block);
    ChunkWritePlan plan;
    plan.AppendView(source.get(), block);
    plan.AppendZeros(block);
    plan.AppendView(source.get() + 1, 2 * block);
    plan.AppendView("h", 1);
    plan.AppendView(source.get(), block - 1);
    for (auto mode : {Mode::BUFFERED, Mode::DIRECT}) {
        auto writer = PositionedFileWriter::Open(
            Path(),
            plan.Size(),
            {io::Priority::LOW, AsyncFileIO::GetBackend(), mode});
        size_t calls = 0;
        AsyncFileWriterTestAccessor::SetWriteHook(
            *writer,
            [&](int, const void* data, size_t size, size_t offset)
                -> folly::coro::Task<int> {
                ++calls;
                EXPECT_EQ(size, block);
                const auto* bytes = static_cast<const char*>(data);
                if (offset == 0) {
                    EXPECT_EQ(bytes, source.get());
                } else if (offset == block) {
                    EXPECT_EQ(bytes[0], 0);
                    EXPECT_EQ(bytes[block - 1], 0);
                } else if (offset == 4 * block) {
                    EXPECT_EQ(bytes[0], 'h');
                    EXPECT_EQ(bytes[block - 1], 'x');
                } else {
                    const char* original =
                        source.get() + 1 + (offset - 2 * block);
                    EXPECT_EQ(bytes == original, mode == Mode::BUFFERED);
                    EXPECT_EQ(std::memcmp(bytes, original, size), 0);
                }
                if (mode == Mode::DIRECT) {
                    EXPECT_EQ(reinterpret_cast<uintptr_t>(data) &
                                  FileWriterConfig::ALIGNMENT_MASK,
                              0);
                }
                co_return size;
            });
        blockingWait(AsyncFileWriterTestAccessor::WriteChunk(*writer, plan));
        EXPECT_EQ(calls, 5);
    }
}

TEST_F(FileWriterAsyncTest, ChunkPlanRefillsOnlyTheCompletedBuffer) {
    if (!AsyncFileIO::GetInstance(AsyncFileIO::Backend::IoUring)
             .UsingIoUring()) {
        GTEST_SKIP() << "io_uring unavailable";
    }
    constexpr size_t block = ChunkWritePlan::kBlockBytes;
    ChunkWritePlan plan;
    const std::string pattern(block, 'y');
    plan.AppendView(pattern.data(), block - 1);
    plan.AppendZeros(1);
    plan.AppendView(pattern.data(), block - 1);
    plan.AppendZeros(1);
    plan.AppendView("x", 1);
    plan.AppendZeros(7);
    auto check = [&](Mode mode, size_t slow) {
        auto writer = PositionedFileWriter::Open(
            Path(),
            plan.Size(),
            {io::Priority::LOW, AsyncFileIO::GetBackend(), mode});
        folly::coro::Baton first_done;
        folly::coro::Baton last_done;
        const void* reusable = nullptr;
        int calls = 0;
        AsyncFileWriterTestAccessor::SetWriteHook(
            *writer,
            [&](int, const void* data, size_t size, size_t offset)
                -> folly::coro::Task<int> {
                ++calls;
                const auto* bytes = static_cast<const char*>(data);
                if (offset == slow) {
                    co_await last_done;
                    EXPECT_EQ(bytes[0], 'y');
                } else if (offset < 2 * block) {
                    reusable = data;
                    co_await first_done;
                } else {
                    EXPECT_EQ(offset, 2 * block);
                    EXPECT_EQ(size,
                              mode == Mode::DIRECT
                                  ? FileWriterConfig::ALIGNMENT_BYTES
                                  : 8);
                    if (size > 8) {
                        EXPECT_TRUE(
                            std::all_of(bytes + 8, bytes + size, [](char byte) {
                                return byte == 0;
                            }));
                    }
                    EXPECT_EQ(data, reusable);
                    EXPECT_EQ(bytes[0], 'x');
                    EXPECT_EQ(bytes[7], 0);
                }
                co_return size;
            });
        folly::ManualExecutor executor;
        auto task = folly::coro::co_withExecutor(
                        &executor,
                        AsyncFileWriterTestAccessor::WriteChunk(*writer, plan))
                        .start();
        executor.drain();
        EXPECT_EQ(calls, 2);
        first_done.post();
        executor.drain();
        EXPECT_EQ(calls, 3);
        EXPECT_FALSE(task.isReady());
        last_done.post();
        executor.drain();
        ASSERT_TRUE(task.isReady());
        EXPECT_NO_THROW(std::move(task).get());
        EXPECT_EQ(calls, 3);
    };
    for (auto mode : {Mode::BUFFERED, Mode::DIRECT}) {
        check(mode, 0);
        check(mode, block);
    }
}

TEST_F(FileWriterAsyncTest, ChunkPlanDrainsBothRequestsOnFailure) {
    if (!AsyncFileIO::GetInstance(AsyncFileIO::Backend::IoUring)
             .UsingIoUring()) {
        GTEST_SKIP() << "io_uring unavailable";
    }
    LocalFileIOPool::GetInstance().Configure(0);
    milvus::ChunkWritePlan plan;
    const std::string bytes(3 * ChunkWritePlan::kBlockBytes, 'p');
    plan.AppendView(bytes.data(), bytes.size());
    auto writer = PositionedFileWriter::Open(
        Path(),
        bytes.size(),
        {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::BUFFERED});
    folly::coro::Baton fail;
    folly::coro::Baton release;
    int calls = 0;
    bool second_completed = false;
    AsyncFileWriterTestAccessor::SetWriteHook(
        *writer,
        [&](int, const void* data, size_t size, size_t offset)
            -> folly::coro::Task<int> {
            ++calls;
            EXPECT_EQ(size, ChunkWritePlan::kBlockBytes);
            if (offset == 0) {
                co_await fail;
                co_return -EIO;
            }
            co_await release;
            EXPECT_EQ(std::string(static_cast<const char*>(data), size),
                      std::string(size, 'p'));
            second_completed = true;
            co_return size /
                2;  // A cancelled peer must not retry the short write.
        });
    folly::ManualExecutor executor;
    auto task =
        folly::coro::co_withExecutor(
            &executor, AsyncFileWriterTestAccessor::WriteChunk(*writer, plan))
            .start();
    executor.drain();
    EXPECT_EQ(calls, 2);
    EXPECT_FALSE(task.isReady());
    fail.post();
    executor.drain();
    EXPECT_FALSE(task.isReady());
    release.post();
    executor.drain();
    EXPECT_TRUE(second_completed);
    ASSERT_TRUE(task.isReady());
    ExpectCode([&] { std::move(task).get(); }, ErrorCode::FileWriteFailed);
    EXPECT_EQ(calls, 2);
}

TEST_F(FileWriterAsyncTest,
       ChunkPlanBoundsInflightWritesAndDrainsCancellation) {
    if (!AsyncFileIO::GetInstance(AsyncFileIO::Backend::IoUring)
             .UsingIoUring()) {
        GTEST_SKIP() << "io_uring unavailable";
    }
    LocalFileIOPool::GetInstance().Configure(0);
    for (const bool cancel : {false, true}) {
        milvus::ChunkWritePlan plan;
        plan.AppendZeros(3 * ChunkWritePlan::kBlockBytes);
        auto writer = PositionedFileWriter::Open(
            Path(),
            plan.Size(),
            {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::BUFFERED});
        folly::coro::Baton release;
        int calls = 0, active = 0, peak = 0;
        AsyncFileWriterTestAccessor::SetWriteHook(
            *writer,
            [&](int, const void* data, size_t size, size_t)
                -> folly::coro::Task<int> {
                ++calls;
                peak = std::max(peak, ++active);
                co_await release;
                EXPECT_EQ(static_cast<const char*>(data)[0], 0);
                --active;
                co_return size;
            });
        folly::CancellationSource cancellation;
        folly::ManualExecutor executor;
        auto task =
            folly::coro::co_withExecutor(
                &executor,
                folly::coro::co_withCancellation(
                    cancellation.getToken(),
                    AsyncFileWriterTestAccessor::WriteChunk(*writer, plan)))
                .start();
        executor.drain();
        EXPECT_EQ(calls, 2);
        EXPECT_EQ(active, 2);
        EXPECT_FALSE(task.isReady());
        if (cancel) {
            cancellation.requestCancellation();
            executor.drain();
            EXPECT_FALSE(task.isReady());
        }
        release.post();
        executor.drain();
        ASSERT_TRUE(task.isReady());
        EXPECT_EQ(active, 0);
        EXPECT_EQ(peak, 2);
        if (cancel) {
            ExpectCode([&] { std::move(task).get(); }, ErrorCode::FollyCancel);
            EXPECT_EQ(calls, 2);
        } else {
            EXPECT_NO_THROW(std::move(task).get());
            EXPECT_EQ(calls, 3);
        }
    }
}

TEST_F(FileWriterAsyncTest, ChunkPlanIoErrorWinsCancellationInOtherBlock) {
    if (!AsyncFileIO::GetInstance(AsyncFileIO::Backend::IoUring)
             .UsingIoUring()) {
        GTEST_SKIP() << "io_uring unavailable";
    }
    LocalFileIOPool::GetInstance().Configure(0);
    milvus::ChunkWritePlan plan;
    plan.AppendZeros(2 * ChunkWritePlan::kBlockBytes);
    auto writer = PositionedFileWriter::Open(
        Path(),
        plan.Size(),
        {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::BUFFERED});
    folly::coro::Baton release;
    int submitted = 0;
    AsyncFileWriterTestAccessor::SetWriteHook(
        *writer,
        [&](int, const void*, size_t size, size_t offset)
            -> folly::coro::Task<int> {
            ++submitted;
            co_await release;
            co_return offset == 0 ? static_cast<int>(size) : -EIO;
        });
    folly::CancellationSource cancellation;
    folly::ManualExecutor executor;
    auto task = folly::coro::co_withExecutor(
                    &executor,
                    folly::coro::co_withCancellation(
                        cancellation.getToken(),
                        AsyncFileWriterTestAccessor::WriteChunk(*writer, plan)))
                    .start();
    executor.drain();
    ASSERT_EQ(submitted, 2);
    cancellation.requestCancellation();
    release.post();
    executor.drain();
    ASSERT_TRUE(task.isReady());
    ExpectCode([&] { std::move(task).get(); }, ErrorCode::FileWriteFailed);
}

TEST_F(FileWriterAsyncTest, RealIoUringWritesManyDisjointRanges) {
    if (!AsyncFileIO::GetInstance(AsyncFileIO::Backend::IoUring)
             .UsingIoUring()) {
        GTEST_SKIP()
            << "io_uring unavailable; other tests still exercise fallback";
    }
    constexpr size_t count = 160;
    constexpr size_t block = 4096;
    std::string data(count * block, ' ');
    for (size_t i = 0; i < count; ++i) {
        std::fill_n(data.data() + i * block, block, static_cast<char>(i));
    }
    auto writer = PositionedFileWriter::Open(
        Path(),
        data.size(),
        {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::BUFFERED});
    folly::CPUThreadPoolExecutor executor(1);
    std::vector<folly::coro::Task<void>> writes;
    writes.reserve(count);
    for (size_t i = count; i != 0; --i) {
        const auto offset = (i - 1) * block;
        writes.push_back(
            writer->WriteAtAsync(offset, data.data() + offset, block));
    }
    blockingWait(folly::coro::co_withExecutor(
        &executor, folly::coro::collectAllRange(std::move(writes))));
    writer->Finish();
    EXPECT_EQ(std::filesystem::file_size(Path()), data.size());
    EXPECT_EQ(Read(), data);
}

#ifdef __linux__
namespace {
std::atomic<int> native_submit_calls{0};
std::atomic<bool> expect_idle{true};

int
InspectNativeSubmit(io_uring* ring) {
    EXPECT_NE(folly::EventBaseManager::get()->getExistingEventBase(), nullptr);
    // Inspect exactly the SQEs the native backend prepared, before publishing.
    for (auto i = ring->sq.sqe_head; i != ring->sq.sqe_tail; ++i) {
        const auto& sqe = ring->sq.sqes[i & ring->sq.ring_mask];
        EXPECT_EQ(sqe.opcode, IORING_OP_WRITE);
        // The test assigns HIGH, MIDDLE, LOW in file offset order.
        const bool idle = sqe.off % 3 == 2 && expect_idle.load();
        EXPECT_EQ(sqe.ioprio,
                  idle ? IOPRIO_PRIO_VALUE(IOPRIO_CLASS_IDLE, 0) : 0);
    }
    if (native_submit_calls++ == 0) {
        return -EINTR;
    }
    // Exercise partial submissions without falsely reporting kernel acceptance.
    const auto tail = ring->sq.sqe_tail;
    ring->sq.sqe_tail = ring->sq.sqe_head + 1;
    const int result = io_uring_submit(ring);
    ring->sq.sqe_tail = tail;
    return result;
}

int
RejectNativeSubmit(io_uring*) {
    ++native_submit_calls;
    return -EIO;
}

int
PartialThenRejectSubmit(io_uring* ring) {
    if (native_submit_calls++ != 0)
        return -EIO;
    const auto tail = ring->sq.sqe_tail;
    ring->sq.sqe_tail = ring->sq.sqe_head + 1;
    const int result = io_uring_submit(ring);
    ring->sq.sqe_tail = tail;
    return result;
}

std::promise<void>* native_submitted;
std::shared_future<void> native_release;
int
HoldNativeSubmit(io_uring* ring) {
    const int result = io_uring_submit(ring);
    native_submitted->set_value();
    native_release.wait();
    return result;
}
}  // namespace

TEST_F(FileWriterAsyncTest, PoolSyncRestoresThreadIoPriority) {
    AsyncFileIO::SetBackend(AsyncFileIO::Backend::Pool);
    const auto original = syscall(SYS_ioprio_get, IOPRIO_WHO_PROCESS, 0);
    ASSERT_GE(original, 0);
    const auto restore = folly::makeGuard([&] {
        EXPECT_EQ(syscall(SYS_ioprio_set, IOPRIO_WHO_PROCESS, 0, original), 0);
    });
    const int priorities[] = {0,
                              IOPRIO_PRIO_VALUE(IOPRIO_CLASS_BE, 4),
                              IOPRIO_PRIO_VALUE(IOPRIO_CLASS_IDLE, 0)};
    for (const int previous : priorities) {
        ASSERT_EQ(syscall(SYS_ioprio_set, IOPRIO_WHO_PROCESS, 0, previous), 0);
        for (auto priority :
             {io::Priority::HIGH, io::Priority::MIDDLE, io::Priority::LOW}) {
            auto writer = blockingWait(PositionedFileWriter::OpenAsync(
                Path(),
                1,
                {.priority = priority,
                 .backend = AsyncFileIO::Backend::Pool,
                 .mode = Mode::BUFFERED,
                 .fdatasync_on_finish = true}));
            blockingWait(writer->WriteAtAsync(0, "x", 1));
            writer->Finish();
            EXPECT_EQ(std::filesystem::file_size(Path()), 1);
            EXPECT_EQ(syscall(SYS_ioprio_get, IOPRIO_WHO_PROCESS, 0), previous);
        }
    }
}

TEST_F(FileWriterAsyncTest, OnlyBufferedWritesSyncBeforeMapping) {
    const auto previous = syscall(SYS_ioprio_get, IOPRIO_WHO_PROCESS, 0);
    for (const auto backend :
         {AsyncFileIO::Backend::Pool, AsyncFileIO::Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        for (auto mode : {Mode::BUFFERED, Mode::DIRECT}) {
            auto writer = blockingWait(
                PositionedFileWriter::OpenAsync(Path(),
                                                4096,
                                                {.priority = io::Priority::LOW,
                                                 .backend = backend,
                                                 .mode = mode,
                                                 .fdatasync_on_finish = true}));
            // An eventfd cannot be synced or mapped. Direct I/O reaches mmap.
            auto& fd = AsyncFileWriterTestAccessor::Descriptor(*writer);
            ASSERT_EQ(close(fd), 0);
            fd = eventfd(0, EFD_CLOEXEC);
            ASSERT_GE(fd, 0);
            ExpectCode(
                [&] {
                    blockingWait(AsyncFileWriterTestAccessor::Map(*writer));
                },
                mode == Mode::BUFFERED ? ErrorCode::FileWriteFailed
                                       : ErrorCode::MmapError);
            if (mode == Mode::BUFFERED)
                EXPECT_EQ(fd, -1);
            EXPECT_EQ(syscall(SYS_ioprio_get, IOPRIO_WHO_PROCESS, 0), previous);
        }
    }
}

TEST_F(FileWriterAsyncTest, NativeFileLifecycleDrainsSyncAndClose) {
    native_submit_calls = 0;
    auto backend = AsyncFileIOTestAccessor::NativeBackend([](io_uring* ring) {
        constexpr int ops[] = {
            IORING_OP_OPENAT, IORING_OP_FSYNC, IORING_OP_CLOSE};
        const auto& sqe = ring->sq.sqes[ring->sq.sqe_head & ring->sq.ring_mask];
        const int index = native_submit_calls++;
        if (index < 3)
            EXPECT_EQ(sqe.opcode, ops[index]);
        if (index == 1)
            EXPECT_EQ(sqe.fsync_flags, IORING_FSYNC_DATASYNC);
        EXPECT_EQ(sqe.ioprio, 0);
        return io_uring_submit(ring);
    });
    if (!backend->UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";
    int fd = blockingWait(backend->Open(Path().c_str(), O_CREAT | O_RDWR, {}));
    ASSERT_GE(fd, 0);
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    EXPECT_EQ(blockingWait(folly::coro::co_withCancellation(
                  cancel.getToken(), backend->SyncData(fd, {}))),
              0);
    EXPECT_EQ(blockingWait(folly::coro::co_withCancellation(
                  cancel.getToken(), backend->Close(fd, {}))),
              0);
    EXPECT_EQ(fd, -1);
    EXPECT_EQ(native_submit_calls, 3);
}

TEST_F(FileWriterAsyncTest, FailedCloseCompletionConsumesDescriptor) {
    auto backend = AsyncFileIOTestAccessor::NativeBackend();
    if (!backend->UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";
    int fd = std::numeric_limits<int>::max();
    EXPECT_EQ(blockingWait(backend->SyncData(fd, {})), -EBADF);
    EXPECT_EQ(blockingWait(backend->Close(fd, {})), -EBADF);
    EXPECT_EQ(fd, -1);
}

TEST_F(FileWriterAsyncTest, RejectedCloseRetainsDescriptor) {
    auto backend = AsyncFileIOTestAccessor::NativeBackend(RejectNativeSubmit);
    if (!backend->UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";
    int fd = open(Path().c_str(), O_CREAT | O_RDWR, 0600);
    ASSERT_GE(fd, 0);
    const auto original = fd;
    EXPECT_EQ(blockingWait(backend->Close(fd, {})), -EIO);
    EXPECT_EQ(fd, original);
    EXPECT_EQ(close(original), 0);
}

TEST_F(FileWriterAsyncTest, EventfdRegistrationDenialUsesPool) {
    if (!AsyncFileIO::GetInstance(AsyncFileIO::Backend::IoUring).UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";

    auto fallback = AsyncFileIOTestAccessor::NativeBackend(
        nullptr, [](io_uring*, int) { return -EPERM; });
    ASSERT_FALSE(fallback->UsingIoUring());
    const int fd = open(Path().c_str(), O_CREAT | O_RDWR | O_TRUNC, 0600);
    ASSERT_GE(fd, 0);
    SCOPE_EXIT {
        close(fd);
    };
    const char value = 'x';
    EXPECT_EQ(
        blockingWait(fallback->Write(fd, &value, 1, 0, io::Priority::LOW, {})),
        1);
    EXPECT_EQ(Read(), "x");

    ExpectCode(
        [] {
            AsyncFileIOTestAccessor::NativeBackend(
                nullptr, [](io_uring*, int) { return -ENOMEM; });
        },
        ErrorCode::MemAllocateFailed);
}

TEST_F(FileWriterAsyncTest, NativeExecutorSupportsReadAndSync) {
    IoUringExecutor executor;
    const int initialized = executor.Init();
    if (initialized == -ENOSYS || initialized == -EPERM ||
        initialized == -EACCES || initialized == -EOPNOTSUPP)
        GTEST_SKIP() << "io_uring unavailable";
    ASSERT_EQ(initialized, 0);
    const int fd = open(Path().c_str(), O_CREAT | O_RDWR | O_TRUNC, 0600);
    ASSERT_GE(fd, 0);
    SCOPE_EXIT {
        close(fd);
    };
    const std::string bytes = "eventbase-owned ring";
    io_uring_sqe sqe{};
    io_uring_prep_write(&sqe, fd, bytes.data(), bytes.size(), 0);
    EXPECT_EQ(blockingWait(executor.Submit(sqe, {})), bytes.size());
    io_uring_prep_fsync(&sqe, fd, 0);
    EXPECT_EQ(blockingWait(executor.Submit(sqe, {})), 0);
    std::string read(bytes.size(), '\0');
    io_uring_prep_read(&sqe, fd, read.data(), read.size(), 0);
    EXPECT_EQ(blockingWait(executor.Submit(sqe, {})), read.size());
    EXPECT_EQ(read, bytes);
    io_uring_prep_nop(&sqe);
    std::vector<folly::coro::Task<int>> requests;
    requests.reserve(160);
    for (size_t i = 0; i < 160; ++i)
        requests.push_back(executor.Submit(sqe, {}));
    for (int result :
         blockingWait(folly::coro::collectAllRange(std::move(requests))))
        EXPECT_EQ(result, 0);
}

TEST_F(FileWriterAsyncTest, SyncLimitPreservesProgressAndWeights) {
    if (!AsyncFileIO::GetInstance(AsyncFileIO::Backend::IoUring).UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";

    constexpr int depth = 16;
    const auto weights = GetLoadSchedulingWeights();
    SCOPE_EXIT {
        SetLoadSchedulingWeights(weights[0], weights[1], weights[2]);
    };
    // HIGH gets the first 16 syncs, a nop while full, then one more sync.
    SetLoadSchedulingWeights(32, depth + 2, 1);
    const int gate = eventfd(0, EFD_CLOEXEC);
    ASSERT_GE(gate, 0);
    SCOPE_EXIT {
        close(gate);
    };
    std::promise<void> full;
    auto filled = full.get_future();
    native_submitted = &full;
    native_submit_calls = 0;
    IoUringExecutor ring([](io_uring* r) {
        // Hold the sync completions until a non-sync operation gets through.
        for (auto i = r->sq.sqe_head; i != r->sq.sqe_tail; ++i) {
            auto& sqe = r->sq.sqes[i & r->sq.ring_mask];
            if (sqe.opcode == IORING_OP_FSYNC) {
                const bool low = sqe.off == 1;
                const auto data = sqe.user_data;
                io_uring_prep_poll_add(&sqe, sqe.fd, POLLIN);
                sqe.user_data = data;
                if (++native_submit_calls == depth)
                    native_submitted->set_value();
                if (low)
                    EXPECT_EQ(native_submit_calls.load(), depth + 2);
            }
        }
        return io_uring_submit(r);
    });
    ASSERT_EQ(ring.Init(), 0);
    io_uring_sqe sqe{};
    io_uring_prep_fsync(&sqe, gate, IORING_FSYNC_DATASYNC);
    std::vector<folly::coro::Task<int>> syncs;
    syncs.reserve(2 * depth);
    for (int i = 0; i < 2 * depth - 1; ++i)
        syncs.push_back(ring.Submit(sqe, {}));
    sqe.off = 1;  // Mark the LOW sync for the submission hook.
    syncs.push_back(ring.Submit(sqe, {}, {LoadSchedulingPriority::Low, 0}));
    folly::ManualExecutor worker;
    auto blocked = folly::coro::co_withExecutor(
                       &worker, folly::coro::collectAllRange(std::move(syncs)))
                       .start();
    worker.drain();
    EXPECT_EQ(filled.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    sqe = {};
    io_uring_prep_nop(&sqe);
    auto other = std::async(std::launch::async,
                            [&] { return blockingWait(ring.Submit(sqe, {})); });
    EXPECT_EQ(other.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    EXPECT_EQ(native_submit_calls.load(), depth);
    EXPECT_EQ(eventfd_write(gate, 1), 0);
    while (!blocked.isReady()) worker.drive();
    EXPECT_EQ(other.get(), 0);
    for (auto result : std::move(blocked).get()) EXPECT_GT(result, 0);
    EXPECT_EQ(native_submit_calls.load(), 2 * depth);
}

TEST_F(FileWriterAsyncTest, LiveInflightLimitPreservesPendingRequests) {
    if (!AsyncFileIO::GetInstance(AsyncFileIO::Backend::IoUring).UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";
    const int gate = eventfd(0, EFD_CLOEXEC);
    ASSERT_GE(gate, 0);
    SCOPE_EXIT {
        IoUringExecutor::SetMaxInflight(0);
        close(gate);
    };
    std::promise<void> submitted;
    native_submitted = &submitted;
    native_submit_calls = 0;
    IoUringExecutor ring([](io_uring* r) {
        for (auto i = r->sq.sqe_head; i != r->sq.sqe_tail; ++i) {
            auto& sqe = r->sq.sqes[i & r->sq.ring_mask];
            if (sqe.opcode == IORING_OP_FSYNC) {
                // Hold the sync in the kernel until the test opens the gate.
                const auto data = sqe.user_data;
                io_uring_prep_poll_add(&sqe, sqe.fd, POLLIN);
                sqe.user_data = data;
                if (++native_submit_calls == 1)
                    native_submitted->set_value();
            }
        }
        return io_uring_submit(r);
    });
    ASSERT_EQ(ring.Init(), 0);
    IoUringExecutor::SetMaxInflight(2);
    io_uring_sqe sqe{};
    io_uring_prep_fsync(&sqe, gate, IORING_FSYNC_DATASYNC);
    folly::ManualExecutor worker;
    auto syncs =
        folly::coro::co_withExecutor(
            &worker,
            folly::coro::collectAll(ring.Submit(sqe, {}), ring.Submit(sqe, {})))
            .start();
    worker.drain();
    EXPECT_EQ(submitted.get_future().wait_for(std::chrono::seconds(3)),
              std::future_status::ready);

    // A serial window must wait for the first sync. Raising it to two
    // admits ordinary work while the second sync remains queued.
    IoUringExecutor::SetMaxInflight(1);
    sqe = {};
    io_uring_prep_nop(&sqe);
    auto nop = [&] { return blockingWait(ring.Submit(sqe, {})); };
    auto queued = std::async(std::launch::async, nop);
    EXPECT_EQ(queued.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    IoUringExecutor::SetMaxInflight(2);
    auto next = std::async(std::launch::async, nop);
    EXPECT_EQ(queued.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    EXPECT_EQ(next.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    EXPECT_EQ(native_submit_calls.load(), 1);
    EXPECT_EQ(eventfd_write(gate, 1), 0);
    while (!syncs.isReady()) worker.drive();
    auto [first, second] = std::move(syncs).get();
    EXPECT_GT(first, 0);
    EXPECT_GT(second, 0);
    EXPECT_EQ(queued.get(), 0);
    EXPECT_EQ(next.get(), 0);
}

TEST_F(FileWriterAsyncTest, RingProgressDoesNotRequireCallerResumption) {
    std::promise<void> release;
    native_release = release.get_future().share();
    IoUringExecutor ring([](io_uring* r) {
        native_release.wait();
        return io_uring_submit(r);
    });
    if (!AsyncFileIO::GetInstance(AsyncFileIO::Backend::IoUring).UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";
    ASSERT_EQ(ring.Init(), 0);
    io_uring_sqe sqe{};
    io_uring_prep_nop(&sqe);
    folly::ManualExecutor worker;
    std::vector<folly::coro::Task<int>> writes;
    writes.reserve(65);
    for (size_t i = 0; i < 65; ++i) writes.push_back(ring.Submit(sqe, {}));
    auto tasks = folly::coro::co_withExecutor(
                     &worker, folly::coro::collectAllRange(std::move(writes)))
                     .start();
    worker.drain();
    release.set_value();
    auto chunk = std::async(std::launch::async,
                            [&] { return blockingWait(ring.Submit(sqe, {})); });
    // The worker is blocked finalizing a chunk until this request completes.
    EXPECT_EQ(chunk.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    while (!tasks.isReady()) worker.drive();
    for (int result : std::move(tasks).get()) EXPECT_EQ(result, 0);
    EXPECT_EQ(chunk.get(), 0);
}

TEST_F(FileWriterAsyncTest, FullRingCancelsWaitersAndServesLowWrites) {
    if (!AsyncFileIO::GetInstance(AsyncFileIO::Backend::IoUring).UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";
    const auto weights = GetLoadSchedulingWeights();
    SCOPE_EXIT {
        SetLoadSchedulingWeights(weights[0], weights[1], weights[2]);
    };
    SetLoadSchedulingWeights(32, 1000000, 1);
    const int fd = open(Path().c_str(), O_CREAT | O_RDWR | O_TRUNC, 0600);
    ASSERT_GE(fd, 0);
    SCOPE_EXIT {
        close(fd);
    };
    const int gate = eventfd(0, EFD_CLOEXEC);
    ASSERT_GE(gate, 0);
    SCOPE_EXIT {
        close(gate);
    };
    std::promise<void> full;
    auto filled = full.get_future();
    native_submitted = &full;
    native_submit_calls = 0;
    IoUringExecutor ring([](io_uring* r) {
        for (auto i = r->sq.sqe_head; i != r->sq.sqe_tail; ++i) {
            const auto opcode = r->sq.sqes[i & r->sq.ring_mask].opcode;
            if (opcode == IORING_OP_POLL_ADD && ++native_submit_calls == 64)
                native_submitted->set_value();
            if (opcode == IORING_OP_NOP) {
                auto& sqe = r->sq.sqes[i & r->sq.ring_mask];
                EXPECT_EQ(sqe.off, native_submit_calls++ - 64);
                sqe.off = 0;
            }
            if (opcode == IORING_OP_WRITE)
                EXPECT_LT(native_submit_calls.load(), 64 + 64);
        }
        return io_uring_submit(r);
    });
    ASSERT_EQ(ring.Init(), 0);
    io_uring_sqe sqe{};
    io_uring_prep_poll_add(&sqe, gate, POLLIN);
    folly::ManualExecutor worker;
    std::vector<folly::coro::Task<int>> polls;
    polls.reserve(64);
    for (int i = 0; i < 64; ++i) polls.push_back(ring.Submit(sqe, {}));
    auto blocked = folly::coro::co_withExecutor(
                       &worker, folly::coro::collectAllRange(std::move(polls)))
                       .start();
    worker.drain();
    EXPECT_EQ(filled.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    std::vector<folly::coro::Task<int>> queued;
    queued.reserve(65);
    sqe = {};
    io_uring_prep_nop(&sqe);
    for (int i = 0; i < 64; ++i) {
        sqe.off = i;
        queued.push_back(ring.Submit(sqe, {}));
    }
    const uint64_t one = 1;
    io_uring_prep_write(&sqe, fd, &one, sizeof(one), 0);
    queued.push_back(ring.Submit(sqe, {}, {LoadSchedulingPriority::Low, 0}));
    auto writes = folly::coro::co_withExecutor(
                      &worker, folly::coro::collectAllRange(std::move(queued)))
                      .start();
    worker.drain();
    folly::CancellationSource cancel;
    io_uring_prep_nop(&sqe);
    auto cancelled = folly::coro::co_withExecutor(
                         &worker, ring.Submit(sqe, cancel.getToken()))
                         .start();
    worker.drain();
    cancel.requestCancellation();
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!cancelled.isReady() &&
           std::chrono::steady_clock::now() < deadline) {
        worker.drain();
        std::this_thread::yield();
    }
    EXPECT_TRUE(cancelled.isReady());
    // The new HIGH quota must apply before the current million-slot round ends.
    SetLoadSchedulingWeights(32, 8, 1);
    EXPECT_EQ(eventfd_write(gate, one), 0);
    while (!writes.isReady() || !blocked.isReady() || !cancelled.isReady())
        worker.drive();
    EXPECT_EQ(std::move(cancelled).get(), -ECANCELED);
    for (auto result : std::move(blocked).get()) EXPECT_GT(result, 0);
    auto results = std::move(writes).get();
    EXPECT_EQ(results.back(), sizeof(one));
}

TEST_F(FileWriterAsyncTest, NativeExecutorConcurrentCallers) {
    IoUringExecutor executor;
    const int initialized = executor.Init();
    if (initialized == -ENOSYS || initialized == -EPERM ||
        initialized == -EACCES || initialized == -EOPNOTSUPP)
        GTEST_SKIP() << "io_uring unavailable";
    ASSERT_EQ(initialized, 0);
    std::vector<std::future<void>> callers;
    callers.reserve(8);
    for (size_t i = 0; i < 8; ++i) {
        callers.push_back(std::async(std::launch::async, [&] {
            io_uring_sqe sqe{};
            io_uring_prep_nop(&sqe);
            std::vector<folly::coro::Task<int>> requests;
            requests.reserve(80);
            for (size_t j = 0; j < 80; ++j)
                requests.push_back(executor.Submit(sqe, {}));
            for (int result : blockingWait(
                     folly::coro::collectAllRange(std::move(requests))))
                EXPECT_EQ(result, 0);
        }));
    }
    for (auto& caller : callers) caller.get();
}

TEST_F(FileWriterAsyncTest, NativePriorityAndPartialSubmission) {
    native_submit_calls = 0;
    expect_idle = true;
    auto backend = AsyncFileIOTestAccessor::NativeBackend(InspectNativeSubmit);
    if (!backend->UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";
    const int fd = open(Path().c_str(), O_CREAT | O_RDWR | O_TRUNC, 0600);
    ASSERT_GE(fd, 0);
    SCOPE_EXIT {
        close(fd);
    };
    std::string bytes(300, 'n');
    std::vector<folly::coro::Task<int>> writes;
    writes.reserve(bytes.size());
    for (size_t i = 0; i < bytes.size(); ++i) {
        writes.push_back(backend->Write(
            fd, bytes.data() + i, 1, i, static_cast<io::Priority>(i % 3), {}));
    }
    const auto results =
        blockingWait(folly::coro::collectAllRange(std::move(writes)));
    for (int result : results) EXPECT_EQ(result, 1);
    EXPECT_GE(native_submit_calls.load(), 301);
    // Refresh the setting on the same ring and verify all three classes.
    SCOPE_EXIT {
        AsyncFileIO::SetLowPriorityIdle(true);
        expect_idle = true;
    };
    for (bool idle : {false, true}) {
        AsyncFileIO::SetLowPriorityIdle(idle);
        expect_idle = idle;
        for (int i = 0; i < 3; ++i) {
            EXPECT_EQ(blockingWait(backend->Write(fd,
                                                  bytes.data() + i,
                                                  1,
                                                  i,
                                                  static_cast<io::Priority>(i),
                                                  {})),
                      1);
        }
    }
    expect_idle = false;
    EXPECT_EQ(blockingWait(
                  backend->Write(fd,
                                 bytes.data() + 2,
                                 1,
                                 2,
                                 io::Priority::LOW,
                                 {},
                                 LoadOrder{LoadSchedulingPriority::Urgent, 0})),
              1);
    backend.reset();
    EXPECT_EQ(Read(), bytes);
}

TEST_F(FileWriterAsyncTest, NativeSubmissionFailureDoesNotReplay) {
    native_submit_calls = 0;
    auto backend = AsyncFileIOTestAccessor::NativeBackend(RejectNativeSubmit);
    if (!backend->UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";
    const int fd = open(Path().c_str(), O_CREAT | O_RDWR | O_TRUNC, 0600);
    ASSERT_GE(fd, 0);
    SCOPE_EXIT {
        close(fd);
    };
    const char byte = 'x';
    std::vector<folly::coro::Task<int>> writes;
    writes.reserve(160);
    for (size_t i = 0; i < 160; ++i) {
        writes.push_back(
            i % 2 == 0 ? backend->Write(fd, &byte, 1, i, io::Priority::LOW, {})
                       : backend->SyncData(fd, {}));
    }
    for (int result :
         blockingWait(folly::coro::collectAllRange(std::move(writes)))) {
        EXPECT_EQ(result, -EIO);
    }
    EXPECT_EQ(native_submit_calls.load(), 1);
    EXPECT_TRUE(backend->UsingIoUring());
    backend.reset();
    EXPECT_TRUE(Read().empty());
}

TEST_F(FileWriterAsyncTest, NativePartialFailureDrainsAcceptedRequests) {
    native_submit_calls = 0;
    auto backend =
        AsyncFileIOTestAccessor::NativeBackend(PartialThenRejectSubmit);
    if (!backend->UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";
    const int fd = open(Path().c_str(), O_CREAT | O_RDWR | O_TRUNC, 0600);
    ASSERT_GE(fd, 0);
    SCOPE_EXIT {
        close(fd);
    };
    const char byte = 'z';
    std::vector<folly::coro::Task<int>> writes;
    for (size_t i = 0; i < 160; ++i) {
        writes.push_back(
            backend->Write(fd, &byte, 1, i, io::Priority::LOW, {}));
    }
    size_t succeeded = 0;
    for (int result :
         blockingWait(folly::coro::collectAllRange(std::move(writes)))) {
        if (result == 1)
            ++succeeded;
        else
            EXPECT_EQ(result, -EIO);
    }
    EXPECT_EQ(succeeded, 1);
    EXPECT_EQ(native_submit_calls.load(), 2);
    backend.reset();
    EXPECT_EQ(Read(), "z");
}

TEST_F(FileWriterAsyncTest, NativeCancellationDrainsAcceptedWrite) {
    std::promise<void> submitted;
    auto arrived = submitted.get_future();
    std::promise<void> release;
    native_submitted = &submitted;
    native_release = release.get_future().share();
    auto backend = AsyncFileIOTestAccessor::NativeBackend(HoldNativeSubmit);
    if (!backend->UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";
    const int fd = open(Path().c_str(), O_CREAT | O_RDWR | O_TRUNC, 0600);
    ASSERT_GE(fd, 0);
    SCOPE_EXIT {
        close(fd);
    };
    folly::CancellationSource cancellation;
    const std::string bytes(4096, 'c');
    auto task = std::async(std::launch::async, [&] {
        return blockingWait(backend->Write(fd,
                                           bytes.data(),
                                           bytes.size(),
                                           0,
                                           io::Priority::LOW,
                                           cancellation.getToken()));
    });
    arrived.wait();
    cancellation.requestCancellation();
    EXPECT_EQ(task.wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    release.set_value();
    EXPECT_EQ(task.get(), bytes.size());
    backend.reset();
    EXPECT_EQ(Read(), bytes);
}

TEST_F(FileWriterAsyncTest, NativeCqeErrorDoesNotPoisonRing) {
    auto backend = AsyncFileIOTestAccessor::NativeBackend();
    if (!backend->UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";
    const char byte = 'a';
    EXPECT_EQ(
        blockingWait(backend->Write(-1, &byte, 1, 0, io::Priority::MIDDLE, {})),
        -EBADF);
    const int fd = open(Path().c_str(), O_CREAT | O_RDWR | O_TRUNC, 0600);
    ASSERT_GE(fd, 0);
    SCOPE_EXIT {
        close(fd);
    };
    EXPECT_EQ(
        blockingWait(backend->Write(fd, &byte, 1, 0, io::Priority::MIDDLE, {})),
        1);
    backend.reset();
    EXPECT_EQ(Read(), "a");
}
#endif

TEST_F(FileWriterAsyncTest, BufferedAndDirectUnalignedTail) {
    for (const auto backend :
         {AsyncFileIO::Backend::Pool, AsyncFileIO::Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        for (const auto mode : {Mode::BUFFERED, Mode::DIRECT}) {
            const std::string bytes(4096 + 19, 'x');
            auto writer = PositionedFileWriter::Open(
                Path(),
                bytes.size() - 1,
                {io::Priority::LOW, AsyncFileIO::GetBackend(), mode});
            blockingWait(
                writer->WriteAtAsync(0, bytes.data() + 1, bytes.size() - 1));
            writer->Finish();
            EXPECT_EQ(std::filesystem::file_size(Path()), bytes.size() - 1);
            EXPECT_EQ(Read(), bytes.substr(1));
        }
    }
}

TEST_F(FileWriterAsyncTest, EmptyAndInvalidRanges) {
    auto empty = PositionedFileWriter::Open(
        Path("empty"), 0, {io::Priority::MIDDLE, AsyncFileIO::GetBackend()});
    blockingWait(empty->WriteAtAsync(0, nullptr, 0));
    empty->Finish();
    EXPECT_EQ(std::filesystem::file_size(Path("empty")), 0);
    EXPECT_TRUE(Read("empty").empty());
    auto writer = PositionedFileWriter::Open(
        Path(),
        8192,
        {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::DIRECT});
    std::string data(8192, 'x');
    EXPECT_THROW(blockingWait(writer->WriteAtAsync(1, data.data(), 4096)),
                 SegcoreError);
    EXPECT_THROW(blockingWait(writer->WriteAtAsync(0, data.data(), 1)),
                 SegcoreError);
    EXPECT_THROW(blockingWait(writer->WriteAtAsync(8192, data.data(), 1)),
                 SegcoreError);
    EXPECT_THROW(blockingWait(writer->WriteAtAsync(0, nullptr, 1)),
                 SegcoreError);
    EXPECT_THROW((void)PositionedFileWriter::Open(
                     Path("huge"),
                     std::numeric_limits<size_t>::max(),
                     {io::Priority::MIDDLE, AsyncFileIO::GetBackend()}),
                 SegcoreError);
    EXPECT_FALSE(std::filesystem::exists(Path("huge")));
}

TEST_F(FileWriterAsyncTest, SyncCallsKeepNativeBackendAfterSwitch) {
    auto writer = SequentialFileWriter::Open(
        Path(), {io::Priority::HIGH, AsyncFileIO::GetBackend()});
    if (!AsyncFileIO::GetInstance(AsyncFileIO::Backend::IoUring).UsingIoUring())
        GTEST_SKIP();
    AsyncFileIO::SetBackend(AsyncFileIO::Backend::Pool);
    size_t submitted = 0;
    AsyncFileWriterTestAccessor::SetWriteHook(
        *writer,
        [&](int fd, const void* data, size_t bytes, size_t offset)
            -> folly::coro::Task<int> {
            ++submitted;
            co_return pwrite(fd, data, bytes, offset);
        });
    writer->Write("data", 4);
    EXPECT_EQ(AsyncFileWriterTestAccessor::Backend(*writer),
              AsyncFileIO::Backend::IoUring);
    EXPECT_EQ(writer->Finish(), 4);
    EXPECT_EQ(submitted, 1);
    EXPECT_EQ(Read(), "data");
}

TEST_F(FileWriterAsyncTest, RetriesEintrAndShortWritesWithoutReplay) {
    const std::string data = "abcdefghijk";
    auto writer = PositionedFileWriter::Open(
        Path(),
        data.size(),
        {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::BUFFERED});
    size_t written = 0;
    int attempts = 0;
    AsyncFileWriterTestAccessor::SetWriteHook(
        *writer,
        [&](int fd, const void* bytes, size_t size, size_t offset)
            -> folly::coro::Task<int> {
            EXPECT_EQ(offset, written);
            if (++attempts == 1) {
                co_return -EINTR;
            }
            const auto part = std::min<size_t>(3, size);
            EXPECT_EQ(std::string(static_cast<const char*>(bytes), part),
                      data.substr(written, part));
            const auto n = pwrite(fd, bytes, part, offset);
            EXPECT_EQ(n, part);
            written += n;
            co_return static_cast<int>(n);
        });
    blockingWait(writer->WriteAtAsync(0, data.data(), data.size()));
    writer->Finish();
    EXPECT_EQ(written, data.size());
    EXPECT_EQ(attempts, 5);
    EXPECT_EQ(Read(), data);
}

TEST_F(FileWriterAsyncTest, ErrorsAndZeroWritesPreserveFileWriteCode) {
    for (const int result : {0, -ENOSPC, -EBADF, -EIO}) {
        auto writer = PositionedFileWriter::Open(
            Path(),
            1,
            {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::BUFFERED});
        int calls = 0;
        AsyncFileWriterTestAccessor::SetWriteHook(
            *writer,
            [&](int, const void*, size_t, size_t) -> folly::coro::Task<int> {
                ++calls;
                co_return result;
            });
        const char byte = 'x';
        ExpectCode([&] { blockingWait(writer->WriteAtAsync(0, &byte, 1)); },
                   ErrorCode::FileWriteFailed);
        EXPECT_EQ(calls, 1);
    }
}

TEST_F(FileWriterAsyncTest, QueueCancellationPreservesExistingFile) {
    std::ofstream(Path()) << "preserve";
    auto release = BlockFileWorker();
    folly::CancellationSource cancel;
    folly::ManualExecutor executor;
    auto task = folly::coro::co_withExecutor(
                    &executor,
                    folly::coro::co_withCancellation(
                        cancel.getToken(),
                        PositionedFileWriter::OpenAsync(
                            Path(),
                            8,
                            {io::Priority::HIGH, AsyncFileIO::Backend::Pool})))
                    .start();
    executor.drain();
    EXPECT_FALSE(task.isReady());
    cancel.requestCancellation();
    release.set_value();
    executor.waitFor(task);
    ExpectCode([&] { (void)std::move(task).get(); }, ErrorCode::FollyCancel);
    EXPECT_EQ(Read(), "preserve");
}

TEST_F(FileWriterAsyncTest, ChunkBatchCanRunOnOnlyFileWorker) {
    auto& pool = LocalFileIOPool::GetInstance();
    pool.Configure(1);
    auto result = std::async(std::launch::async, [&] {
        blockingWait(RunLocalFileIOAsync(
            [&] {
                auto target = blockingWait(MmapChunkTarget::CreateAsync(
                    Path(),
                    false,
                    4096,
                    io::Priority::HIGH,
                    MmapChunkWritebackMode::Disabled,
                    {.writes = LocalFileWriteContext{
                         {}, AsyncFileIO::Backend::Pool}}));
                target->WriteView("abc", 3);
                EXPECT_EQ(std::string(target->Release(), 3), "abc");
            },
            proto::common::HIGH));
    });
    const auto ready = result.wait_for(std::chrono::seconds(3));
    if (ready != std::future_status::ready)
        pool.Configure(2);  // Unblock the queue on regression before joining.
    result.get();
    EXPECT_EQ(ready, std::future_status::ready);
}

TEST_F(FileWriterAsyncTest, SyncCallsCanUseOnlyFileWorker) {
    LocalFileIOPool::GetInstance().Configure(1);
    const std::string bytes(FileWriterConfig::Get().buffer_size + 7, 'x');
    blockingWait(RunLocalFileIOAsync(
        [&] {
            auto writer = SequentialFileWriter::Open(
                Path(), {io::Priority::HIGH, AsyncFileIO::Backend::Pool});
            writer->Write(bytes.data(), bytes.size());
            EXPECT_EQ(writer->Finish(), bytes.size());
        },
        proto::common::HIGH));
    EXPECT_EQ(Read(), bytes);
}

TEST_F(FileWriterAsyncTest, NestedWriteBatchStaysOnItsFileWorker) {
    LocalFileIOPool::GetInstance().Configure(1);
    const LoadOrder order{LoadSchedulingPriority::High, 41};
    auto& pool = LocalFileIOPool::GetInstance();
    const int fd = open(Path().c_str(), O_CREAT | O_RDWR | O_TRUNC, 0600);
    ASSERT_GE(fd, 0);
    auto close_file = folly::makeGuard([&] { close(fd); });
    std::promise<void> queued;
    auto marker = queued.get_future();
    auto outer = [&]() -> folly::coro::Task<void> {
        ResolveLoadExecutor(pool.GetExecutor(), order.priority, order.sequence)
            ->add([&] { queued.set_value(); });
        auto& backend = AsyncFileIO::GetInstance(AsyncFileIO::Backend::Pool);
        const auto result = co_await backend.Write(
            fd, "x", 1, 0, io::Priority::HIGH, {}, order);
        EXPECT_EQ(result, 1);
        EXPECT_EQ(marker.wait_for(std::chrono::seconds(0)),
                  std::future_status::timeout);
    };
    blockingWait(
        RunLocalFileWriteAsync(outer(), order, AsyncFileIO::Backend::Pool));
    marker.get();
}

TEST_F(FileWriterAsyncTest, BufferedAppendOnlyQueuesRealIO) {
    const LoadOrder order{LoadSchedulingPriority::High, 41};
    auto writer =
        SequentialFileWriter::Open(Path(),
                                   {.priority = io::Priority::HIGH,
                                    .backend = AsyncFileIO::Backend::Pool,
                                    .order = order});
    auto release = BlockFileWorker();
    folly::ManualExecutor executor;
    auto small =
        folly::coro::co_withExecutor(&executor, writer->WriteAsync("a", 1))
            .start();
    executor.drain();
    if (!small.isReady()) {
        release.set_value();
        executor.waitFor(small);
        FAIL() << "buffering one byte queued a file operation";
    }
    std::move(small).get();
    const auto capacity = FileWriterConfig::Get().buffer_size;
    const std::string bytes(2 * capacity, 'b');
    auto flush = folly::coro::co_withExecutor(
                     &executor, writer->WriteAsync(bytes.data(), bytes.size()))
                     .start();
    executor.drain();
    EXPECT_FALSE(flush.isReady());
    EXPECT_EQ(std::filesystem::file_size(Path()), 0);
    // A task queued behind the append must observe both complete blocks.
    std::promise<size_t> written;
    ResolveLoadExecutor(LocalFileIOPool::GetInstance().GetExecutor(),
                        order.priority,
                        order.sequence)
        ->add([&] { written.set_value(std::filesystem::file_size(Path())); });
    release.set_value();
    executor.waitFor(flush);
    std::move(flush).get();
    EXPECT_EQ(written.get_future().get(), 2 * capacity);
    EXPECT_EQ(blockingWait(writer->FinishAsync()), 1 + bytes.size());
    EXPECT_EQ(Read(), "a" + bytes);
}

TEST_F(FileWriterAsyncTest, CancelledSyncAppendLeavesBufferUntouched) {
    auto writer = SequentialFileWriter::Open(
        Path(), {io::Priority::HIGH, AsyncFileIO::Backend::Pool});
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    ExpectCode([&] { writer->Write("x", 1, cancel.getToken()); },
               ErrorCode::FollyCancel);
    writer->Write("tail", 4);
    ExpectCode([&] { writer->Finish(cancel.getToken()); },
               ErrorCode::FollyCancel);
    EXPECT_EQ(std::filesystem::file_size(Path()), 0);
    EXPECT_EQ(writer->Finish(), 4);
    EXPECT_EQ(Read(), "tail");
}

TEST_F(FileWriterAsyncTest, CancelledQueuedFinishDoesNotFlushTail) {
    auto writer = SequentialFileWriter::Open(
        Path(), {io::Priority::HIGH, AsyncFileIO::Backend::Pool});
    writer->Write("tail", 4);
    auto release = BlockFileWorker();
    folly::CancellationSource cancel;
    folly::ManualExecutor executor;
    auto finish = folly::coro::co_withExecutor(
                      &executor,
                      folly::coro::co_withCancellation(cancel.getToken(),
                                                       writer->FinishAsync()))
                      .start();
    executor.drain();
    EXPECT_FALSE(finish.isReady());
    cancel.requestCancellation();
    release.set_value();
    executor.waitFor(finish);
    ExpectCode([&] { (void)std::move(finish).get(); }, ErrorCode::FollyCancel);
    EXPECT_EQ(std::filesystem::file_size(Path()), 0);
}

TEST_F(FileWriterAsyncTest, PoolWritesHonorExplicitLoadOrder) {
    const int fd = open(Path().c_str(), O_CREAT | O_RDWR | O_TRUNC, 0600);
    ASSERT_GE(fd, 0);
    auto close_file = folly::makeGuard([&] { close(fd); });
    auto release = BlockFileWorker();

    auto& backend = AsyncFileIO::GetInstance(AsyncFileIO::Backend::Pool);
    folly::ManualExecutor executor;
    auto submit = [&](const char* data, size_t offset, uint64_t sequence) {
        return folly::coro::co_withExecutor(
                   &executor,
                   backend.Write(
                       fd,
                       data,
                       1,
                       offset,
                       io::Priority::HIGH,
                       {},
                       LoadOrder{LoadSchedulingPriority::High, sequence}))
            .start();
    };
    auto later = submit("b", 1, 3);
    auto earlier = submit("a", 0, 1);
    executor.drain();
    // The read between the two sequence numbers must see only the first byte.
    std::string between;
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    auto cleanup =
        folly::coro::co_withExecutor(
            &executor,
            folly::coro::co_withCancellation(
                cancel.getToken(),
                RunLocalFileWriteAsync([&] { between = Read(); },
                                       {LoadSchedulingPriority::High, 2},
                                       AsyncFileIO::Backend::Pool)))
            .start();
    executor.drain();
    release.set_value();
    executor.waitFor(earlier);
    executor.waitFor(later);
    EXPECT_EQ(std::move(earlier).get(), 1);
    EXPECT_EQ(std::move(later).get(), 1);
    executor.waitFor(cleanup);
    std::move(cleanup).get();
    EXPECT_EQ(between, "a");
    EXPECT_EQ(Read(), "ab");
}

TEST_F(FileWriterAsyncTest, PWriteFallbackWritesWithOneWorker) {
    LocalFileIOPool::GetInstance().Configure(1);
    auto backend = AsyncFileIOTestAccessor::PWriteBackend();
    EXPECT_FALSE(backend->UsingIoUring());
    const std::string data(8192, 'b');
    auto writer = PositionedFileWriter::Open(
        Path(),
        data.size(),
        {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::BUFFERED});
    AsyncFileWriterTestAccessor::SetWriteHook(
        *writer, [&](int fd, const void* bytes, size_t size, size_t offset) {
            return backend->Write(
                fd, bytes, size, offset, io::Priority::LOW, {});
        });
    blockingWait(writer->WriteAtAsync(0, data.data(), data.size()));
    writer->Finish();
    EXPECT_EQ(Read(), data);
    EXPECT_EQ(blockingWait(
                  backend->Write(-1, data.data(), 1, 0, io::Priority::LOW, {})),
              -EBADF);
}

TEST_F(FileWriterAsyncTest, CancellationWhileWaitingForRateDoesNotWrite) {
    io::WriteRateLimiter::GetInstance().Configure(60000000, 1, 1, 1, 1, 1);
    auto writer = PositionedFileWriter::Open(
        Path(),
        1,
        {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::BUFFERED});
    int calls = 0;
    AsyncFileWriterTestAccessor::SetWriteHook(
        *writer,
        [&](int, const void*, size_t, size_t) -> folly::coro::Task<int> {
            ++calls;
            co_return 1;
        });
    const char byte = 'x';
    folly::CancellationSource cancel;
    folly::ManualExecutor executor;
    auto task =
        folly::coro::co_withExecutor(
            &executor, writer->WriteAtAsync(0, &byte, 1, cancel.getToken()))
            .start();
    executor.drain();
    EXPECT_FALSE(task.isReady());
    cancel.requestCancellation();
    executor.drain();
    EXPECT_TRUE(task.isReady());
    ExpectCode([&] { std::move(task).get(); }, ErrorCode::FollyCancel);
    EXPECT_EQ(calls, 0);
    EXPECT_EQ(std::filesystem::file_size(Path()), 0);
}

TEST_F(FileWriterAsyncTest, InflightCancellationDrainsDirectBuffer) {
    const std::string data(19, 't');
    auto writer = PositionedFileWriter::Open(
        Path(),
        data.size() - 1,
        {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::DIRECT});
    folly::coro::Baton finish;
    bool submitted = false;
    bool completed = false;
    AsyncFileWriterTestAccessor::SetWriteHook(
        *writer,
        [&](int fd, const void* bytes, size_t size, size_t offset)
            -> folly::coro::Task<int> {
            submitted = true;
            EXPECT_FALSE((co_await folly::coro::co_current_cancellation_token)
                             .canBeCancelled());
            co_await finish;
            EXPECT_EQ(size, 4096);
            EXPECT_EQ(
                std::string(static_cast<const char*>(bytes), data.size() - 1),
                data.substr(1));
            EXPECT_EQ(static_cast<const char*>(bytes)[4095], 0);
            const auto result = pwrite(fd, bytes, size, offset);
            completed = true;
            co_return result < 0 ? -errno : static_cast<int>(result);
        });
    folly::CancellationSource cancel;
    folly::ManualExecutor executor;
    auto task =
        folly::coro::co_withExecutor(
            &executor,
            folly::coro::co_withCancellation(
                cancel.getToken(),
                writer->WriteAtAsync(0, data.data() + 1, data.size() - 1)))
            .start();
    executor.drain();
    EXPECT_TRUE(submitted);
    cancel.requestCancellation();
    executor.drain();
    EXPECT_FALSE(task.isReady());
    finish.post();
    executor.drain();
    EXPECT_TRUE(completed);
    EXPECT_TRUE(task.isReady());
    ExpectCode([&] { std::move(task).get(); }, ErrorCode::FollyCancel);
}

TEST_F(FileWriterAsyncTest, InflightFailureWinsConcurrentCancellation) {
    auto writer = PositionedFileWriter::Open(
        Path(),
        1,
        {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::BUFFERED});
    folly::CancellationSource cancel;
    AsyncFileWriterTestAccessor::SetWriteHook(
        *writer,
        [&](int, const void*, size_t, size_t) -> folly::coro::Task<int> {
            cancel.requestCancellation();
            co_return -ENOSPC;
        });
    const char byte = 'x';
    ExpectCode(
        [&] {
            blockingWait(writer->WriteAtAsync(0, &byte, 1, cancel.getToken()));
        },
        ErrorCode::FileWriteFailed);
}

TEST_F(FileWriterAsyncTest, ECanceledRequiresCancelledToken) {
    auto writer = PositionedFileWriter::Open(
        Path(),
        1,
        {io::Priority::LOW, AsyncFileIO::GetBackend(), Mode::BUFFERED});
    const char byte = 'x';
    for (bool request_cancel : {false, true}) {
        folly::CancellationSource cancel;
        AsyncFileWriterTestAccessor::SetWriteHook(
            *writer,
            [&](int, const void*, size_t, size_t) -> folly::coro::Task<int> {
                if (request_cancel) {
                    cancel.requestCancellation();
                }
                co_return -ECANCELED;
            });
        ExpectCode(
            [&] {
                blockingWait(
                    writer->WriteAtAsync(0, &byte, 1, cancel.getToken()));
            },
            request_cancel ? ErrorCode::FollyCancel
                           : ErrorCode::FileWriteFailed);
    }
}

TEST_F(FileWriterAsyncTest, BackendSelectionIsPinnedPerWriter) {
    AsyncFileIO::SetBackend(AsyncFileIO::Backend::Pool);
    auto pool = PositionedFileWriter::Open(
        Path("pool"), 1, {io::Priority::MIDDLE, AsyncFileIO::GetBackend()});
    AsyncFileIO::SetBackend(AsyncFileIO::Backend::IoUring);
    auto uring = PositionedFileWriter::Open(
        Path("uring"), 1, {io::Priority::MIDDLE, AsyncFileIO::GetBackend()});
    EXPECT_EQ(AsyncFileWriterTestAccessor::Backend(*pool),
              AsyncFileIO::Backend::Pool);
    EXPECT_EQ(AsyncFileWriterTestAccessor::Backend(*uring),
              AsyncFileIO::Backend::IoUring);
    EXPECT_FALSE(
        AsyncFileIO::GetInstance(AsyncFileIO::Backend::Pool).UsingIoUring());
    const char byte = 'a';
    blockingWait(pool->WriteAtAsync(0, &byte, 1));
    blockingWait(uring->WriteAtAsync(0, &byte, 1));
    pool->Finish();
    uring->Finish();
    EXPECT_EQ(Read("pool"), "a");
    EXPECT_EQ(Read("uring"), "a");
}

TEST_F(FileWriterAsyncTest, BackendConfigValidationDoesNotPublishInvalidState) {
    const auto [previous_mode, previous_size] = FileWriterConfig::Get();
    const auto restore = folly::makeGuard(
        [&] { FileWriterConfig::Configure(previous_mode, previous_size); });
    CDiskWriteConfig config{
        "buffered", 64, 0, {100000, 81920, 327680, -1, -1, -1}, "pool"};
    auto status = InitDiskFileWriterConfig(config);
    EXPECT_EQ(status.error_code, 0);
    if (status.error_code != 0) {
        free(const_cast<char*>(status.error_msg));
    }
    EXPECT_EQ(AsyncFileIO::GetBackend(), AsyncFileIO::Backend::Pool);
    config.backend = "io_uring";
    status = InitDiskFileWriterConfig(config);
    EXPECT_EQ(status.error_code, 0);
    if (status.error_code != 0) {
        free(const_cast<char*>(status.error_msg));
    }
    EXPECT_EQ(AsyncFileIO::GetBackend(), AsyncFileIO::Backend::IoUring);
    config.backend = "invalid";
    config.mode = "direct";
    config.nr_threads = 1;
    status = InitDiskFileWriterConfig(config);
    EXPECT_EQ(status.error_code, ErrorCode::ConfigInvalid);
    free(const_cast<char*>(status.error_msg));
    EXPECT_EQ(AsyncFileIO::GetBackend(), AsyncFileIO::Backend::IoUring);
    EXPECT_EQ(FileWriterConfig::Get().mode, Mode::BUFFERED);
    EXPECT_FALSE(LocalFileIOPool::GetInstance().GetExecutor());
}

TEST_F(FileWriterAsyncTest, PreCancelledWriteDoesNotSubmit) {
    auto writer = PositionedFileWriter::Open(
        Path(), 1, {io::Priority::MIDDLE, AsyncFileIO::GetBackend()});
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    const char byte = 'x';
    ExpectCode(
        [&] {
            blockingWait(writer->WriteAtAsync(0, &byte, 1, cancel.getToken()));
        },
        ErrorCode::FollyCancel);
    EXPECT_EQ(std::filesystem::file_size(Path()), 0);
}

TEST_F(FileWriterAsyncTest, SharedIndexTargetFinishesAfterAsyncWrites) {
    const std::string data(8192, 'z');
    IndexFileTarget target(Path(), data.size(), true, Mode::BUFFERED);
    target.Prepare(io::Priority::LOW);
    blockingWait(target.WriteAtAsync(4096, data.data() + 4096, 4096));
    blockingWait(target.WriteAtAsync(0, data.data(), 4096));
    folly::coro::blockingWait(target.FinishAsync({}));
    target.Commit();
    EXPECT_EQ(Read(), data);
    EXPECT_THROW(blockingWait(target.WriteAtAsync(0, data.data(), 1)),
                 SegcoreError);
}

}  // namespace
}  // namespace milvus::storage
