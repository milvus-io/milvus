// Copyright (C) 2019-2025 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#ifdef __linux__
#include <sys/resource.h>
#endif
#include <gtest/gtest.h>
#include <stdint.h>
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <memory>
#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "folly/ScopeGuard.h"
#include "common/ChunkTarget.h"
#include "common/OpContext.h"
#include "common/EasyAssert.h"
#include "gtest/gtest.h"
#include "storage/FileWriter.h"
#include "storage/MmapManager.h"
#include "storage/LoadSequence.h"
#include "storage/ThreadPool.h"
#include "test_utils/Constants.h"

using namespace milvus;
using namespace milvus::storage;

namespace milvus::storage {

class FileWriterTestAccessor {
 public:
    static void
    SetSyncFileDataHook(MmapChunkTarget& target, std::function<void()> hook) {
        SetSyncFileDataHook(*target.file_writer_, std::move(hook));
    }

    static bool
    ShouldFdatasyncOnFinish(const FileWriter& writer) {
        return writer.fdatasync_on_finish_ && !writer.use_direct_io_;
    }

    static void
    SetSyncFileDataHook(FileWriter& writer, std::function<void()> hook) {
        writer.sync_file_data_hook_for_test_ = [hook = std::move(hook)] {
            hook();
            return 0;
        };
    }

    static void
    SetSyncResultHook(FileWriter& writer, std::function<int()> hook) {
        writer.sync_file_data_hook_for_test_ = std::move(hook);
    }

    static void
    InvalidateFd(FileWriter& writer) {
        close(writer.fd_);
        writer.fd_ = -1;
    }
};

}  // namespace milvus::storage

class FileWriterTest : public testing::Test {
 protected:
    void
    SetUp() override {
        test_dir_ = std::filesystem::path(TestLocalPath) / "file_writer_test";
        std::filesystem::create_directories(test_dir_);
    }

    void
    TearDown() override {
        std::filesystem::remove_all(test_dir_);
        // Reset rate limiter to disabled ratios to avoid test interference
        auto& limiter = milvus::storage::io::WriteRateLimiter::GetInstance();
        limiter.Configure(/*refill_period_us*/ 100000,
                          /*avg_bps*/ 8192 * 10,
                          /*max_burst_bps*/ 8192 * 40,
                          /*high*/ -1,
                          /*middle*/ -1,
                          /*low*/ -1);
    }

    std::filesystem::path test_dir_;
    const size_t kBufferSize = 4096;  // 4KB buffer size
};

namespace {

std::string
ReadFile(const std::string& filename) {
    std::ifstream file(filename, std::ios::binary);
    return {std::istreambuf_iterator<char>(file),
            std::istreambuf_iterator<char>()};
}

}  // namespace

#ifdef __linux__
TEST_F(FileWriterTest, SharedWorkersDoNotInheritSubmitterNice) {
    using namespace std::chrono_literals;
    const int expected = getpriority(PRIO_PROCESS, 0);
    if (expected >= 19 || std::thread::hardware_concurrency() < 2) {
        GTEST_SKIP();
    }
    FileWriteWorkerPool pool;
    pool.SetWorker(1);
    auto submit_low = [&] {
        auto result = std::make_shared<std::promise<int>>();
        auto future = result->get_future();
        std::thread submitter([&] {
            ASSERT_EQ(setpriority(PRIO_PROCESS, 0, 19), 0);
            ASSERT_TRUE(pool.AddTask(
                [result] { result->set_value(getpriority(PRIO_PROCESS, 0)); }));
        });
        submitter.join();
        ASSERT_EQ(future.wait_for(5s), std::future_status::ready);
        EXPECT_EQ(future.get(), expected);
    };
    submit_low();

    // Grow while idle, then occupy one worker so the next submission
    // must run on the other one.
    pool.SetWorker(2);
    auto started = std::make_shared<std::promise<void>>();
    std::promise<void> release;
    auto gate = release.get_future().share();
    ASSERT_TRUE(pool.AddTask([started, gate] {
        started->set_value();
        gate.wait();
    }));
    EXPECT_EQ(started->get_future().wait_for(5s), std::future_status::ready);
    submit_low();
    release.set_value();
    pool.SetWorker(1);
    pool.SetWorker(0);
}
#endif

TEST_F(FileWriterTest, WriterDrainsPendingLoadsBySequenceWhenDisabled) {
    using namespace std::chrono_literals;
    OpContext older;
    OpContext newer;
    std::vector<int> order;
    std::promise<void> entered;
    std::promise<void> release;
    auto gate = release.get_future().share();
    FileWriteWorkerPool writer;
    writer.SetWorker(1);
    ASSERT_TRUE(writer.AddTask([&] {
        entered.set_value();
        gate.wait();
    }));
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);

    // Bind the source pool's group and submit across a worker boundary.
    ThreadPool source(1, "writer_source", /*order_loads_by_sequence=*/true);
    auto submit = [&](const OpContext& ctx, int id) {
        ScopedLoadSequence bind(&ctx, &source);
        return source
            .Submit([&, id] {
                return writer.AddTask([&, id] { order.push_back(id); });
            })
            .get();
    };
    ASSERT_TRUE(submit(newer, 3));
    ASSERT_TRUE(submit(older, 1));
    ASSERT_TRUE(submit(older, 2));

    auto disable = std::async(std::launch::async, [&] { writer.SetWorker(0); });
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (writer.HasPool() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_FALSE(writer.HasPool());
    EXPECT_FALSE(writer.AddTask([] {}));
    unblock.dismiss();
    release.set_value();
    disable.get();
    EXPECT_EQ(order, (std::vector<int>{1, 2, 3}));
}

TEST_F(FileWriterTest, ResizePreservesPendingSequenceWrites) {
    using namespace std::chrono_literals;
    if (std::thread::hardware_concurrency() < 2) {
        GTEST_SKIP();
    }
    std::promise<void> entered;
    std::promise<void> release;
    std::promise<void> pending;
    auto gate = release.get_future().share();
    FileWriteWorkerPool writer;
    writer.SetWorker(1);
    ASSERT_TRUE(writer.AddTask([&] {
        entered.set_value();
        gate.wait();
    }));
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
    ASSERT_TRUE(writer.AddTask([&] { pending.set_value(); }));

    // A new worker must pick up work queued before the resize, without
    // waiting for the blocked worker or moving submissions to a new pool.
    auto resize = std::async(std::launch::async, [&] {
        writer.SetWorker(1);
        writer.SetWorker(2);
    });
    EXPECT_EQ(pending.get_future().wait_for(5s), std::future_status::ready);
    unblock.dismiss();
    release.set_value();
    resize.get();
    writer.SetWorker(1);
    writer.SetWorker(0);
    EXPECT_FALSE(writer.HasPool());
}

TEST_F(FileWriterTest, WriteUsesPoolEnabledAfterOpen) {
    using namespace std::chrono_literals;
    auto& pool = FileWriteWorkerPool::GetInstance();
    pool.SetWorker(0);
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);
    const auto file = (test_dir_ / "enable_after_open").string();
    FileWriter writer(file);
    std::string data(FileWriter::GetBufferSize() + 1, 'x');

    std::promise<void> release;
    auto gate = release.get_future().share();
    pool.SetWorker(1);
    auto reset = folly::makeGuard([&] { pool.SetWorker(0); });
    // Occupy the only worker. A write larger than the buffer must queue.
    ASSERT_TRUE(pool.AddTask([gate] { gate.wait(); }));
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    std::promise<void> started;
    auto write = std::async(std::launch::async, [&] {
        started.set_value();
        writer.Write(data.data(), data.size());
    });
    started.get_future().wait();
    EXPECT_EQ(write.wait_for(200ms), std::future_status::timeout);
    unblock.dismiss();
    release.set_value();
    write.get();
    EXPECT_EQ(writer.Finish(), data.size());
    EXPECT_EQ(ReadFile(file), data);
}

TEST_F(FileWriterTest, SequenceWriterFallsBackAfterPoolDisabled) {
    auto& pool = FileWriteWorkerPool::GetInstance();
    pool.SetWorker(1);
    auto reset = folly::makeGuard([&] { pool.SetWorker(0); });
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);
    const auto file = (test_dir_ / "fallback").string();
    FileWriter writer(file);
    pool.SetWorker(0);
    std::string data(FileWriter::GetBufferSize() + 1, 'x');
    writer.Write(data.data(), data.size());
    EXPECT_EQ(writer.Finish(), data.size());
    EXPECT_EQ(ReadFile(file), data);
}

// Test basic file writing functionality with buffered IO
TEST_F(FileWriterTest, BasicWriteWithBufferedIO) {
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);

    std::string filename = (test_dir_ / "basic_write.txt").string();
    FileWriter writer(filename);

    std::string test_data = "Hello, World!";
    writer.Write(test_data.data(), test_data.size());
    writer.Finish();

    // Verify file contents
    std::ifstream file(filename, std::ios::binary);
    std::string content((std::istreambuf_iterator<char>(file)),
                        std::istreambuf_iterator<char>());
    EXPECT_EQ(content, test_data);
}

TEST_F(FileWriterTest, FinishRetriesOnlyInterruptedSyncs) {
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);
    for (int final_error : {0, EIO}) {
        FileWriter writer((test_dir_ / "sync_retry").string());
        writer.SetFdatasyncOnFinish();
        writer.Write("x", 1);
        int attempts = 0;
        FileWriterTestAccessor::SetSyncResultHook(writer, [&] {
            errno = ++attempts <= 2 ? EINTR : final_error;
            return errno == 0 ? 0 : -1;
        });
        if (final_error == 0) {
            EXPECT_EQ(writer.Finish(), 1);
        } else {
            EXPECT_THROW(writer.Finish(), std::exception);
        }
        EXPECT_EQ(attempts, 3);
    }
}

TEST_F(FileWriterTest, FinishWithFdatasyncWriteback) {
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);

    std::string filename = (test_dir_ / "fdatasync_writeback.txt").string();
    FileWriter writer(filename);
    writer.SetFdatasyncOnFinish();
    EXPECT_TRUE(FileWriterTestAccessor::ShouldFdatasyncOnFinish(writer));

    std::string test_data(kBufferSize + 17, 'x');
    writer.Write(test_data.data(), test_data.size());
    writer.Finish();

    EXPECT_EQ(ReadFile(filename), test_data);
}

TEST_F(FileWriterTest, FinishSkipsFdatasyncWritebackWithDirectIO) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename =
        (test_dir_ / "direct_io_skips_fdatasync.txt").string();
    FileWriter writer(filename);
    writer.SetFdatasyncOnFinish();
    EXPECT_FALSE(FileWriterTestAccessor::ShouldFdatasyncOnFinish(writer));

    std::string test_data(kBufferSize + 17, 'x');
    writer.Write(test_data.data(), test_data.size());
    writer.Finish();

    EXPECT_EQ(ReadFile(filename), test_data);
}

TEST_F(FileWriterTest, FinishKeepsFdatasyncInWriterPool) {
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);
    FileWriteWorkerPool::GetInstance().Configure(1);

    for (bool has_tail_flush : {false, true}) {
        SCOPED_TRACE(has_tail_flush ? "with tail flush" : "without tail flush");

        auto first_filename =
            (test_dir_ /
             (has_tail_flush ? "sync_with_tail" : "sync_without_tail"))
                .string();
        FileWriter first_writer(first_filename);
        first_writer.SetFdatasyncOnFinish();
        std::string first_data(
            has_tail_flush ? kBufferSize + 1 : kBufferSize * 2, 'x');
        first_writer.Write(first_data.data(), first_data.size());

        std::promise<void> sync_started;
        auto sync_started_future = sync_started.get_future();
        std::promise<void> release_sync;
        auto release_sync_future = release_sync.get_future().share();
        FileWriterTestAccessor::SetSyncFileDataHook(
            first_writer, [&sync_started, release_sync_future]() {
                sync_started.set_value();
                release_sync_future.wait();
            });

        auto first_finish = std::async(std::launch::async, [&first_writer]() {
            return first_writer.Finish();
        });
        sync_started_future.wait();

        auto second_filename =
            (test_dir_ /
             (has_tail_flush ? "second_with_tail" : "second_without_tail"))
                .string();
        FileWriter second_writer(second_filename);
        std::string second_data(kBufferSize, 'y');
        second_writer.Write(second_data.data(), second_data.size());
        auto second_finish = std::async(std::launch::async, [&second_writer]() {
            return second_writer.Finish();
        });

        EXPECT_EQ(second_finish.wait_for(std::chrono::seconds(1)),
                  std::future_status::timeout);

        release_sync.set_value();
        EXPECT_EQ(first_finish.get(), first_data.size());
        EXPECT_EQ(second_finish.get(), second_data.size());
    }

    FileWriteWorkerPool::GetInstance().Configure(0);
}

TEST_F(FileWriterTest, FinishPropagatesPooledSyncFailure) {
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);
    FileWriteWorkerPool::GetInstance().Configure(1);

    std::string filename = (test_dir_ / "pooled_sync_failure.txt").string();
    FileWriter writer(filename);
    writer.SetFdatasyncOnFinish();
    std::string test_data(kBufferSize * 2, 'x');
    writer.Write(test_data.data(), test_data.size());
    FileWriterTestAccessor::SetSyncFileDataHook(
        writer, []() { throw std::runtime_error("injected sync failure"); });

    EXPECT_THROW(writer.Finish(), std::runtime_error);

    FileWriteWorkerPool::GetInstance().Configure(0);
}

TEST_F(FileWriterTest, WritePropagatesPooledFailure) {
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);
    FileWriter::SetBufferSize(kBufferSize);
    FileWriteWorkerPool::GetInstance().Configure(1);

    std::string filename = (test_dir_ / "pooled_write_failure.txt").string();
    FileWriter writer(filename);
    FileWriterTestAccessor::InvalidateFd(writer);
    std::string test_data(kBufferSize * 2, 'x');

    EXPECT_THROW(writer.Write(test_data.data(), test_data.size()),
                 std::runtime_error);

    FileWriteWorkerPool::GetInstance().Configure(0);
}

// A failed write closes the file and frees the aligned buffer, so a caller
// that swallows the error and keeps writing used to copy into freed memory on
// the fast path. It must get an error instead.
TEST_F(FileWriterTest, WriteAfterFailedWriteIsRejected) {
    if (!std::filesystem::exists("/dev/full")) {
        GTEST_SKIP() << "/dev/full is not available on this platform";
    }
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);
    FileWriter::SetBufferSize(kBufferSize);

    // /dev/full is seekable and fails every write with ENOSPC
    FileWriter writer("/dev/full");
    std::vector<char> data(kBufferSize * 4, 'x');
    EXPECT_THROW(writer.Write(data.data(), data.size()), std::runtime_error);

    // small enough to take the fast path into the freed buffer
    std::vector<char> small(16, 'y');
    EXPECT_THROW(writer.Write(small.data(), small.size()), std::runtime_error);
}

// With an empty buffer Finish() used to skip the flush and return the stale
// file size of a writer whose data never reached the file.
TEST_F(FileWriterTest, FinishAfterFailedWriteIsRejected) {
    if (!std::filesystem::exists("/dev/full")) {
        GTEST_SKIP() << "/dev/full is not available on this platform";
    }
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);
    FileWriter::SetBufferSize(kBufferSize);

    FileWriter writer("/dev/full");
    std::vector<char> data(kBufferSize * 4, 'x');
    EXPECT_THROW(writer.Write(data.data(), data.size()), std::runtime_error);
    EXPECT_THROW(writer.Finish(), std::runtime_error);
}

// Same on the writer pool path, where the failing write runs on a pool
// thread: the writer it leaves behind must reject the next Write() or
// Finish() as well.
TEST_F(FileWriterTest, WriteAfterFailedPooledWriteIsRejected) {
    if (!std::filesystem::exists("/dev/full")) {
        GTEST_SKIP() << "/dev/full is not available on this platform";
    }
    FileWriteWorkerPool::GetInstance().Configure(1);
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);
    FileWriter::SetBufferSize(kBufferSize);

    {
        FileWriter writer("/dev/full");
        std::vector<char> data(kBufferSize * 4, 'x');
        EXPECT_THROW(writer.Write(data.data(), data.size()),
                     std::runtime_error);
        std::vector<char> small(16, 'y');
        EXPECT_THROW(writer.Write(small.data(), small.size()),
                     std::runtime_error);
    }
    {
        FileWriter writer("/dev/full");
        std::vector<char> data(kBufferSize * 4, 'x');
        EXPECT_THROW(writer.Write(data.data(), data.size()),
                     std::runtime_error);
        EXPECT_THROW(writer.Finish(), std::runtime_error);
    }

    FileWriteWorkerPool::GetInstance().Configure(0);
}

TEST_F(FileWriterTest, MmapChunkTargetWithWriteback) {
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);
    auto& manager = MmapManager::GetInstance();
    const bool previous = manager.IsWritebackEnabled();
    auto restore =
        folly::makeGuard([&] { manager.SetWritebackEnabled(previous); });
    manager.SetWritebackEnabled(true);
    int syncs = 0;

    std::string filename = (test_dir_ / "mmap_chunk_target").string();
    MmapChunkTarget target(filename,
                           /*populate=*/false,
                           kBufferSize,
                           io::Priority::LOW);

    FileWriterTestAccessor::SetSyncFileDataHook(target, [&] { ++syncs; });
    manager.SetWritebackEnabled(false);
    MmapChunkTarget second((test_dir_ / "writeback_off").string(),
                           false,
                           kBufferSize,
                           io::Priority::LOW);
    FileWriterTestAccessor::SetSyncFileDataHook(second, [&] { ++syncs; });

    std::string test_data = "mmap writeback";
    target.write(test_data.data(), test_data.size());
    auto* data = target.release();
    EXPECT_EQ(syncs, 1);
    manager.SetWritebackEnabled(true);
    second.write(test_data.data(), test_data.size());
    ASSERT_NE(second.release(), nullptr);
    EXPECT_EQ(syncs, 1);
    ASSERT_NE(data, nullptr);
    EXPECT_EQ(std::string(data, test_data.size()), test_data);
    target.TransferOwnership();

    EXPECT_EQ(munmap(data, kBufferSize), 0);
    EXPECT_EQ(unlink(filename.c_str()), 0);
}

TEST_F(FileWriterTest, MmapChunkTargetCleansUpFileWhenReleaseFails) {
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);

    std::string filename = (test_dir_ / "mmap_release_failure").string();
    {
        MmapChunkTarget target(filename,
                               /*populate=*/false,
                               /*cap=*/0,
                               io::Priority::LOW);
        ASSERT_TRUE(std::filesystem::exists(filename));
        EXPECT_ANY_THROW(target.release());
    }

    EXPECT_FALSE(std::filesystem::exists(filename));
}

// Test basic file writing functionality with direct IO
TEST_F(FileWriterTest, BasicWriteWithDirectIO) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename = (test_dir_ / "basic_write.txt").string();
    FileWriter writer(filename);

    std::string test_data = "Hello, World!";
    writer.Write(test_data.data(), test_data.size());
    writer.Finish();

    // Verify file contents
    std::ifstream file(filename, std::ios::binary);
    std::string content((std::istreambuf_iterator<char>(file)),
                        std::istreambuf_iterator<char>());
    EXPECT_EQ(content, test_data);
}

// Test writing data with size exactly equal to buffer size
TEST_F(FileWriterTest, ExactBufferSizeWriteWithDirectIO) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename = (test_dir_ / "exact_buffer.txt").string();
    FileWriter writer(filename);

    std::vector<char> exact_buffer_data(kBufferSize);
    std::generate(
        exact_buffer_data.begin(), exact_buffer_data.end(), std::rand);

    writer.Write(exact_buffer_data.data(), exact_buffer_data.size());
    writer.Finish();

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());
    EXPECT_EQ(read_data, exact_buffer_data);
}

// Test writing data size with multiple of buffer size
TEST_F(FileWriterTest, MultipleOfBufferSizeWriteWithDirectIO) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename = (test_dir_ / "multiple_of_buffer_size.txt").string();
    FileWriter writer(filename);

    std::vector<char> data(kBufferSize * 5);
    std::generate(data.begin(), data.end(), std::rand);
    writer.Write(data.data(), data.size());
    writer.Finish();

    // Verify file contents
    std::ifstream file(filename, std::ios::binary);
    std::vector<char> content((std::istreambuf_iterator<char>(file)),
                              std::istreambuf_iterator<char>());
    EXPECT_EQ(content, std::vector<char>(data.begin(), data.end()));
}

// Test writing data size with unaligned to buffer size
TEST_F(FileWriterTest, UnalignedToBufferSizeWriteWithDirectIO) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename =
        (test_dir_ / "unaligned_to_buffer_size.txt").string();
    FileWriter writer(filename);

    std::vector<char> large_data(kBufferSize * 2 + 17);
    std::generate(large_data.begin(), large_data.end(), std::rand);
    writer.Write(large_data.data(), large_data.size());
    writer.Finish();

    // Verify file contents
    std::ifstream file(filename, std::ios::binary);
    std::vector<char> content((std::istreambuf_iterator<char>(file)),
                              std::istreambuf_iterator<char>());
    EXPECT_EQ(content, std::vector<char>(large_data.begin(), large_data.end()));
}

// Test writing data with direct IO without finishing
TEST_F(FileWriterTest, WriteWithoutFinishWithDirectIO) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::vector<char> data(kBufferSize * 2 + 10);
    std::generate(data.begin(), data.end(), std::rand);
    std::string filename = (test_dir_ / "write_without_finish.txt").string();
    {
        FileWriter writer(filename);
        writer.Write(data.data(), data.size());
    }

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> content((std::istreambuf_iterator<char>(file)),
                              std::istreambuf_iterator<char>());

    EXPECT_NE(content.size(), data.size());
    EXPECT_EQ(content.size(), kBufferSize * 2);
    EXPECT_NE(content, std::vector<char>(data.begin(), data.end()));
    EXPECT_EQ(content,
              std::vector<char>(data.begin(), data.begin() + kBufferSize * 2));
}

// Test writing data with size slightly less than buffer size
TEST_F(FileWriterTest, SlightlyLessThanBufferSizeWriteWithDirectIO) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename = (test_dir_ / "slightly_less.txt").string();
    FileWriter writer(filename);

    std::vector<char> data(kBufferSize - 1);
    std::generate(data.begin(), data.end(), std::rand);

    writer.Write(data.data(), data.size());
    writer.Finish();

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());
    EXPECT_EQ(read_data, data);
}

// Test writing data with multiple small chunks with direct IO
TEST_F(FileWriterTest, MultipleSmallChunksWriteWithBufferedIO) {
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);

    std::string filename =
        (test_dir_ / "multiple_small_chunks_buffered.txt").string();
    FileWriter writer(filename);

    const int num_chunks = 100;
    const size_t chunk_size = 10;  // 10 bytes per chunk
    std::vector<std::vector<char>> chunks(num_chunks,
                                          std::vector<char>(chunk_size));

    for (auto& chunk : chunks) {
        std::generate(chunk.begin(), chunk.end(), std::rand);
        writer.Write(chunk.data(), chunk.size());
    }
    writer.Finish();

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());

    std::vector<char> expected_data;
    for (const auto& chunk : chunks) {
        expected_data.insert(expected_data.end(), chunk.begin(), chunk.end());
    }
    EXPECT_EQ(read_data, expected_data);
}

// Test writing data with multiple small chunks with direct IO
TEST_F(FileWriterTest, MultipleSmallChunksWriteWithDirectIO) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename =
        (test_dir_ / "multiple_small_chunks_direct.txt").string();
    FileWriter writer(filename);

    const int num_chunks = 100;
    const size_t chunk_size = 10;  // 10 bytes per chunk
    std::vector<std::vector<char>> chunks(num_chunks,
                                          std::vector<char>(chunk_size));

    for (auto& chunk : chunks) {
        std::generate(chunk.begin(), chunk.end(), std::rand);
        writer.Write(chunk.data(), chunk.size());
    }
    writer.Finish();

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());

    std::vector<char> expected_data;
    for (const auto& chunk : chunks) {
        expected_data.insert(expected_data.end(), chunk.begin(), chunk.end());
    }
    EXPECT_EQ(read_data, expected_data);
}

// Test writing memory address aligned data
TEST_F(FileWriterTest, MemoryAddressAlignedDataWriteWithDirectIO) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename = (test_dir_ / "aligned_write.txt").string();
    FileWriter writer(filename);

    // Create 4KB aligned data using aligned_alloc
    void* aligned_data = std::aligned_alloc(4096, kBufferSize);
    ASSERT_NE(aligned_data, nullptr);
    std::generate(static_cast<char*>(aligned_data),
                  static_cast<char*>(aligned_data) + kBufferSize,
                  std::rand);

    writer.Write(aligned_data, kBufferSize);
    writer.Finish();

    // Verify file contents
    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());
    EXPECT_EQ(
        read_data,
        std::vector<char>(static_cast<char*>(aligned_data),
                          static_cast<char*>(aligned_data) + kBufferSize));

    // Clean up aligned memory
    free(aligned_data);
}

// Test writing empty data
TEST_F(FileWriterTest, EmptyDataWriteWithDirectIO) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename = (test_dir_ / "empty_write.txt").string();
    FileWriter writer(filename);

    writer.Write(nullptr, 0);
    writer.Finish();

    // Verify file is empty
    std::ifstream file(filename, std::ios::binary);
    EXPECT_EQ(file.tellg(), 0);
}

// Test concurrent writes to different files
TEST_F(FileWriterTest, ConcurrentWritesWithDirectIO) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    const int num_threads = 4;
    std::vector<std::thread> threads;
    std::vector<std::string> filenames;

    filenames.reserve(num_threads);
    for (int i = 0; i < num_threads; ++i) {
        filenames.emplace_back(
            (test_dir_ / ("concurrent_" + std::to_string(i) + ".txt"))
                .string());
    }

    threads.reserve(num_threads);
    for (int i = 0; i < num_threads; ++i) {
        threads.emplace_back([&, i]() {
            FileWriter writer(filenames[i]);
            std::string test_data = "Thread " + std::to_string(i) + " data";
            writer.Write(test_data.data(), test_data.size());
            writer.Finish();
        });
    }

    for (auto& thread : threads) {
        thread.join();
    }

    // Verify all files
    for (int i = 0; i < num_threads; ++i) {
        std::ifstream file(filenames[i], std::ios::binary);
        std::string content((std::istreambuf_iterator<char>(file)),
                            std::istreambuf_iterator<char>());
        EXPECT_EQ(content, "Thread " + std::to_string(i) + " data");
    }
}

// Test error handling for invalid file path
TEST_F(FileWriterTest, InvalidFilePathWithDirectIO) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string invalid_path = "/invalid/path/file.txt";
    EXPECT_THROW(FileWriter writer(invalid_path), std::runtime_error);
}

// Test writing to a file that already exists
TEST_F(FileWriterTest, ExistingFileWithDirectIO) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename = (test_dir_ / "existing.txt").string();

    // Create initial file
    {
        FileWriter writer(filename);
        std::string initial_data = "Initial data";
        writer.Write(initial_data.data(), initial_data.size());
        writer.Finish();
    }

    // Write to the same file again
    FileWriter writer(filename);
    std::string new_data = "New data";
    writer.Write(new_data.data(), new_data.size());
    writer.Finish();

    // Verify file contains new data
    std::ifstream file(filename, std::ios::binary);
    std::string content((std::istreambuf_iterator<char>(file)),
                        std::istreambuf_iterator<char>());
    EXPECT_EQ(content, new_data);
}

TEST_F(FileWriterTest, PositionedWriterBufferedWritesOutOfOrder) {
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);

    std::string filename =
        (test_dir_ / "positioned_buffered_out_of_order.txt").string();
    std::vector<char> data(kBufferSize * 3 + 17);
    std::generate(data.begin(), data.end(), std::rand);

    {
        PositionedFileWriter writer(filename, data.size());
        writer.WriteAt(kBufferSize * 2, data.data() + kBufferSize * 2, 17);
        writer.WriteAt(0, data.data(), kBufferSize);
        writer.WriteAt(kBufferSize, data.data() + kBufferSize, kBufferSize);
        writer.WriteAt(kBufferSize * 2 + 17,
                       data.data() + kBufferSize * 2 + 17,
                       kBufferSize);
        writer.Finish();
    }

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());
    EXPECT_EQ(read_data, data);
}

TEST_F(FileWriterTest, PositionedWriterDirectIOHandlesUnalignedInputAndTail) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename =
        (test_dir_ / "positioned_direct_unaligned_tail.txt").string();
    std::vector<char> storage(kBufferSize * 2 + 18);
    std::generate(storage.begin(), storage.end(), std::rand);
    auto* data = storage.data() + 1;
    const size_t data_size = kBufferSize * 2 + 17;

    {
        PositionedFileWriter writer(filename, data_size);
        writer.WriteAt(kBufferSize, data + kBufferSize, kBufferSize);
        writer.WriteAt(0, data, kBufferSize);
        writer.WriteAt(kBufferSize * 2, data + kBufferSize * 2, 17);
        writer.Finish();
    }

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());
    ASSERT_EQ(read_data.size(), data_size);
    EXPECT_EQ(read_data, std::vector<char>(data, data + data_size));
}

TEST_F(FileWriterTest, PositionedWriterDirectIORejectsUnalignedOffset) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename =
        (test_dir_ / "positioned_direct_unaligned_offset.txt").string();
    std::vector<char> data(kBufferSize);

    PositionedFileWriter writer(filename, data.size());
    EXPECT_THROW(writer.WriteAt(1, data.data(), data.size()),
                 std::runtime_error);
}

TEST_F(FileWriterTest, PositionedWriterDirectIORejectsMiddleUnalignedWrite) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename =
        (test_dir_ / "positioned_direct_middle_tail.txt").string();
    std::vector<char> data(kBufferSize * 2 + 17);

    PositionedFileWriter writer(filename, data.size());
    EXPECT_THROW(writer.WriteAt(kBufferSize, data.data(), 17),
                 std::runtime_error);
}

TEST_F(FileWriterTest, PositionedWriterKeepsFileOpenAfterWriteAtError) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename =
        (test_dir_ / "positioned_direct_error_recovery.txt").string();
    std::vector<char> data(kBufferSize * 2);
    std::generate(data.begin(), data.end(), std::rand);

    {
        PositionedFileWriter writer(filename, data.size());
        EXPECT_THROW(writer.WriteAt(kBufferSize, data.data(), 17),
                     std::runtime_error);
        writer.WriteAt(0, data.data(), kBufferSize);
        writer.WriteAt(kBufferSize, data.data() + kBufferSize, kBufferSize);
        writer.Finish();
    }

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());
    ASSERT_EQ(read_data.size(), data.size());
    EXPECT_EQ(read_data, data);
}

TEST_F(FileWriterTest, PositionedWriterDirectIOSupportsConcurrentWrites) {
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename =
        (test_dir_ / "positioned_direct_concurrent.txt").string();
    std::vector<char> data(kBufferSize * 8);
    std::generate(data.begin(), data.end(), std::rand);

    {
        PositionedFileWriter writer(filename, data.size());
        std::vector<std::thread> threads;
        for (size_t i = 0; i < 8; ++i) {
            threads.emplace_back([&, i]() {
                writer.WriteAt(i * kBufferSize,
                               data.data() + i * kBufferSize,
                               kBufferSize);
            });
        }
        for (auto& thread : threads) {
            thread.join();
        }
        writer.Finish();
    }

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());
    EXPECT_EQ(read_data, data);
}

// Test rate limiter basic behavior: alignment and refill period
TEST_F(FileWriterTest, RateLimiterAlignmentAndPeriods) {
    using milvus::storage::io::Priority;
    using milvus::storage::io::WriteRateLimiter;

    // Configure: 100ms period, 8KB per period avg, 32KB burst, ratios enabled
    auto& limiter = WriteRateLimiter::GetInstance();
    limiter.Configure(/*refill_period_us*/ 100000,
                      /*avg_bps*/ 8192 * 10,        // 8KB per 100ms
                      /*max_burst_bps*/ 8192 * 40,  // 32KB burst
                      /*high*/ 1,
                      /*middle*/ 1,
                      /*low*/ 1);

    // Wait one period to accumulate credits
    std::this_thread::sleep_for(std::chrono::milliseconds(120));

    // Request 8KB with 4KB alignment → expect a multiple of 4KB, <= 8KB
    size_t allowed = limiter.Acquire(/*bytes*/ 8192,
                                     /*alignment*/ 4096,
                                     /*priority*/ Priority::MIDDLE);
    EXPECT_GT(allowed, 0u);
    EXPECT_LE(allowed, static_cast<size_t>(8192));
    EXPECT_EQ(allowed % 4096, 0u);
}

// Test that buffered IO path writes correct data under throttling (no overlap)
TEST_F(FileWriterTest, FileWriterBufferedRateLimitedWriteCorrectness) {
    using milvus::storage::io::Priority;
    using milvus::storage::io::WriteRateLimiter;

    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);

    // Configure limiter to force multiple internal chunks
    auto& limiter = WriteRateLimiter::GetInstance();
    limiter.Configure(/*refill_period_us*/ 50000,   // 50ms
                      /*avg_bps*/ 4096 * 20,        // 4KB per 50ms
                      /*max_burst_bps*/ 4096 * 80,  // 16KB burst
                      /*high*/ 1,
                      /*middle*/ 1,
                      /*low*/ 1);

    // Prepare data larger than a few chunks
    const size_t total_size = 12 * 4096;
    std::vector<char> data(total_size);
    std::generate(data.begin(), data.end(), std::rand);

    std::string filename = (test_dir_ / "buffered_rate_limited.txt").string();
    {
        FileWriter writer(filename, Priority::MIDDLE);
        writer.Write(data.data(), data.size());
        writer.Finish();
    }

    // Verify file contents match exactly
    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());
    EXPECT_EQ(read_data.size(), data.size());
    EXPECT_EQ(read_data, data);
}

// Test that priority ratio impacts allowance (HIGH > MIDDLE)
TEST_F(FileWriterTest, RateLimiterPriorityRatioEffect) {
    using milvus::storage::io::Priority;
    using milvus::storage::io::WriteRateLimiter;

    auto& limiter = WriteRateLimiter::GetInstance();
    // 100ms period, 8KB per period, 32KB burst
    limiter.Configure(/*refill_period_us*/ 100000,
                      /*avg_bps*/ 8192 * 10,
                      /*max_burst_bps*/ 8192 * 40,
                      /*high*/ 2,
                      /*middle*/ 1,
                      /*low*/ 1);

    // Accumulate two periods of credits
    std::this_thread::sleep_for(std::chrono::milliseconds(220));

    // Request with same bytes and alignment; HIGH should allow more than MIDDLE
    size_t req = 8 * 4096;  // divisible by 4KB
    size_t mid = limiter.Acquire(req, 4096, Priority::MIDDLE);

    // Reset time/credits by waiting again for comparable conditions
    std::this_thread::sleep_for(std::chrono::milliseconds(220));
    size_t hig = limiter.Acquire(req, 4096, Priority::HIGH);

    EXPECT_GT(hig, mid);
    EXPECT_EQ(mid % 4096, 0u);
    EXPECT_EQ(hig % 4096, 0u);
}

// Test config FileWriterConfig with very small buffer size
TEST_F(FileWriterTest, SmallBufferSizeWriteWithDirectIO) {
    const size_t small_buffer_size = 64;  // 64 bytes
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(small_buffer_size);
    auto real_buffer_size = FileWriter::GetBufferSize();
    EXPECT_EQ(real_buffer_size, kBufferSize);
}

// Test config FileWriterConfig with unaligned buffer size
TEST_F(FileWriterTest, UnalignedBufferSizeWriteWithDirectIO) {
    const size_t unaligned_buffer_size = kBufferSize + 1;  // Not aligned to 4KB
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(unaligned_buffer_size);
    auto real_buffer_size = FileWriter::GetBufferSize();
    EXPECT_EQ(real_buffer_size, 2 * kBufferSize);
}

// Test config FileWriterConfig with zero buffer size
TEST_F(FileWriterTest, ZeroBufferSizeWriteWithDirectIO) {
    const size_t zero_buffer_size = 0;
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(zero_buffer_size);
    auto real_buffer_size = FileWriter::GetBufferSize();
    EXPECT_EQ(real_buffer_size, kBufferSize);
}

// Test config FileWriterConfig with very large buffer size
TEST_F(FileWriterTest, LargeBufferSizeWriteWithDirectIO) {
    const size_t large_buffer_size = 1024 * 1024;  // 1MB
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(large_buffer_size);

    std::string filename = (test_dir_ / "large_buffer.txt").string();
    FileWriter writer(filename);

    std::vector<char> data(2 * large_buffer_size + 1);
    std::generate(data.begin(), data.end(), std::rand);
    writer.Write(data.data(), data.size());
    writer.Finish();

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());
    EXPECT_EQ(read_data, std::vector<char>(data.begin(), data.end()));
}

// Tese config FileWriterConfig with unknown mode
TEST_F(FileWriterTest, UnknownModeWriteWithDirectIO) {
    uint8_t mode = 2;
    EXPECT_NO_THROW({
        FileWriter::SetMode(static_cast<FileWriter::WriteMode>(mode));
        FileWriter::SetBufferSize(kBufferSize);
    });
}

TEST_F(FileWriterTest, HalfAlignedDataWriteWithDirectIO) {
    const size_t aligned_buffer_size = 2 * kBufferSize;
    std::string filename = (test_dir_ / "half_aligned_buffer.txt").string();
    FileWriter writer(filename);

    char* aligned_buffer = static_cast<char*>(
        std::aligned_alloc(kBufferSize, aligned_buffer_size));
    ASSERT_NE(aligned_buffer, nullptr);

    const size_t first_half_size = kBufferSize / 2;
    const size_t rest_size = aligned_buffer_size - first_half_size;
    writer.Write(aligned_buffer, first_half_size);
    writer.Write(aligned_buffer + first_half_size, rest_size);
    writer.Finish();

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());
    EXPECT_EQ(read_data,
              std::vector<char>(aligned_buffer,
                                aligned_buffer + aligned_buffer_size));

    free(aligned_buffer);
}

// Test writing data with alternating large and small chunks
TEST_F(FileWriterTest, AlternatingChunksWriteWithDirectIO) {
    std::string filename = (test_dir_ / "alternating_chunks.txt").string();
    FileWriter writer(filename);

    const int num_chunks = 10;
    std::vector<std::vector<char>> chunks;

    for (int i = 0; i < num_chunks; ++i) {
        size_t chunk_size = (i % 2 == 0) ? kBufferSize * 2 : 10;
        std::vector<char> chunk(chunk_size);
        std::generate(chunk.begin(), chunk.end(), std::rand);
        chunks.push_back(chunk);
        writer.Write(chunk.data(), chunk.size());
    }
    writer.Finish();

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());

    std::vector<char> expected_data;
    for (const auto& chunk : chunks) {
        expected_data.insert(expected_data.end(), chunk.begin(), chunk.end());
    }
    EXPECT_EQ(read_data, expected_data);
}

// Test writing data with very large file size
TEST_F(FileWriterTest, VeryLargeFileWriteWithDirectIO) {
    std::string filename = (test_dir_ / "very_large_file.txt").string();
    FileWriter writer(filename);

    const size_t large_size = 100 * 1024 * 1024;  // 100MB
    const size_t alignment = 4096;                // 4KB alignment
    char* aligned_data =
        static_cast<char*>(std::aligned_alloc(alignment, large_size));
    ASSERT_NE(aligned_data, nullptr);
    std::generate(aligned_data, aligned_data + large_size, std::rand);

    writer.Write(aligned_data, large_size);
    writer.Finish();

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());
    EXPECT_EQ(read_data.size(), large_size);
    EXPECT_EQ(std::memcmp(read_data.data(), aligned_data, large_size), 0);

    free(aligned_data);
}

// Test writing data with different buffer sizes in the same file
TEST_F(FileWriterTest, MixedBufferSizesWriteWithDirectIO) {
    std::string filename = (test_dir_ / "mixed_buffer_sizes.txt").string();
    FileWriter writer(filename);

    std::vector<size_t> chunk_sizes = {
        10,               // Very small
        kBufferSize - 1,  // Slightly less than buffer
        kBufferSize,      // Exact buffer size
        kBufferSize + 1,  // Slightly more than buffer
        kBufferSize * 2,  // Double buffer size
        kBufferSize * 10  // Much larger than buffer
    };

    std::vector<std::vector<char>> chunks;
    for (size_t size : chunk_sizes) {
        std::vector<char> chunk(size);
        std::generate(chunk.begin(), chunk.end(), std::rand);
        chunks.push_back(chunk);
        writer.Write(chunk.data(), chunk.size());
    }
    writer.Finish();

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());

    std::vector<char> expected_data;
    for (const auto& chunk : chunks) {
        expected_data.insert(expected_data.end(), chunk.begin(), chunk.end());
    }
    EXPECT_EQ(read_data, expected_data);
}

// Test multi-threaded writing to different files
TEST_F(FileWriterTest, MultiThreadedWriteWithDirectIO) {
    const int num_threads = 4;
    const size_t data_size_per_thread = 50 * 1024 * 1024;  // 50MB per thread
    std::vector<std::thread> threads;
    std::vector<std::string> filenames;
    std::vector<std::vector<char>> test_data;

    // Prepare filenames and test data
    for (int i = 0; i < num_threads; ++i) {
        filenames.push_back(
            (test_dir_ / ("multi_thread_" + std::to_string(i) + ".txt"))
                .string());
        test_data.emplace_back(data_size_per_thread);
        std::generate(test_data[i].begin(), test_data[i].end(), std::rand);
    }

    // Launch threads
    threads.reserve(num_threads);
    for (int i = 0; i < num_threads; ++i) {
        threads.emplace_back([&, i]() {
            FileWriter writer(filenames[i]);
            writer.Write(test_data[i].data(), test_data[i].size());
            writer.Finish();
        });
    }

    // Wait for all threads to complete
    for (auto& thread : threads) {
        thread.join();
    }

    // Verify all files
    for (int i = 0; i < num_threads; ++i) {
        std::ifstream file(filenames[i], std::ios::binary);
        std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                    std::istreambuf_iterator<char>());
        EXPECT_EQ(read_data.size(), data_size_per_thread);
        EXPECT_EQ(read_data, test_data[i]);
    }
}

// Test executor-based asynchronous writes
TEST_F(FileWriterTest, ExecutorBasedAsyncWrites) {
    // Set up executor with 2 threads
    FileWriteWorkerPool::GetInstance().Configure(2);
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);

    std::string filename = (test_dir_ / "executor_async.txt").string();
    FileWriter writer(filename);

    // Write multiple chunks
    const int num_chunks = 10;
    const size_t chunk_size = 1024;
    std::vector<std::vector<char>> chunks(num_chunks,
                                          std::vector<char>(chunk_size));

    for (auto& chunk : chunks) {
        std::generate(chunk.begin(), chunk.end(), std::rand);
        writer.Write(chunk.data(), chunk.size());
    }
    writer.Finish();

    // Verify file contents
    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());

    std::vector<char> expected_data;
    for (const auto& chunk : chunks) {
        expected_data.insert(expected_data.end(), chunk.begin(), chunk.end());
    }
    EXPECT_EQ(read_data, expected_data);
}

// Test executor-based asynchronous writes with direct IO
TEST_F(FileWriterTest, ExecutorBasedAsyncWritesWithDirectIO) {
    // Set up executor with 2 threads
    FileWriteWorkerPool::GetInstance().Configure(2);
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(kBufferSize);

    std::string filename = (test_dir_ / "executor_async_direct.txt").string();
    FileWriter writer(filename);

    // Write multiple chunks asynchronously
    const int num_chunks = 10;
    const size_t chunk_size = kBufferSize;
    std::vector<std::vector<char>> chunks(num_chunks,
                                          std::vector<char>(chunk_size));

    for (auto& chunk : chunks) {
        std::generate(chunk.begin(), chunk.end(), std::rand);
        writer.Write(chunk.data(), chunk.size());
    }
    writer.Finish();

    // Verify file contents
    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());

    std::vector<char> expected_data;
    for (const auto& chunk : chunks) {
        expected_data.insert(expected_data.end(), chunk.begin(), chunk.end());
    }
    EXPECT_EQ(read_data, expected_data);
}

// Test concurrent writes using executor
TEST_F(FileWriterTest, ConcurrentWritesWithExecutor) {
    // Set up executor with 4 threads
    FileWriteWorkerPool::GetInstance().Configure(4);
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);

    const int num_files = 8;
    std::vector<std::string> filenames;
    std::vector<std::vector<char>> test_data;

    // Prepare filenames and test data
    for (int i = 0; i < num_files; ++i) {
        filenames.push_back(
            (test_dir_ / ("concurrent_executor_" + std::to_string(i) + ".txt"))
                .string());
        test_data.emplace_back(1024 * 1024);  // 1MB per file
        std::generate(test_data[i].begin(), test_data[i].end(), std::rand);
    }

    // Write to all files concurrently
    std::vector<std::thread> threads;
    threads.reserve(num_files);
    for (int i = 0; i < num_files; ++i) {
        threads.emplace_back([&, i]() {
            FileWriter writer(filenames[i]);
            writer.Write(test_data[i].data(), test_data[i].size());
            writer.Finish();
        });
    }

    // Wait for all threads to complete
    for (auto& thread : threads) {
        thread.join();
    }

    // Verify all files
    for (int i = 0; i < num_files; ++i) {
        std::ifstream file(filenames[i], std::ios::binary);
        std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                    std::istreambuf_iterator<char>());
        EXPECT_EQ(read_data, test_data[i]);
    }
}

// Test executor configuration with invalid number of threads
TEST_F(FileWriterTest, InvalidExecutorConfiguration) {
    // Test with zero threads
    EXPECT_NO_THROW(FileWriteWorkerPool::GetInstance().Configure(0));

    // Test with negative number of threads
    EXPECT_NO_THROW(FileWriteWorkerPool::GetInstance().Configure(-1));
}

// Test executor configuration changes
TEST_F(FileWriterTest, ExecutorConfigurationChanges) {
    // Set initial executor
    FileWriteWorkerPool::GetInstance().Configure(2);

    // Change executor configuration
    FileWriteWorkerPool::GetInstance().Configure(4);

    // Verify the change doesn't break functionality
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);

    std::string filename = (test_dir_ / "executor_change.txt").string();
    FileWriter writer(filename);

    std::string test_data = "Test data for executor change";
    writer.Write(test_data.data(), test_data.size());
    writer.Finish();

    // Verify file contents
    std::ifstream file(filename, std::ios::binary);
    std::string content((std::istreambuf_iterator<char>(file)),
                        std::istreambuf_iterator<char>());
    EXPECT_EQ(content, test_data);
}

// Test mixed buffered and direct IO with executor
TEST_F(FileWriterTest, MixedIOWithExecutor) {
    FileWriteWorkerPool::GetInstance().Configure(2);

    // Test buffered IO with executor
    {
        FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);
        std::string filename = (test_dir_ / "mixed_buffered.txt").string();
        FileWriter writer(filename);

        std::string test_data = "Buffered IO test data";
        writer.Write(test_data.data(), test_data.size());
        writer.Finish();

        std::ifstream file(filename, std::ios::binary);
        std::string content((std::istreambuf_iterator<char>(file)),
                            std::istreambuf_iterator<char>());
        EXPECT_EQ(content, test_data);
    }

    // Test direct IO with executor
    {
        FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
        FileWriter::SetBufferSize(kBufferSize);
        std::string filename = (test_dir_ / "mixed_direct.txt").string();
        FileWriter writer(filename);

        std::string test_data = "Direct IO test data";
        writer.Write(test_data.data(), test_data.size());
        writer.Finish();

        std::ifstream file(filename, std::ios::binary);
        std::string content((std::istreambuf_iterator<char>(file)),
                            std::istreambuf_iterator<char>());
        EXPECT_EQ(content, test_data);
    }
}

// Test large data writes with executor
TEST_F(FileWriterTest, LargeDataWritesWithExecutor) {
    FileWriteWorkerPool::GetInstance().Configure(2);
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);

    std::string filename = (test_dir_ / "large_data_executor.txt").string();
    FileWriter writer(filename);

    const size_t large_size = 10 * 1024 * 1024;  // 10MB
    std::vector<char> large_data(large_size);
    std::generate(large_data.begin(), large_data.end(), std::rand);

    writer.Write(large_data.data(), large_data.size());
    writer.Finish();

    std::ifstream file(filename, std::ios::binary);
    std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                std::istreambuf_iterator<char>());
    EXPECT_EQ(read_data, large_data);
}

// Test executor with different buffer sizes
TEST_F(FileWriterTest, ExecutorWithDifferentBufferSizes) {
    FileWriteWorkerPool::GetInstance().Configure(2);
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);

    std::vector<size_t> buffer_sizes = {4096, 8192, 16384, 32768};

    for (size_t buffer_size : buffer_sizes) {
        FileWriter::SetBufferSize(buffer_size);

        std::string filename =
            (test_dir_ /
             ("buffer_size_" + std::to_string(buffer_size) + ".txt"))
                .string();
        FileWriter writer(filename);

        std::vector<char> test_data(buffer_size * 2);
        std::generate(test_data.begin(), test_data.end(), std::rand);

        writer.Write(test_data.data(), test_data.size());
        writer.Finish();

        std::ifstream file(filename, std::ios::binary);
        std::vector<char> read_data((std::istreambuf_iterator<char>(file)),
                                    std::istreambuf_iterator<char>());
        EXPECT_EQ(read_data, test_data);
    }
}

// Test error handling in async operations
TEST_F(FileWriterTest, ErrorHandlingInAsyncOperations) {
    FileWriteWorkerPool::GetInstance().Configure(2);
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);

    // Test with invalid file path in async context
    std::string invalid_path = "/invalid/path/async_test.txt";

    // This should throw an exception even in async context
    EXPECT_THROW(
        {
            FileWriter writer(invalid_path);
            std::string test_data = "Test data";
            writer.Write(test_data.data(), test_data.size());
            writer.Finish();
        },
        std::runtime_error);
}

// Test concurrent access to FileWriterConfig
TEST_F(FileWriterTest, ConcurrentAccessToFileWriterConfig) {
    const int num_threads = std::thread::hardware_concurrency();
    std::vector<std::thread> threads;

    threads.reserve(num_threads);
    for (int i = 0; i < num_threads; ++i) {
        threads.emplace_back([i]() {
            // Each thread sets different executor configurations
            FileWriteWorkerPool::GetInstance().Configure(i + 1);
            FileWriter::SetMode(i % 2 == 0 ? FileWriter::WriteMode::BUFFERED
                                           : FileWriter::WriteMode::DIRECT);
            FileWriter::SetBufferSize(4096 * (i + 1));
        });
    }

    // Wait for all threads to complete
    for (auto& thread : threads) {
        thread.join();
    }

    // Verify that the configuration is still valid
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);
    std::string filename = (test_dir_ / "concurrent_config_test.txt").string();

    FileWriter writer(filename);
    std::string test_data = "Concurrent config test";
    writer.Write(test_data.data(), test_data.size());
    writer.Finish();
}
// Test that changing FileWriterConfig during FileWriter operations doesn't affect existing instances
TEST_F(FileWriterTest, ConfigChangeDuringFileWriterOperations) {
    // Start with buffered mode
    FileWriter::SetMode(FileWriter::WriteMode::BUFFERED);
    FileWriteWorkerPool::GetInstance().Configure(2);

    std::string filename1 = (test_dir_ / "config_change_test1.txt").string();
    std::string filename2 = (test_dir_ / "config_change_test2.txt").string();

    // Create first FileWriter
    FileWriter writer1(filename1);

    // Start writing some data with first writer
    std::string test_data1 = "First writer data";
    writer1.Write(test_data1.data(), test_data1.size());

    // Change configuration while first writer is still active
    FileWriter::SetMode(FileWriter::WriteMode::DIRECT);
    FileWriter::SetBufferSize(8192);
    FileWriteWorkerPool::GetInstance().Configure(4);

    // Create second FileWriter with new configuration
    FileWriter writer2(filename2);

    // Continue writing with both writers
    std::string test_data2 = "Second writer data";
    writer2.Write(test_data2.data(), test_data2.size());

    std::string more_data1 = "More data for first writer";
    writer1.Write(more_data1.data(), more_data1.size());

    // Finish both writers
    size_t size1 = writer1.Finish();
    size_t size2 = writer2.Finish();

    // Verify both files were written correctly
    EXPECT_EQ(size1, test_data1.size() + more_data1.size());
    EXPECT_EQ(size2, test_data2.size());

    // Read back and verify content
    std::ifstream file1(filename1);
    std::string content1((std::istreambuf_iterator<char>(file1)),
                         std::istreambuf_iterator<char>());
    EXPECT_EQ(content1, test_data1 + more_data1);

    std::ifstream file2(filename2);
    std::string content2((std::istreambuf_iterator<char>(file2)),
                         std::istreambuf_iterator<char>());
    EXPECT_EQ(content2, test_data2);
}
