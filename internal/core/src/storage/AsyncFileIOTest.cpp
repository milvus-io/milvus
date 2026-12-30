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

#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <fcntl.h>
#include <fstream>
#include <future>
#include <limits>
#include <string>
#include <unistd.h>

#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"
#include "folly/executors/ManualExecutor.h"
#include "gtest/gtest.h"
#include "storage/LocalFileIOPool.h"

namespace milvus::storage {
namespace {

using Backend = AsyncFileIO::Backend;
using folly::coro::blockingWait;
using folly::coro::co_withCancellation;
using folly::coro::co_withExecutor;

class AsyncFileIOTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        int fd = ::mkstemp(path);
        ASSERT_GE(fd, 0);
        ASSERT_EQ(::close(fd), 0);
    }

    void
    TearDown() override {
        ::unlink(path);
        pool.Configure(workers);
    }

    std::promise<void>
    BlockWorker() {
        pool.Configure(1);
        std::promise<void> started, release;
        pool.GetExecutor()->add([&started, wait = release.get_future()] {
            started.set_value();
            wait.wait();
        });
        started.get_future().wait();
        return release;
    }

    char path[40] = "/tmp/milvus-async-file-XXXXXX";
    LocalFileIOPool& pool = LocalFileIOPool::GetInstance();
    const size_t workers = pool.GetWorkerCount();
};

TEST_F(AsyncFileIOTest, WritesAtOffsetAndDrainsCleanupAfterCancellation) {
    pool.Configure(0);
    for (auto backend : {Backend::Pool, Backend::IoUring}) {
        const AsyncFileIO io(backend, {LoadSchedulingPriority::Low, 42});
        int fd = blockingWait(io.Open(path, O_TRUNC | O_RDWR));
        ASSERT_GE(fd, 0);
        auto cleanup = folly::makeGuard([&] {
            if (fd >= 0)
                ::close(fd);
        });
        const std::string data = "abcd";
        const auto bytes = std::as_bytes(std::span(data));
        ASSERT_EQ(blockingWait(io.WriteAt(fd, 2, bytes)), 4);
        EXPECT_EQ(::lseek(fd, 0, SEEK_CUR), 0);
        EXPECT_EQ(blockingWait(io.WriteAt(
                      fd, std::numeric_limits<size_t>::max(), bytes)),
                  -EOVERFLOW);

        folly::CancellationSource cancel;
        cancel.requestCancellation();
        const auto token = cancel.getToken();
        EXPECT_EQ(
            blockingWait(co_withCancellation(token, io.WriteAt(fd, 0, bytes))),
            -ECANCELED);
        EXPECT_EQ(blockingWait(co_withCancellation(
                      token, io.Open(path, O_TRUNC | O_RDWR))),
                  -ECANCELED);
        EXPECT_EQ(blockingWait(co_withCancellation(token, io.SyncData(fd))), 0);
        EXPECT_EQ(blockingWait(co_withCancellation(token, io.Close(fd))), 0);
        EXPECT_EQ(fd, -1);
        std::ifstream input(path, std::ios::binary);
        const std::string content{std::istreambuf_iterator<char>(input), {}};
        EXPECT_EQ(content, std::string("\0\0abcd", 6));
    }
}

TEST_F(AsyncFileIOTest, ReportsSyscallErrorsAndConsumesCompletedClose) {
    for (auto backend : {Backend::Pool, Backend::IoUring}) {
        const AsyncFileIO io(backend, {});
        EXPECT_EQ(blockingWait(io.Open(path, O_CREAT | O_EXCL | O_RDWR)),
                  -EEXIST);
        int fd = std::numeric_limits<int>::max();
        const std::byte data{};
        EXPECT_EQ(blockingWait(io.WriteAt(fd, 0, {&data, 1})), -EBADF);
        EXPECT_EQ(blockingWait(io.SyncData(fd)), -EBADF);
        EXPECT_EQ(blockingWait(io.Close(fd)), -EBADF);
        EXPECT_EQ(fd, -1);
    }
}

TEST_F(AsyncFileIOTest, CancelWhileQueuedPreservesExistingFile) {
    std::ofstream(path) << "preserve";
    auto release = BlockWorker();
    const AsyncFileIO io(Backend::Pool, {});
    folly::CancellationSource cancel;
    folly::ManualExecutor caller;
    auto task =
        co_withExecutor(&caller,
                        co_withCancellation(cancel.getToken(),
                                            io.Open(path, O_TRUNC | O_RDWR)))
            .start();
    caller.drain();
    EXPECT_FALSE(task.isReady());
    cancel.requestCancellation();
    release.set_value();
    caller.waitFor(task);
    const int fd = std::move(task).get();
    if (fd >= 0)
        ::close(fd);
    EXPECT_EQ(fd, -ECANCELED);
    std::string content;
    std::ifstream(path) >> content;
    EXPECT_EQ(content, "preserve");
}

TEST_F(AsyncFileIOTest, CloseUsesOneWorkerTaskEvenAfterCancellation) {
    for (auto backend : {Backend::Pool, Backend::IoUring}) {
        const AsyncFileIO io(backend, {});
        int fd = ::open(path, O_RDWR);
        ASSERT_GE(fd, 0);
        auto release = BlockWorker();
        const auto worker = pool.GetExecutor();
        auto* cpu = dynamic_cast<folly::CPUThreadPoolExecutor*>(worker.get());
        ASSERT_NE(cpu, nullptr);
        folly::CancellationSource cancel;
        cancel.requestCancellation();
        folly::ManualExecutor caller;
        auto close =
            co_withExecutor(
                &caller, co_withCancellation(cancel.getToken(), io.Close(fd)))
                .start();
        caller.drain();
        EXPECT_EQ(cpu->getPendingTaskCount(), 1);
        release.set_value();
        caller.waitFor(close);
        EXPECT_EQ(std::move(close).get(), 0);
        EXPECT_EQ(fd, -1);
    }
}

TEST_F(AsyncFileIOTest, CancelledPoolOperationsSkipBusyWorker) {
    const AsyncFileIO io(Backend::Pool, {});
    int fd = ::open(path, O_RDWR);
    ASSERT_GE(fd, 0);
    auto cleanup = folly::makeGuard([&] { ::close(fd); });
    auto release = BlockWorker();
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    folly::ManualExecutor caller;
    const auto token = cancel.getToken();
    const std::byte data{};
    auto open = co_withExecutor(
                    &caller,
                    co_withCancellation(token, io.Open(path, O_TRUNC | O_RDWR)))
                    .start();
    auto write =
        co_withExecutor(
            &caller, co_withCancellation(token, io.WriteAt(fd, 0, {&data, 1})))
            .start();
    caller.drain();
    EXPECT_TRUE(open.isReady());
    EXPECT_TRUE(write.isReady());
    release.set_value();
    caller.waitFor(open);
    caller.waitFor(write);
    EXPECT_EQ(std::move(open).get(), -ECANCELED);
    EXPECT_EQ(std::move(write).get(), -ECANCELED);
}

TEST_F(AsyncFileIOTest, NativeDataOperationsBypassBusyFileWorker) {
    const AsyncFileIO io(Backend::IoUring, {LoadSchedulingPriority::Urgent, 7});
    if (!io.UsingIoUring())
        GTEST_SKIP() << "io_uring unavailable";
    auto release = BlockWorker();
    auto done = std::async(std::launch::async, [&] {
        int fd = blockingWait(io.Open(path, O_RDWR));
        ASSERT_GE(fd, 0);
        const std::byte data{};
        EXPECT_EQ(blockingWait(io.WriteAt(fd, 0, {&data, 1})), 1);
        EXPECT_EQ(blockingWait(io.SyncData(fd)), 0);
        EXPECT_EQ(::close(fd), 0);
    });
    EXPECT_EQ(done.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    release.set_value();
    done.get();
}

}  // namespace
}  // namespace milvus::storage
