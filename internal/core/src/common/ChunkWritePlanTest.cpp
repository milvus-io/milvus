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

#include "common/ChunkWritePlan.h"
#include "common/ChunkTarget.h"
#include "storage/AsyncFileIO.h"
#include "storage/FileWriter.h"
#include "storage/LocalFileIOPool.h"

#include <algorithm>
#include <cerrno>
#include <filesystem>
#include <limits>
#include <string>
#include <vector>

#include "folly/coro/BlockingWait.h"
#include "gtest/gtest.h"

namespace milvus {
class MmapChunkTargetTestAccessor {
 public:
    static void
    FailSync(MmapChunkTarget& target) {
        target.file_writer_->file_.sync_file_data_hook_for_test_ = [] {
            errno = EIO;
            return -1;
        };
    }

    static storage::AsyncFileIO::Backend
    Backend(const MmapChunkTarget& target) {
        return target.file_writer_->file_.async_backend_;
    }
};

namespace {
using namespace storage;

TEST(ChunkWritePlan, SlicesBorrowedDataAndBooleans) {
    ChunkWritePlan plan;
    auto payload = std::make_shared<std::string>("abcdef");
    std::weak_ptr<std::string> weak = payload;
    plan.KeepAlive(payload);
    const auto* data = reinterpret_cast<const uint8_t*>(payload->data());
    plan.AppendView(data, 3);
    plan.AppendView(data + 3, 3);
    EXPECT_EQ(plan.ContiguousData(1, 2), data + 1);
    EXPECT_EQ(plan.ContiguousData(1, 3), nullptr);
    payload.reset();
    ASSERT_FALSE(weak.expired());
    plan.AppendZeros(2);
    const uint8_t bits[] = {0b10110110, 0b01101001};
    plan.AppendBooleans(bits, 3, 9);
    const std::vector<uint8_t> expected = {
        'a', 'b', 'c', 'd', 'e', 'f', 0, 0, 0, 1, 1, 0, 1, 1, 0, 0, 1};
    ASSERT_EQ(plan.Size(), expected.size());
    for (size_t offset = 0; offset <= plan.Size(); ++offset) {
        std::vector<uint8_t> actual(expected.size() - offset);
        plan.CopyTo(offset, actual);
        EXPECT_TRUE(std::equal(
            actual.begin(), actual.end(), expected.begin() + offset));
    }
    plan = {};
    EXPECT_TRUE(weak.expired());
}

TEST(ChunkWritePlan, ValidatesBoundsAndReadsBooleanTail) {
    ChunkWritePlan plan;
    plan.AppendZeros(std::numeric_limits<size_t>::max());
    EXPECT_ANY_THROW(plan.AppendZeros(1));
    plan = {};
    const uint8_t bits = 0xff;
    EXPECT_ANY_THROW(
        plan.AppendBooleans(&bits, std::numeric_limits<size_t>::max(), 2));
    EXPECT_ANY_THROW(plan.AppendView(nullptr, 1));
    EXPECT_EQ(plan.ContiguousData(0, 0), nullptr);
    EXPECT_ANY_THROW(plan.ContiguousData(0, 1));
    const uint8_t packed[] = {0xa5, 0x5a};
    plan.AppendBooleans(packed, 1, 15);
    uint8_t tail[13];
    EXPECT_ANY_THROW(plan.CopyTo(plan.Size() - 1, tail));
    plan.CopyTo(plan.Size() - sizeof(tail), tail);
    for (size_t i = 0; i < sizeof(tail); ++i) {
        const auto bit = 1 + plan.Size() - sizeof(tail) + i;
        EXPECT_EQ(tail[i], (packed[bit / 8] >> (bit % 8)) & 1);
    }
}

class ChunkWritePlanFileTest : public testing::Test {
 protected:
    void
    SetUp() override {
        char path[] = "/tmp/milvus-chunk-plan-XXXXXX";
        ASSERT_NE(mkdtemp(path), nullptr);
        dir_ = path;
        old_mode_ = FileWriterConfig::Get().mode;
        old_backend_ = AsyncFileIO::GetBackend();
        io::WriteRateLimiter::GetInstance().Configure(
            100000, 81920, 327680, -1, -1, -1);
    }
    void
    TearDown() override {
        AsyncFileIO::SetBackend(old_backend_);
        FileWriterConfig::Configure(old_mode_,
                                    FileWriterConfig::Get().buffer_size);
        LocalFileIOPool::GetInstance().Configure(0);
        std::filesystem::remove_all(dir_);
    }
    std::filesystem::path dir_;
    WriteMode old_mode_;
    AsyncFileIO::Backend old_backend_;
};

TEST_F(ChunkWritePlanFileTest,
       BufferedAndDirectTargetsPreserveBytesAndReleaseSources) {
    for (auto backend :
         {AsyncFileIO::Backend::Pool, AsyncFileIO::Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        for (auto mode : {WriteMode::BUFFERED, WriteMode::DIRECT}) {
            FileWriterConfig::Configure(mode,
                                        FileWriterConfig::Get().buffer_size);
            const auto path = (dir_ / "data").string();
            auto source = std::make_shared<std::string>(
                2 * ChunkWritePlan::kBlockBytes + 37, 'a');
            (*source)[ChunkWritePlan::kBlockBytes] = 'b';
            const std::string expected = "header" + *source;
            const auto cap = (expected.size() + 4095) & ~size_t{4095};
            std::weak_ptr<std::string> weak = source;
            {
                MmapChunkTarget target(
                    path,
                    false,
                    cap,
                    io::Priority::LOW,
                    MmapChunkWritebackMode::FdatasyncOnFinish);
                target.WriteView("header", 6);
                target.KeepAlive(source);
                target.WriteView(source->data(), source->size());
                source.reset();
                ASSERT_FALSE(weak.expired());
                EXPECT_EQ(target.Tell(), expected.size());
                const auto* mapped = target.Release();
                EXPECT_TRUE(weak.expired());
                EXPECT_EQ(target.Tell(), cap);
                EXPECT_EQ(std::string(mapped, expected.size()), expected);
                EXPECT_EQ(std::string(mapped + expected.size(),
                                      cap - expected.size()),
                          std::string(cap - expected.size(), '\0'));
            }
            EXPECT_FALSE(std::filesystem::exists(path));
        }
    }
}

TEST_F(ChunkWritePlanFileTest, FailedWritebackRemovesUnpublishedFile) {
    const auto path = (dir_ / "failed_writeback").string();
    {
        MmapChunkTarget target(
            path,
            false,
            4096,
            io::Priority::HIGH,
            MmapChunkWritebackMode::FdatasyncOnFinish,
            {.writes = LocalFileWriteContext{{}, AsyncFileIO::Backend::Pool}});
        MmapChunkTargetTestAccessor::FailSync(target);
        ASSERT_TRUE(std::filesystem::exists(path));
        try {
            target.Release();
            FAIL() << "expected fdatasync failure";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::FileWriteFailed);
        }
    }
    EXPECT_FALSE(std::filesystem::exists(path));
}

TEST_F(ChunkWritePlanFileTest, BackendSwitchBetweenDispatchAndOpen) {
    using Backend = AsyncFileIO::Backend;
    LocalFileIOPool::GetInstance().Configure(1);
    for (auto backend : {Backend::Pool, Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        const ChunkWriteContext context{
            .writes = AsyncFileIO::CaptureWriteContext(
                nullptr, nullptr, proto::common::LOW)};
        const bool native = AsyncFileIO::GetInstance(backend).UsingIoUring();
        AsyncFileIO::SetBackend(backend == Backend::Pool ? Backend::IoUring
                                                         : Backend::Pool);
        EXPECT_EQ(bool(GetLocalFileWriteExecutor(context.writes->backend)),
                  !native);
        auto check = [&](MmapChunkTarget& target) {
            EXPECT_EQ(MmapChunkTargetTestAccessor::Backend(target), backend);
            target.WriteView("ok", 2);
            EXPECT_EQ(std::string(target.Release(), 2), "ok");
        };
        const auto mode = MmapChunkWritebackMode::Disabled;
        MmapChunkTarget sync((dir_ / "sync").string(),
                             false,
                             4096,
                             io::Priority::LOW,
                             mode,
                             context);
        check(sync);
        auto async = folly::coro::blockingWait(
            MmapChunkTarget::CreateAsync((dir_ / "async").string(),
                                         false,
                                         4096,
                                         io::Priority::LOW,
                                         mode,
                                         context));
        check(*async);
    }
}

TEST_F(ChunkWritePlanFileTest, PoolTargetCanFinishInsideItsOnlyWorker) {
    AsyncFileIO::SetBackend(AsyncFileIO::Backend::Pool);
    FileWriterConfig::Configure(WriteMode::BUFFERED,
                                FileWriterConfig::Get().buffer_size);
    LocalFileIOPool::GetInstance().Configure(1);
    folly::coro::blockingWait(RunLocalFileIOAsync(
        [&] {
            std::string data(2 * ChunkWritePlan::kBlockBytes + 1, 'x');
            data.back() = 'y';
            MmapChunkTarget target((dir_ / "nested").string(),
                                   false,
                                   data.size(),
                                   io::Priority::LOW);
            target.WriteView(data.data(), data.size());
            EXPECT_EQ(std::memcmp(target.Release(), data.data(), data.size()),
                      0);
        },
        proto::common::LOW));
}

}  // namespace
}  // namespace milvus
