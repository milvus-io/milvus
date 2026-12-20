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
#include "storage/LocalFileIOPool.h"

#include <filesystem>
#include <limits>
#include <string>
#include <vector>

#include "folly/coro/BlockingWait.h"
#include "gtest/gtest.h"

namespace milvus {
class ChunkWritePlanTestAccessor {
 public:
    static bool
    UsingIoUring(const MmapChunkTarget& target) {
        return target.file_writer_->UsingIoUring();
    }

    static void
    CopyTo(const ChunkWritePlan& plan, size_t offset, void* data, size_t size) {
        ASSERT_LT(offset, plan.Size());
        ASSERT_LE(size, plan.Size() - offset);
        plan.CopyPieces(plan.FindPiece(offset), offset, data, size);
    }
};

namespace {
using namespace storage;

TEST(ChunkWritePlan, CopiesTemporaryBytesAndSlicesBorrowedDataAndBooleans) {
    ChunkWritePlan plan;
    {
        std::string temporary = "header";
        plan.AppendCopy(temporary.data(), temporary.size());
        plan.AppendCopy("!", 1);
    }
    auto payload =
        std::make_shared<std::string>(ChunkWritePlan::kBlockBytes + 19, 'x');
    std::weak_ptr<std::string> weak = payload;
    plan.KeepAlive(payload);
    plan.AppendView(payload->data(), 17);
    plan.AppendView(payload->data() + 17, payload->size() - 17);
    payload.reset();
    ASSERT_FALSE(weak.expired());
    plan.AppendZeros(17);
    const uint8_t bits[] = {0b10110110, 0b01101001};
    plan.AppendBooleans(bits, 3, 9);
    std::string expected = "header!" +
                           std::string(ChunkWritePlan::kBlockBytes + 19, 'x') +
                           std::string(17, '\0');
    for (size_t bit = 3; bit < 12; ++bit)
        expected.push_back((bits[bit / 8] >> (bit % 8)) & 1);
    ASSERT_EQ(plan.Size(), expected.size());
    for (const size_t offset :
         {size_t{0}, size_t{5}, ChunkWritePlan::kBlockBytes - 3}) {
        std::string actual(expected.size() - offset, '?');
        ChunkWritePlanTestAccessor::CopyTo(
            plan, offset, actual.data(), actual.size());
        EXPECT_EQ(actual, expected.substr(offset));
    }
    plan = {};
    EXPECT_TRUE(weak.expired());
}

TEST(ChunkWritePlan, ValidatesBoundsAndDoesNotExpandZerosOrBooleansUpfront) {
    ChunkWritePlan plan;
    plan.AppendZeros(std::numeric_limits<size_t>::max());
    EXPECT_ANY_THROW(plan.AppendZeros(1));
    plan = {};
    const uint8_t bits = 0xff;
    EXPECT_ANY_THROW(
        plan.AppendBooleans(&bits, std::numeric_limits<size_t>::max(), 2));
    EXPECT_ANY_THROW(plan.AppendView(nullptr, 1));
    EXPECT_ANY_THROW(plan.AppendCopy(nullptr, 1));
    std::vector<uint8_t> packed(ChunkWritePlan::kBlockBytes / 8 + 1, 0xa5);
    plan.AppendBooleans(packed.data(), 1, ChunkWritePlan::kBlockBytes);
    uint8_t tail[13];
    ChunkWritePlanTestAccessor::CopyTo(
        plan, plan.Size() - sizeof(tail), tail, sizeof(tail));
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
        old_mode_ = FileWriter::GetMode();
        old_backend_ = AsyncFileIO::GetBackend();
        io::WriteRateLimiter::GetInstance().Configure(
            100000, 81920, 327680, -1, -1, -1);
    }
    void
    TearDown() override {
        AsyncFileIO::SetBackend(old_backend_);
        FileWriter::Configure(old_mode_, FileWriter::GetBufferSize());
        LocalFileIOPool::GetInstance().Configure(0);
        std::filesystem::remove_all(dir_);
    }
    std::filesystem::path dir_;
    FileWriter::WriteMode old_mode_;
    AsyncFileIO::Backend old_backend_;
};

TEST_F(ChunkWritePlanFileTest,
       BufferedAndDirectTargetsPreserveBytesAndReleaseSources) {
    for (auto backend :
         {AsyncFileIO::Backend::Pool, AsyncFileIO::Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        for (auto mode :
             {FileWriter::WriteMode::BUFFERED, FileWriter::WriteMode::DIRECT}) {
            FileWriter::Configure(mode, FileWriter::GetBufferSize());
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
                target.write("header", 6);
                target.keep_alive(source);
                target.write_view(source->data(), source->size());
                source.reset();
                ASSERT_FALSE(weak.expired());
                EXPECT_EQ(target.tell(), expected.size());
                const auto* mapped = target.release();
                EXPECT_TRUE(weak.expired());
                EXPECT_EQ(target.tell(), cap);
                EXPECT_EQ(std::string(mapped, expected.size()), expected);
                EXPECT_EQ(std::string(mapped + expected.size(),
                                      cap - expected.size()),
                          std::string(cap - expected.size(), '\0'));
            }
            EXPECT_FALSE(std::filesystem::exists(path));
        }
    }
}

TEST_F(ChunkWritePlanFileTest, BackendSwitchBetweenDispatchAndOpen) {
    using Backend = AsyncFileIO::Backend;
    LocalFileIOPool::GetInstance().Configure(1);
    for (auto backend : {Backend::Pool, Backend::IoUring}) {
        AsyncFileIO::SetBackend(backend);
        const ChunkWriteContext context{};
        const bool native = AsyncFileIO::GetInstance(backend).UsingIoUring();
        AsyncFileIO::SetBackend(backend == Backend::Pool ? Backend::IoUring
                                                         : Backend::Pool);
        EXPECT_EQ(bool(GetLocalFileWriteExecutor(context.backend)), !native);
        auto check = [&](MmapChunkTarget& target) {
            EXPECT_EQ(ChunkWritePlanTestAccessor::UsingIoUring(target), native);
            target.write("ok", 2);
            EXPECT_EQ(std::string(target.release(), 2), "ok");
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
    FileWriter::Configure(FileWriter::WriteMode::BUFFERED,
                          FileWriter::GetBufferSize());
    LocalFileIOPool::GetInstance().Configure(1);
    folly::coro::blockingWait(RunLocalFileIOAsync(
        [&] {
            std::string data(2 * ChunkWritePlan::kBlockBytes + 1, 'x');
            data.back() = 'y';
            MmapChunkTarget target((dir_ / "nested").string(),
                                   false,
                                   data.size(),
                                   io::Priority::LOW);
            target.write(data.data(), data.size());
            EXPECT_EQ(std::memcmp(target.release(), data.data(), data.size()),
                      0);
        },
        proto::common::LOW));
}

}  // namespace
}  // namespace milvus
