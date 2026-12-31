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
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <thread>
#include <unordered_set>
#include <vector>

#include <folly/CancellationToken.h>
#include <gtest/gtest.h>
#include <arrow/api.h>
#include <arrow/util/future.h>
#include <arrow/filesystem/localfs.h>
#include <arrow/io/memory.h>
#include <parquet/arrow/writer.h>

#include "cachinglayer/LoadAdmissionController.h"
#include "cachinglayer/LoadAdmissionMetrics.h"
#include "common/LoadSchedulingPriority.h"
#include "common/OpContext.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "monitor/Monitor.h"
#include "milvus-storage/common/constants.h"
#include "segcore/memory_planner.h"
#include "storage/KeyRetriever.h"
#include "storage/LoadConfig.h"

namespace milvus::segcore {
namespace {

using namespace milvus_storage;

// Every input gets its own BufferReader. Track footer intersections separately
// from data reads; creating a prepared reader must issue neither kind of read.
struct ReadCounts {
    std::atomic<int> opens{0};
    std::atomic<int> handles{0};
    std::atomic<int> footer_reads{0};
    std::atomic<int> data_reads{0};
    std::atomic<bool> fail_reads{false};
    std::atomic<bool> fail_opens{false};
    std::function<void(const std::string&)> on_open;
    std::function<void()> on_data_read;
};

class CountedInput : public arrow::io::RandomAccessFile {
 public:
    // Exercise the loader's workers independently of Arrow's I/O pool size.
    arrow::Future<std::shared_ptr<arrow::Buffer>>
    ReadAsync(const arrow::io::IOContext&,
              int64_t position,
              int64_t nbytes) override {
        return arrow::Future<std::shared_ptr<arrow::Buffer>>::MakeFinished(
            ReadAt(position, nbytes));
    }

    CountedInput(std::shared_ptr<arrow::Buffer> data,
                 std::shared_ptr<ReadCounts> counts)
        : input_(std::move(data)), counts_(std::move(counts)) {
        ++counts_->handles;
        auto buffer = input_.buffer();
        if (buffer->size() < 8) {
            footer_start_ = 0;
            return;
        }
        const auto* tail = buffer->data() + buffer->size() - 8;
        uint32_t footer_size = static_cast<uint32_t>(tail[0]) |
                               static_cast<uint32_t>(tail[1]) << 8 |
                               static_cast<uint32_t>(tail[2]) << 16 |
                               static_cast<uint32_t>(tail[3]) << 24;
        footer_start_ = buffer->size() - 8 - footer_size;
    }
    ~CountedInput() override {
        (void)CountedInput::Close();
    }
    arrow::Status
    Close() override {
        if (!input_.closed()) {
            --counts_->handles;
        }
        return input_.Close();
    }
    bool
    closed() const override {
        return input_.closed();
    }
    arrow::Result<int64_t>
    Tell() const override {
        return input_.Tell();
    }
    arrow::Status
    Seek(int64_t position) override {
        return input_.Seek(position);
    }
    arrow::Result<int64_t>
    GetSize() override {
        return input_.GetSize();
    }
    arrow::Result<int64_t>
    Read(int64_t nbytes, void* out) override {
        ARROW_ASSIGN_OR_RAISE(auto pos, Tell());
        ARROW_RETURN_NOT_OK(Record(pos, nbytes));
        return input_.Read(nbytes, out);
    }
    arrow::Result<std::shared_ptr<arrow::Buffer>>
    Read(int64_t nbytes) override {
        ARROW_ASSIGN_OR_RAISE(auto pos, Tell());
        ARROW_RETURN_NOT_OK(Record(pos, nbytes));
        return input_.Read(nbytes);
    }
    arrow::Result<int64_t>
    ReadAt(int64_t pos, int64_t nbytes, void* out) override {
        ARROW_RETURN_NOT_OK(Record(pos, nbytes));
        return input_.ReadAt(pos, nbytes, out);
    }
    arrow::Result<std::shared_ptr<arrow::Buffer>>
    ReadAt(int64_t pos, int64_t nbytes) override {
        ARROW_RETURN_NOT_OK(Record(pos, nbytes));
        return input_.ReadAt(pos, nbytes);
    }

 private:
    arrow::Status
    Record(int64_t pos, int64_t nbytes) {
        if (counts_->fail_reads) {
            return arrow::Status::IOError("injected read failure");
        }
        if (pos + nbytes > footer_start_) {
            ++counts_->footer_reads;
        } else {
            ++counts_->data_reads;
            if (counts_->on_data_read) {
                counts_->on_data_read();
            }
        }
        return arrow::Status::OK();
    }
    arrow::io::BufferReader input_;
    std::shared_ptr<ReadCounts> counts_;
    int64_t footer_start_;
};

// Serve an immutable packed file through a fresh counted handle for each reader.
class CountedFileSystem : public arrow::fs::SubTreeFileSystem {
 public:
    CountedFileSystem(std::shared_ptr<arrow::Buffer> data, std::string key)
        : CountedFileSystem(std::move(data),
                            std::vector<std::string>{std::move(key)}) {
    }
    CountedFileSystem(std::shared_ptr<arrow::Buffer> data,
                      std::vector<std::string> keys)
        : arrow::fs::SubTreeFileSystem(
              "", std::make_shared<arrow::fs::LocalFileSystem>()),
          counts(std::make_shared<ReadCounts>()),
          data_(std::move(data)),
          keys_(keys.begin(), keys.end()) {
    }
    using arrow::fs::SubTreeFileSystem::OpenInputFile;
    arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>>
    OpenInputFile(const std::string& path) override {
        if (counts->fail_opens || keys_.find(path) == keys_.end()) {
            return arrow::Status::IOError("missing file: ", path);
        }
        ++counts->opens;
        if (counts->on_open) {
            counts->on_open(path);
        }
        return std::make_shared<CountedInput>(data_, counts);
    }
    arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>>
    OpenInputFile(const arrow::fs::FileInfo& info) override {
        return OpenInputFile(info.path());
    }
    std::shared_ptr<ReadCounts> counts;

 private:
    std::shared_ptr<arrow::Buffer> data_;
    std::unordered_set<std::string> keys_;
};

const std::string kKey = "footer-reuse.parquet";

arrow::Result<std::shared_ptr<arrow::Buffer>>
MakePackedFile(int32_t base = 0, int group_count = 3) {
    RowGroupMetadataVector groups;
    const int rows = 6 / group_count;
    for (int i = 0; i < group_count; ++i) {
        groups.Add(RowGroupMetadata(sizeof(int32_t) * rows, rows, rows * i));
    }
    GroupFieldIDList fields(std::vector<std::vector<int>>{{100}});
    auto kv = arrow::key_value_metadata(
        {ROW_GROUP_META_KEY,
         milvus_storage::STORAGE_VERSION_KEY,
         GROUP_FIELD_ID_LIST_META_KEY},
        {groups.Serialize(), "test", fields.Serialize()});
    auto schema = arrow::schema(
        {arrow::field(
            "value",
            arrow::int32(),
            false,
            arrow::key_value_metadata({ARROW_FIELD_ID_KEY}, {"100"}))},
        kv);
    arrow::Int32Builder values;
    ARROW_RETURN_NOT_OK(values.AppendValues(
        {base, base + 1, base + 2, base + 3, base + 4, base + 5}));
    ARROW_ASSIGN_OR_RAISE(auto array, values.Finish());
    auto table = arrow::Table::Make(schema, {array});
    ARROW_ASSIGN_OR_RAISE(auto output, arrow::io::BufferOutputStream::Create());
    ::parquet::WriterProperties::Builder props;
    ARROW_RETURN_NOT_OK(::parquet::arrow::WriteTable(
        *table,
        arrow::default_memory_pool(),
        output,
        rows,
        props.build(),
        ::parquet::ArrowWriterProperties::Builder().store_schema()->build()));
    return output->Finish();
}

class MemoryPlannerFooterReuseTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        auto data = MakePackedFile();
        ASSERT_TRUE(data.ok()) << data.status();
        fs_ = std::make_shared<CountedFileSystem>(data.ValueOrDie(), kKey);
        auto result = PreparedParquetFile::Open(
            fs_, kKey, storage::GetReaderProperties());
        ASSERT_TRUE(result.ok()) << result.status();
        prepared_ = std::move(result).ValueOrDie();
        footer_reads_ = fs_->counts->footer_reads.load();
        ASSERT_GT(footer_reads_, 0);
        ASSERT_EQ(fs_->counts->handles, 0);
    }

    void
    ExpectTables(const std::vector<std::shared_ptr<arrow::Table>>& tables,
                 int group) {
        ASSERT_EQ(tables.size(), 1);
        ASSERT_EQ(tables[0]->num_rows(), 2);
        EXPECT_EQ(std::static_pointer_cast<arrow::Int32Array>(
                      tables[0]->column(0)->chunk(0))
                      ->Value(0),
                  2 * group);
    }

    std::shared_ptr<CountedFileSystem> fs_;
    std::shared_ptr<PreparedParquetFile> prepared_;
    int footer_reads_ = 0;
};

TEST_F(MemoryPlannerFooterReuseTest,
       FactorySharesFooterAcrossConcurrentBatches) {
    auto factory = MakeFileReaderFactory({prepared_});
    std::weak_ptr<PreparedParquetFile> owner = prepared_;
    prepared_.reset();
    std::promise<void> start;
    auto ready = start.get_future().share();
    std::vector<
        std::future<arrow::Result<std::vector<std::shared_ptr<arrow::Table>>>>>
        tasks;
    for (int i = 0; i < 12; ++i) {
        tasks.push_back(std::async(std::launch::async, [factory, ready, i] {
            ready.wait();
            return factory(0, i % 3, 1, 8);
        }));
    }
    factory = {};
    EXPECT_FALSE(owner.expired());
    start.set_value();
    for (int i = 0; i < tasks.size(); ++i) {
        auto result = tasks[i].get();
        ASSERT_TRUE(result.ok()) << result.status();
        ExpectTables(result.ValueOrDie(), i % 3);
    }
    tasks.clear();
    EXPECT_TRUE(owner.expired());
    EXPECT_EQ(fs_->counts->footer_reads, footer_reads_);
    EXPECT_GT(fs_->counts->data_reads, 0);
    EXPECT_EQ(fs_->counts->handles, 0);
}

TEST_F(MemoryPlannerFooterReuseTest, StrategyReusesMetadataProbeAcrossCalls) {
    std::weak_ptr<PreparedParquetFile> owner = prepared_;
    PreparedParquetFiles files{std::move(prepared_)};
    for (int group = 0; group < 3; ++group) {
        auto channel = std::make_shared<ArrowReaderChannel>(2);
        LoadWithStrategy({kKey},
                         channel,
                         1024,
                         std::make_unique<ParallelDegreeSplitStrategy>(1),
                         {{group}},
                         fs_,
                         nullptr,
                         proto::common::LoadPriority::HIGH,
                         files);
        std::shared_ptr<ArrowDataWrapper> wrapper;
        ASSERT_TRUE(channel->pop(wrapper));
        ASSERT_EQ(wrapper->arrow_tables.size(), 1);
        EXPECT_EQ(wrapper->arrow_tables[0].row_group_index, group);
        ExpectTables({wrapper->arrow_tables[0].table}, group);
        EXPECT_FALSE(channel->pop(wrapper));
    }
    EXPECT_EQ(fs_->counts->footer_reads, footer_reads_);
    EXPECT_EQ(fs_->counts->handles, 0);
    files.clear();
    EXPECT_TRUE(owner.expired());
}

TEST_F(MemoryPlannerFooterReuseTest, FactoryFailuresKeepContextReusable) {
    auto factory = MakeFileReaderFactory({prepared_});
    fs_->counts->fail_opens = true;
    auto failed_open = factory(0, 0, 1, 8);
    ASSERT_FALSE(failed_open.ok());
    EXPECT_TRUE(failed_open.status().IsIOError());
    fs_->counts->fail_opens = false;
    fs_->counts->fail_reads = true;
    auto failed_read = factory(0, 0, 1, 8);
    ASSERT_FALSE(failed_read.ok());
    EXPECT_TRUE(failed_read.status().IsIOError());
    EXPECT_EQ(fs_->counts->handles, 0);
    fs_->counts->fail_reads = false;
    auto recovered = factory(0, 2, 1, 8);
    ASSERT_TRUE(recovered.ok()) << recovered.status();
    ExpectTables(recovered.ValueOrDie(), 2);
    EXPECT_EQ(fs_->counts->footer_reads, footer_reads_);
    EXPECT_EQ(fs_->counts->handles, 0);
}

class GrowingFooterTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        storage::SetLoadAsyncReadEnabled(true);
        admission.SetCapacitySlots(2);
    }

    void
    TearDown() override {
        storage::SetLoadAsyncReadEnabled(previous_mode);
        admission.SetCapacitySlots(previous_slots);
    }

    cachinglayer::LoadAdmissionController& admission =
        cachinglayer::LoadAdmissionController::GetInstance();
    const bool previous_mode = storage::LoadAsyncReadEnabled();
    const size_t previous_slots = admission.CapacitySlots();
    const std::vector<std::string> keys = {"a", "b", "c", "d", "e"};
    const std::shared_ptr<CountedFileSystem> fs =
        std::make_shared<CountedFileSystem>(MakePackedFile().ValueOrDie(),
                                            keys);
    static constexpr auto priority = proto::common::LoadPriority::HIGH;
};

TEST_F(GrowingFooterTest, ReadsSmallFilesConcurrentlyWithinBudget) {
    using namespace std::chrono_literals;
    auto small = std::make_shared<CountedFileSystem>(
        MakePackedFile(0, 1).ValueOrDie(), keys);
    auto files =
        PrepareGrowingParquetFiles(keys, small, priority, nullptr, 1, 100);
    const auto footer_reads = small->counts->footer_reads.load();
    const auto old_bytes = admission.CapacityBytes();
    auto restore =
        folly::makeGuard([&] { admission.SetCapacityBytes(old_bytes); });
    admission.SetCapacityBytes(48);
    admission.SetCapacitySlots(4);

    std::promise<void> second;
    auto ready = second.get_future();
    std::atomic<int> started{0};
    std::vector<int> seen(files.size());
    small->counts->on_data_read = [&] {
        const int n = ++started;
        if (n == 1) {
            EXPECT_EQ(ready.wait_for(5s), std::future_status::ready);
        } else if (n == 2) {
            admission.UpdateMetrics();
            EXPECT_EQ(
                cachinglayer::monitor::internal_load_admission_reserved_bytes
                    .Value(),
                48);
            EXPECT_EQ(
                cachinglayer::monitor::internal_load_admission_reserved_slots
                    .Value(),
                2);
            second.set_value();
        }
    };
    auto consume = [&](size_t index,
                       const arrow::Table& table,
                       const folly::CancellationToken&) {
        EXPECT_EQ(table.num_rows(), 6);
        ++seen[index];
    };
    ASSERT_TRUE(
        TryReadGrowingRowGroups(keys, files, priority, nullptr, consume));
    small->counts->on_data_read = {};
    EXPECT_EQ(seen, std::vector<int>(keys.size(), 1));
    EXPECT_EQ(small->counts->footer_reads, footer_reads);
    EXPECT_EQ(small->counts->handles, 0);

    folly::CancellationSource reopen;
    OpContext opening(reopen.getToken());
    const auto before = small->counts->data_reads.load();
    small->counts->on_open = [&](auto&&...) { reopen.requestCancellation(); };
    try {
        TryReadGrowingRowGroups(keys, files, priority, &opening, consume);
        FAIL() << "expected cancellation during reader creation";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::FollyCancel);
    }
    small->counts->on_open = {};
    EXPECT_EQ(small->counts->data_reads, before);
    EXPECT_EQ(small->counts->handles, 0);
    admission.UpdateMetrics();
    EXPECT_EQ(
        cachinglayer::monitor::internal_load_admission_reserved_bytes.Value(),
        0);
    EXPECT_EQ(
        cachinglayer::monitor::internal_load_admission_reserved_slots.Value(),
        0);
}

TEST_F(GrowingFooterTest, RowGroupFailureAndCancellationReleaseOnlySlot) {
    auto small = std::make_shared<CountedFileSystem>(
        MakePackedFile(0, 1).ValueOrDie(), keys);
    auto files =
        PrepareGrowingParquetFiles(keys, small, priority, nullptr, 1, 100);
    admission.SetCapacitySlots(1);
    folly::CancellationSource cancel;
    OpContext ctx(cancel.getToken());
    std::atomic<int> converted{0};
    auto consume =
        [&](size_t, const arrow::Table&, const folly::CancellationToken&) {
            ++converted;
            cancel.requestCancellation();
        };
    const auto before_failure = small->counts->opens.load();
    small->counts->fail_reads = true;
    try {
        TryReadGrowingRowGroups(keys, files, priority, &ctx, consume);
        FAIL() << "expected read failure";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::StorageError);
    }
    EXPECT_EQ(converted, 0);
    EXPECT_EQ(small->counts->opens, before_failure + 1);
    small->counts->fail_reads = false;
    try {
        TryReadGrowingRowGroups(keys, files, priority, &ctx, consume);
        FAIL() << "expected cancellation";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::FollyCancel);
    }
    EXPECT_EQ(converted, 1);
    EXPECT_EQ(small->counts->handles, 0);
    admission.UpdateMetrics();
    EXPECT_EQ(
        cachinglayer::monitor::internal_load_admission_reserved_bytes.Value(),
        0);
    EXPECT_EQ(
        cachinglayer::monitor::internal_load_admission_reserved_slots.Value(),
        0);
}

TEST_F(GrowingFooterTest, RowGroupFallbackDoesNotReadData) {
    auto files =
        PrepareGrowingParquetFiles(keys, fs, priority, nullptr, 1, 100);
    auto unexpected =
        [](size_t, const arrow::Table&, const folly::CancellationToken&) {
            FAIL() << "unexpected row group";
        };
    EXPECT_FALSE(
        TryReadGrowingRowGroups(keys, files, priority, nullptr, unexpected));
    EXPECT_EQ(fs->counts->data_reads, 0);

    auto small = std::make_shared<CountedFileSystem>(
        MakePackedFile(0, 1).ValueOrDie(), keys);
    files = PrepareGrowingParquetFiles(keys, small, priority, nullptr, 1, 100);
    storage::SetLoadAsyncReadEnabled(false);
    EXPECT_FALSE(
        TryReadGrowingRowGroups(keys, files, priority, nullptr, unexpected));
    EXPECT_EQ(small->counts->data_reads, 0);
}

TEST_F(GrowingFooterTest, OverlapsOpensAndReusesFootersInBinlogOrder) {
    std::promise<void> second_open;
    auto ready = second_open.get_future();
    std::atomic<int> started{0};
    fs->counts->on_open = [&](const std::string&) {
        const int index = ++started;
        if (index == 1) {
            EXPECT_EQ(ready.wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
        } else if (index == 2) {
            second_open.set_value();
        }
    };
    auto files =
        PrepareGrowingParquetFiles(keys, fs, priority, nullptr, 1, 100);
    ASSERT_EQ(files.size(), keys.size());
    EXPECT_EQ(fs->counts->opens, keys.size());
    EXPECT_EQ(fs->counts->handles, 0);
    const auto reads = fs->counts->footer_reads.load();
    EXPECT_GT(reads, 0);

    std::vector<std::string> opened;
    fs->counts->on_open = [&](const std::string& path) {
        opened.push_back(path);
    };
    for (const auto& file : files) {
        ASSERT_TRUE(file->MakeReader().ok());
    }
    EXPECT_EQ(opened, keys);
    EXPECT_EQ(fs->counts->footer_reads, reads);
    EXPECT_EQ(fs->counts->handles, 0);
}

TEST_F(GrowingFooterTest, OneSlotMakesProgressAndIsReturnedOnFailure) {
    admission.SetCapacitySlots(1);
    fs->counts->on_open = [&](const std::string&) {
        admission.UpdateMetrics();
        EXPECT_EQ(cachinglayer::monitor::internal_load_admission_reserved_slots
                      .Value(),
                  1);
        EXPECT_EQ(cachinglayer::monitor::internal_load_admission_reserved_bytes
                      .Value(),
                  0);
    };
    EXPECT_EQ(
        PrepareGrowingParquetFiles(keys, fs, priority, nullptr, 1, 100).size(),
        keys.size());
    EXPECT_EQ(fs->counts->handles, 0);

    const std::vector<std::string> files(128, "missing");
    const auto& submitted =
        monitor::internal_storage_pool_task_submitted_total_high;
    const auto before = submitted.Value();
    try {
        PrepareGrowingParquetFiles(files, fs, priority, nullptr, 1, 100);
        FAIL() << "expected missing file";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::StorageError);
        EXPECT_NE(std::string(e.what()).find("missing"), std::string::npos);
    }
    // After the first failure, cancelled siblings should skip rescheduling.
    EXPECT_LT(submitted.Value() - before, files.size());
    admission.UpdateMetrics();
    EXPECT_EQ(
        cachinglayer::monitor::internal_load_admission_reserved_slots.Value(),
        0);
    EXPECT_EQ(fs->counts->handles, 0);
}

TEST_F(GrowingFooterTest, CancelWhileWaitingForSlots) {
    using namespace std::chrono_literals;
    admission.SetCapacitySlots(1);
    auto lease = folly::coro::blockingWait(
        admission.AcquireAsync({0, 1}, LoadSchedulingPriority::High));
    folly::CancellationSource cancel;
    OpContext ctx(cancel.getToken());
    ctx.runtime_load_priority = LoadSchedulingPriority::Low;
    auto load = std::async(std::launch::async, [&] {
        return PrepareGrowingParquetFiles(keys, fs, priority, &ctx, 1, 100);
    });
    auto cleanup = folly::makeGuard([&] {
        cancel.requestCancellation();
        lease.Release();
    });

    const auto& pending =
        cachinglayer::monitor::internal_load_admission_pending_requests_low;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    do {
        admission.UpdateMetrics();
        if (pending.Value() >= 4) {
            break;
        }
        std::this_thread::sleep_for(1ms);
    } while (std::chrono::steady_clock::now() < deadline);
    EXPECT_EQ(pending.Value(), 4);
    cancel.requestCancellation();
    ASSERT_EQ(load.wait_for(5s), std::future_status::ready);
    try {
        load.get();
        FAIL() << "expected cancellation without releasing the occupied slot";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::FollyCancel);
    }
    admission.UpdateMetrics();
    EXPECT_EQ(pending.Value(), 0);
    EXPECT_EQ(fs->counts->opens, 0);
}

TEST_F(GrowingFooterTest, CancelDuringOpenDrainsIssuedRead) {
    admission.SetCapacitySlots(1);
    folly::CancellationSource cancel;
    OpContext ctx(cancel.getToken());
    fs->counts->on_open = [&](const std::string&) {
        cancel.requestCancellation();
    };
    try {
        PrepareGrowingParquetFiles(keys, fs, priority, &ctx, 1, 100);
        FAIL() << "expected cancellation";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::FollyCancel);
    }
    EXPECT_EQ(fs->counts->opens, 1);
    EXPECT_GT(fs->counts->footer_reads, 0);
    EXPECT_EQ(fs->counts->handles, 0);
    admission.UpdateMetrics();
    EXPECT_EQ(
        cachinglayer::monitor::internal_load_admission_reserved_slots.Value(),
        0);
}

TEST_F(MemoryPlannerFooterReuseTest, LoadWithStrategyPreCancelled) {
    folly::CancellationSource cancel_source;
    cancel_source.requestCancellation();
    milvus::OpContext op_ctx(cancel_source.getToken());

    const int opens_before = fs_->counts->opens.load();
    const int data_reads_before = fs_->counts->data_reads.load();
    auto channel = std::make_shared<ArrowReaderChannel>(2);

    try {
        LoadWithStrategy({kKey},
                         channel,
                         1024,
                         std::make_unique<ParallelDegreeSplitStrategy>(1),
                         {{0, 1, 2}},
                         fs_,
                         nullptr,
                         proto::common::LoadPriority::HIGH,
                         {prepared_},
                         &op_ctx);
        FAIL() << "expected ErrorCode::FollyCancel";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::FollyCancel);
    }

    std::shared_ptr<ArrowDataWrapper> wrapper;
    EXPECT_FALSE(channel->pop(wrapper));
    EXPECT_EQ(fs_->counts->opens.load(), opens_before);
    EXPECT_EQ(fs_->counts->data_reads.load(), data_reads_before);
    EXPECT_EQ(fs_->counts->handles.load(), 0);
}

TEST_F(MemoryPlannerFooterReuseTest,
       LoadWithStrategyMidLoadCancelStopsRemainingPreparedFiles) {
    auto data = MakePackedFile();
    ASSERT_TRUE(data.ok()) << data.status();
    const std::vector<std::string> keys = {
        "file-0.parquet", "file-1.parquet", "file-2.parquet"};
    auto multi_fs =
        std::make_shared<CountedFileSystem>(data.ValueOrDie(), keys);
    PreparedParquetFiles prepared;
    prepared.reserve(keys.size());
    for (const auto& key : keys) {
        auto result = PreparedParquetFile::Open(
            multi_fs, key, storage::GetReaderProperties());
        ASSERT_TRUE(result.ok()) << result.status();
        prepared.push_back(std::move(result).ValueOrDie());
    }
    const int opens_after_prepare = multi_fs->counts->opens.load();
    ASSERT_EQ(opens_after_prepare, 3);

    folly::CancellationSource cancel_source;
    multi_fs->counts->on_data_read = [&cancel_source]() {
        cancel_source.requestCancellation();
    };
    milvus::OpContext op_ctx(cancel_source.getToken());

    auto channel = std::make_shared<ArrowReaderChannel>(4);
    try {
        LoadWithStrategy(keys,
                         channel,
                         1024,
                         std::make_unique<ParallelDegreeSplitStrategy>(1),
                         {{0}, {0}, {0}},
                         multi_fs,
                         nullptr,
                         proto::common::LoadPriority::HIGH,
                         prepared,
                         &op_ctx);
        FAIL() << "expected ErrorCode::FollyCancel";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::FollyCancel);
    }

    // Channel must be closed even on cancellation; only file-0 was opened for read.
    std::shared_ptr<ArrowDataWrapper> wrapper;
    while (channel->pop(wrapper)) {
    }
    EXPECT_EQ(multi_fs->counts->opens.load() - opens_after_prepare, 1);
    EXPECT_EQ(multi_fs->counts->handles.load(), 0);
}

TEST_F(MemoryPlannerFooterReuseTest,
       LoadWithStrategyMidLoadCancelSkipsUnpreparedFiles) {
    auto data = MakePackedFile();
    ASSERT_TRUE(data.ok()) << data.status();
    const std::vector<std::string> keys = {
        "file-0.parquet", "file-1.parquet", "file-2.parquet"};
    auto multi_fs =
        std::make_shared<CountedFileSystem>(data.ValueOrDie(), keys);

    folly::CancellationSource cancel_source;
    multi_fs->counts->on_data_read = [&cancel_source]() {
        cancel_source.requestCancellation();
    };
    milvus::OpContext op_ctx(cancel_source.getToken());

    auto channel = std::make_shared<ArrowReaderChannel>(4);
    try {
        LoadWithStrategy(keys,
                         channel,
                         1024,
                         std::make_unique<ParallelDegreeSplitStrategy>(1),
                         {{0}, {0}, {0}},
                         multi_fs,
                         nullptr,
                         proto::common::LoadPriority::HIGH,
                         {},
                         &op_ctx);
        FAIL() << "expected ErrorCode::FollyCancel";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::FollyCancel);
    }

    std::shared_ptr<ArrowDataWrapper> wrapper;
    while (channel->pop(wrapper)) {
    }
    // 1 open for file-0 PreparedParquetFile::Open + 1 open for file-0 MakeReader.
    // file-1 and file-2 must never be opened.
    EXPECT_EQ(multi_fs->counts->opens.load(), 2);
    EXPECT_EQ(multi_fs->counts->handles.load(), 0);
}

}  // namespace
}  // namespace milvus::segcore
