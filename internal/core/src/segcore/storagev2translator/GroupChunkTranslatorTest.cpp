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

#include <arrow/api.h>
#include <arrow/record_batch.h>
#include <parquet/properties.h>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include "segcore/default_fs.h"

#include "NamedType/underlying_functionalities.hpp"
#include "cachinglayer/Utils.h"
#include "common/Common.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/GroupChunk.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "filemanager/InputStream.h"
#include "folly/executors/ManualExecutor.h"
#include "gtest/gtest.h"
#include "index/skipindex_stats/SkipIndexStats.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/common/metadata.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "milvus-storage/packed/writer.h"
#include "mmap/ChunkedColumnGroup.h"
#include "mmap/Types.h"
#include "pb/common.pb.h"
#include "segcore/Collection.h"
#include "segcore/Utils.h"
#include "segcore/memory_planner.h"
#include "segcore/storagev2translator/GroupCTMeta.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/storagev2translator/GroupChunkTranslator.h"
#include "storage/EntryStreamUtils.h"
#include "cachinglayer/LoadAdmissionController.h"
#include "cachinglayer/LoadOverheadController.h"
#include "storage/LoadConfig.h"
#include <folly/ScopeGuard.h>
#include <folly/coro/BlockingWait.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/system/ThreadName.h>
#include <future>
#include "test_utils/Constants.h"
#include "test_utils/CountedFileSystem.h"
#include "storage/KeyRetriever.h"
#include "storage/StatusToErrorCode.h"
#include <folly/CancellationToken.h>
#include "test_utils/DataGen.h"

using namespace milvus;
using namespace milvus::segcore;
using namespace milvus::segcore::storagev2translator;

class GroupChunkTranslatorTest : public ::testing::TestWithParam<bool> {
    void
    SetUp() override {
        fs_ = milvus::segcore::GetDefaultArrowFileSystem();
        schema_ = CreateTestSchema();
        arrow_schema_ = schema_->ConvertToArrowSchema();
        int64_t per_batch = 1000;
        int64_t n_batch = 3;
        int64_t dim = 128;
        // Write data to storage v2
        paths_ = std::vector<std::string>{path_ + "/19530.parquet"};
        auto column_groups = std::vector<std::vector<int>>{
            {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}};
        auto writer_memory = 16 * 1024 * 1024;
        auto storage_config = milvus_storage::StorageConfig();
        auto result = milvus_storage::PackedRecordBatchWriter::Make(
            fs_,
            paths_,
            arrow_schema_,
            storage_config,
            column_groups,
            writer_memory,
            ::parquet::default_writer_properties());
        EXPECT_TRUE(result.ok());
        auto writer = result.ValueOrDie();
        for (int64_t i = 0; i < n_batch; i++) {
            auto dataset = DataGen(schema_, per_batch);
            auto record_batch =
                ConvertToArrowRecordBatch(dataset, dim, arrow_schema_);

            EXPECT_TRUE(writer->Write(record_batch).ok());
        }
        EXPECT_TRUE(writer->Close().ok());
    }

 protected:
    ~GroupChunkTranslatorTest() {
        if (GetParam()) {  // if use_mmap is true
            std::string mmap_dir = std::to_string(segment_id_);
            if (std::filesystem::exists(mmap_dir)) {
                std::filesystem::remove_all(mmap_dir);
            }
        }
    }

    SchemaPtr schema_;
    milvus_storage::ArrowFileSystemPtr fs_;
    std::shared_ptr<arrow::Schema> arrow_schema_;
    std::string path_ = TestLocalPath;

    std::vector<std::string> paths_;
    int64_t segment_id_ = 0;

    // Two files, each with several row groups. Non-adjacent cids force
    // separate batches while a request confined to file 1 leaves file 0 cold.
    std::unique_ptr<GroupChunkTranslator>
    MakeFooterReuseTranslator(
        const std::shared_ptr<test::CountedFileSystem>& fs,
        std::vector<std::string>& files) {
        files = {path_ + "/footer_scope_0.parquet",
                 path_ + "/footer_scope_1.parquet"};
        auto write_paths = std::vector<std::string>{files[0]};
        auto groups = std::vector<std::vector<int>>{
            {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}};
        auto config = milvus_storage::StorageConfig();
        auto result = milvus_storage::PackedRecordBatchWriter::Make(
            fs_,
            write_paths,
            arrow_schema_,
            config,
            groups,
            1024 * 1024,
            parquet::default_writer_properties());
        AssertInfo(result.ok(), "failed to create footer test writer");
        auto writer = std::move(result).ValueOrDie();
        int64_t rows = 0;
        for (int i = 0; i < 12; ++i) {
            auto data = DataGen(schema_, 1000);
            auto batch = ConvertToArrowRecordBatch(data, 128, arrow_schema_);
            rows += batch->num_rows();
            AssertInfo(writer->Write(batch).ok(),
                       "failed to write footer test file");
        }
        AssertInfo(writer->Close().ok(), "failed to close footer test file");
        AssertInfo(fs_->CopyFile(files[0], files[1]).ok(),
                   "failed to copy footer test file");
        auto metadata = LoadGroupChunkMetadata(files, {}, "test_footer_scope");
        AssertInfo(metadata.row_group_meta_list[0].size() >= 3,
                   "footer test requires at least three row groups");
        return std::make_unique<GroupChunkTranslator>(
            segment_id_,
            GroupChunkType::DEFAULT,
            schema_->get_fields(),
            FieldDataInfo(0, rows * 2, TestLocalPath),
            fs,
            files,
            std::move(metadata.row_group_meta_list),
            GetParam(),
            true,
            schema_->get_field_ids().size(),
            proto::common::LoadPriority::LOW,
            "disable",
            MmapChunkWritebackMode::Disabled,
            /* force_one_row_group_per_cell */ true);
    }
};

TEST_P(GroupChunkTranslatorTest, FooterReuseScopedToRequestedFilesAndCall) {
    auto fs = std::make_shared<test::CountedFileSystem>(fs_);
    std::vector<std::string> files;
    auto translator = MakeFooterReuseTranslator(fs, files);
    auto untouched = fs->CountsFor(files[0]);
    auto requested = fs->CountsFor(files[1]);
    // Metadata discovery uses fs_, so the translator must start with no
    // footer references or counted handles from construction.
    EXPECT_EQ(requested->opens, 0);
    const int before_probe = requested->footer_reads;
    const auto bytes_before_probe = requested->footer_bytes.load();
    auto probe = milvus_storage::PreparedParquetFile::Open(
        fs, files[1], storage::GetReaderProperties());
    ASSERT_TRUE(probe.ok()) << probe.status();
    const int reads_per_prepare = requested->footer_reads - before_probe;
    const auto bytes_per_prepare = requested->footer_bytes - bytes_before_probe;
    ASSERT_GT(reads_per_prepare, 0);
    auto reader = probe.ValueOrDie()->MakeReader();
    ASSERT_TRUE(reader.ok()) << reader.status();
    std::weak_ptr<parquet::FileMetaData> footer =
        reader.ValueOrDie()->file_metadata()->GetParquetMetadata();
    reader.ValueOrDie().reset();
    probe.ValueOrDie().reset();
    EXPECT_TRUE(footer.expired());
    EXPECT_EQ(requested->handles, 0);
    const int baseline = requested->footer_reads;
    const auto baseline_bytes = requested->footer_bytes.load();
    const int baseline_opens = requested->opens;
    // Keep original file_idx=1, and split the same file into two batches.
    const std::vector<cachinglayer::cid_t> cids{
        translator->get_global_row_group_idx(1, 0),
        translator->get_global_row_group_idx(1, 2)};
    for (int call = 1; call <= 2; ++call) {
        auto cells = translator->get_cells(nullptr, cids);
        EXPECT_EQ(cells.size(), cids.size());
        EXPECT_EQ(requested->footer_reads, baseline + call * reads_per_prepare);
        // A preparation also probes the 4-byte encryption marker. Two legacy
        // per-batch footer reads can accidentally match that read count, so
        // also check bytes and the probe + two independent reader opens.
        EXPECT_EQ(requested->footer_bytes,
                  baseline_bytes + call * bytes_per_prepare);
        EXPECT_EQ(requested->opens, baseline_opens + call * 3);
        EXPECT_EQ(requested->handles, 0);
        EXPECT_EQ(untouched->opens, 0);
        EXPECT_EQ(untouched->footer_reads, 0);
    }
    EXPECT_TRUE(translator->get_cells(nullptr, {}).empty());
    EXPECT_EQ(requested->footer_reads, baseline + 2 * reads_per_prepare);
}

TEST_P(GroupChunkTranslatorTest,
       FooterPreparationFailurePreservesCodeAndReleasesFiles) {
    auto fs = std::make_shared<test::CountedFileSystem>(fs_);
    std::vector<std::string> files;
    auto translator = MakeFooterReuseTranslator(fs, files);
    auto failure = milvus_storage::MakeExtendError(
        milvus_storage::ExtendStatusCode::StorageTransientThrottling,
        "injected throttle",
        "");
    fs->before_open = [&](const std::string& path) {
        return path == files[1] ? failure : arrow::Status::OK();
    };
    const std::vector<cachinglayer::cid_t> cids{
        translator->get_global_row_group_idx(0, 0),
        translator->get_global_row_group_idx(1, 0)};
    try {
        translator->get_cells(nullptr, cids);
        FAIL() << "expected preparation failure";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::StorageTransientError);
    }
    EXPECT_GT(fs->CountsFor(files[0])->footer_reads, 0);
    EXPECT_EQ(fs->CountsFor(files[0])->handles, 0);
    fs->before_open = {};
    auto before = fs->CountsFor(files[0])->footer_reads.load();
    EXPECT_EQ(translator->get_cells(nullptr, cids).size(), cids.size());
    EXPECT_GT(fs->CountsFor(files[0])->footer_reads, before);
    EXPECT_EQ(fs->CountsFor(files[1])->handles, 0);
}

TEST_P(GroupChunkTranslatorTest,
       CancellationDuringPreparationStopsBeforeNextFile) {
    auto fs = std::make_shared<test::CountedFileSystem>(fs_);
    std::vector<std::string> files;
    auto translator = MakeFooterReuseTranslator(fs, files);
    folly::CancellationSource source;
    OpContext ctx(source.getToken());
    fs->before_open = [&](const std::string&) {
        source.requestCancellation();
        return arrow::Status::OK();
    };
    const std::vector<cachinglayer::cid_t> cids{
        translator->get_global_row_group_idx(0, 0),
        translator->get_global_row_group_idx(1, 0)};
    try {
        translator->get_cells(&ctx, cids);
        FAIL() << "expected cancellation";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }
    EXPECT_EQ(fs->CountsFor(files[0])->handles, 0);
    EXPECT_EQ(fs->CountsFor(files[1])->opens, 0);
}

TEST_P(GroupChunkTranslatorTest,
       FailedBatchClosesReadersAndRepreparesOnReload) {
    auto fs = std::make_shared<test::CountedFileSystem>(fs_);
    std::vector<std::string> files;
    auto translator = MakeFooterReuseTranslator(fs, files);
    auto counts = fs->CountsFor(files[0]);
    counts->fail_data_reads = true;
    const std::vector<cachinglayer::cid_t> cids{
        translator->get_global_row_group_idx(0, 0),
        translator->get_global_row_group_idx(0, 2)};
    try {
        translator->get_cells(nullptr, cids);
        FAIL() << "expected batch read failure";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::StorageError);
    }
    EXPECT_EQ(counts->handles, 0);
    auto before = counts->footer_reads.load();
    counts->fail_data_reads = false;
    EXPECT_EQ(translator->get_cells(nullptr, cids).size(), cids.size());
    EXPECT_GT(counts->footer_reads, before);
    EXPECT_EQ(counts->handles, 0);
}

TEST_P(GroupChunkTranslatorTest,
       AsyncPreparationYieldsAndPreservesRequestedOrder) {
    for (const auto priority : {proto::common::LoadPriority::HIGH,
                                proto::common::LoadPriority::LOW}) {
        SCOPED_TRACE(static_cast<int>(priority));
        auto fs = std::make_shared<test::CountedFileSystem>(fs_);
        std::vector<std::string> files;
        auto translator = MakeFooterReuseTranslator(fs, files);
        OpContext ctx;
        ctx.runtime_load_priority = ToLoadSchedulingPriority(priority);
        folly::CPUThreadPoolExecutor executor(1);
        std::promise<std::string> opened;
        auto opened_future = opened.get_future();
        std::promise<void> release;
        auto released = release.get_future().share();
        std::atomic<bool> first_open{true};
        fs->before_open = [&](const std::string&) {
            if (first_open.exchange(false)) {
                opened.set_value(folly::getCurrentThreadName().value_or(""));
                released.wait();
            }
            return arrow::Status::OK();
        };
        const std::vector<cachinglayer::cid_t> cids{
            translator->get_global_row_group_idx(1, 2),
            translator->get_global_row_group_idx(0, 0),
            translator->get_global_row_group_idx(1, 0)};
        auto operation = std::async(std::launch::async, [&] {
            return folly::coro::blockingWait(folly::coro::co_withExecutor(
                folly::getKeepAliveToken(&executor),
                translator->get_cells_async(&ctx, cids)));
        });
        auto unblock = folly::makeGuard([&] { release.set_value(); });
        ASSERT_EQ(opened_future.wait_for(std::chrono::seconds(3)),
                  std::future_status::ready);
        const auto prefix = priority == proto::common::LoadPriority::HIGH
                                ? "HIGH_SEGC_POOL"
                                : "LOW_SEGC_POOL";
        EXPECT_TRUE(opened_future.get().starts_with(prefix));
        auto marker = std::make_shared<std::promise<void>>();
        auto marker_future = marker->get_future();
        executor.add([marker] { marker->set_value(); });
        EXPECT_EQ(marker_future.wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        EXPECT_EQ(operation.wait_for(std::chrono::milliseconds(20)),
                  std::future_status::timeout);
        release.set_value();
        unblock.dismiss();
        ASSERT_EQ(operation.wait_for(std::chrono::seconds(10)),
                  std::future_status::ready);
        const auto cells = operation.get();
        ASSERT_EQ(cells.size(), cids.size());
        for (size_t i = 0; i < cids.size(); ++i) {
            EXPECT_EQ(cells[i].first, cids[i]);
            EXPECT_GT(cells[i].second->RowNums(), 0);
        }
        EXPECT_EQ(fs->CountsFor(files[0])->handles.load(), 0);
        EXPECT_EQ(fs->CountsFor(files[1])->handles.load(), 0);
    }
}

TEST_P(GroupChunkTranslatorTest, AsyncCancellationDrainsPreparation) {
    auto fs = std::make_shared<test::CountedFileSystem>(fs_);
    std::vector<std::string> files;
    auto translator = MakeFooterReuseTranslator(fs, files);
    folly::CPUThreadPoolExecutor executor(1);
    folly::CancellationSource cancellation;
    std::promise<void> opened;
    auto opened_future = opened.get_future();
    std::promise<void> release;
    auto released = release.get_future().share();
    fs->before_open = [&](const std::string&) {
        opened.set_value();
        released.wait();
        return arrow::Status::OK();
    };
    const std::vector<cachinglayer::cid_t> cids{0};
    auto operation = std::async(std::launch::async, [&] {
        return folly::coro::blockingWait(folly::coro::co_withExecutor(
            &executor,
            folly::coro::co_withCancellation(
                cancellation.getToken(),
                translator->get_cells_async(nullptr, cids))));
    });
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    ASSERT_EQ(opened_future.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    cancellation.requestCancellation();
    EXPECT_EQ(operation.wait_for(std::chrono::milliseconds(30)),
              std::future_status::timeout);
    release.set_value();
    unblock.dismiss();
    ASSERT_EQ(operation.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    try {
        operation.get();
        FAIL() << "expected cancellation after draining preparation";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }
    EXPECT_EQ(fs->CountsFor(files[0])->handles.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[0])->data_reads.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->opens.load(), 0);
}

TEST_P(GroupChunkTranslatorTest,
       DisabledDriverPrefetchCancelStopsBeforeSecondFileOpen) {
    using namespace std::chrono_literals;
    const bool previous_driver_prefetch =
        ENABLE_DRIVER_PREFETCH.exchange(false);
    auto restore_prefetch = folly::makeGuard(
        [&] { ENABLE_DRIVER_PREFETCH.store(previous_driver_prefetch); });

    auto fs = std::make_shared<test::CountedFileSystem>(fs_);
    std::vector<std::string> files;
    auto translator = MakeFooterReuseTranslator(fs, files);
    const auto file1_cid =
        static_cast<int64_t>(translator->get_global_row_group_idx(1, 0));
    auto group = std::make_shared<ChunkedColumnGroup>(std::move(translator));
    const auto pk_fid = schema_->get_primary_field_id().value();
    auto column =
        std::make_shared<ProxyChunkColumn>(group, pk_fid, (*schema_)[pk_fid]);

    std::promise<void> first_open_entered;
    auto first_entered = first_open_entered.get_future();
    std::promise<void> release_first_open;
    auto release_first = release_first_open.get_future().share();
    std::atomic<bool> blocked_first{false};
    fs->before_open = [&](const std::string& path) {
        if (path == files[0] && !blocked_first.exchange(true)) {
            first_open_entered.set_value();
            release_first.wait();
        }
        return arrow::Status::OK();
    };

    folly::CancellationSource cancel_source;
    OpContext scan_ctx(cancel_source.getToken());
    auto options = ColumnInterface::ScanOptions::ForData(
        0, ColumnInterface::TargetType::Int64);
    options.prefetch = true;
    options.prefetch_group = 0;

    auto scan_future = std::async(
        std::launch::async, [&] { return column->Scan(&scan_ctx, options); });
    auto unblock = folly::makeGuard([&] {
        if (blocked_first.load()) {
            try {
                release_first_open.set_value();
            } catch (const std::future_error&) {
            }
        }
        if (scan_future.valid()) {
            scan_future.wait();
        }
    });

    ASSERT_EQ(first_entered.wait_for(5s), std::future_status::ready);
    cancel_source.requestCancellation();
    release_first_open.set_value();
    unblock.dismiss();

    ASSERT_EQ(scan_future.wait_for(5s), std::future_status::ready);
    try {
        (void)scan_future.get();
        FAIL() << "expected FollyCancel from cancelled raw scan";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }

    // First file was prepared only once (never reopened by MakeReader and zero
    // data reads submitted after cancel), and second file was never opened.
    EXPECT_EQ(fs->CountsFor(files[0])->opens.load(), 1);
    EXPECT_EQ(fs->CountsFor(files[0])->data_reads.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->opens.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->data_reads.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[0])->handles.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->handles.load(), 0);

    // Remaining claimed cells from both files must be returned to demand so
    // subsequent uncancelled demand reads load cleanly.
    fs->before_open = {};
    OpContext demand_ctx;
    auto chunk0 = column->GetChunk(&demand_ctx, 0);
    ASSERT_NE(chunk0.get(), nullptr);
    EXPECT_GT(chunk0.get()->RowNums(), 0);
    EXPECT_GT(fs->CountsFor(files[0])->data_reads.load(), 0);
    auto chunk1 = column->GetChunk(&demand_ctx, file1_cid);
    ASSERT_NE(chunk1.get(), nullptr);
    EXPECT_GT(chunk1.get()->RowNums(), 0);
    EXPECT_GT(fs->CountsFor(files[1])->opens.load(), 0);
    EXPECT_GT(fs->CountsFor(files[1])->data_reads.load(), 0);
}

TEST_P(GroupChunkTranslatorTest,
       DisabledDriverPrefetchCancelPreservesStartedDataRead) {
    using namespace std::chrono_literals;
    const bool previous_driver_prefetch =
        ENABLE_DRIVER_PREFETCH.exchange(false);
    auto restore_prefetch = folly::makeGuard(
        [&] { ENABLE_DRIVER_PREFETCH.store(previous_driver_prefetch); });

    // Limit admission to one slot so batch 0's ReadCellBatch starts while
    // batch 1 (file 1) cannot race ahead and open file 1 before cancellation.
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    const auto prev_bytes = budget.CapacityBytes();
    const auto prev_slots = budget.CapacitySlots();
    budget.SetCapacityBytes(0);
    budget.SetCapacitySlots(1);
    auto restore_budget = folly::makeGuard([&] {
        budget.SetCapacityBytes(prev_bytes);
        budget.SetCapacitySlots(prev_slots);
    });

    auto fs = std::make_shared<test::CountedFileSystem>(fs_);
    std::vector<std::string> files;
    auto translator = MakeFooterReuseTranslator(fs, files);
    const auto file0_cid =
        static_cast<int64_t>(translator->get_global_row_group_idx(0, 0));
    auto group = std::make_shared<ChunkedColumnGroup>(std::move(translator));
    const auto pk_fid = schema_->get_primary_field_id().value();
    auto column =
        std::make_shared<ProxyChunkColumn>(group, pk_fid, (*schema_)[pk_fid]);

    // First open of file 0 is PreparedParquetFile::Open; the second open comes
    // from MakeReader inside an already-submitted ReadCellBatch data read.
    std::atomic<int> file0_open_calls{0};
    std::promise<void> data_read_started_p;
    auto data_read_started = data_read_started_p.get_future();
    std::promise<void> release_data_read_p;
    auto release_data_read = release_data_read_p.get_future().share();
    fs->before_open = [&](const std::string& path) {
        if (path == files[0]) {
            const int call = ++file0_open_calls;
            if (call == 2) {
                data_read_started_p.set_value();
                release_data_read.wait();
            }
        }
        return arrow::Status::OK();
    };

    folly::CancellationSource cancel_source;
    OpContext scan_ctx(cancel_source.getToken());
    auto options = ColumnInterface::ScanOptions::ForData(
        0, ColumnInterface::TargetType::Int64);
    options.prefetch = true;
    options.prefetch_group = 0;

    auto scan_future = std::async(
        std::launch::async, [&] { return column->Scan(&scan_ctx, options); });
    auto unblock = folly::makeGuard([&] {
        try {
            release_data_read_p.set_value();
        } catch (const std::future_error&) {
        }
        if (scan_future.valid()) {
            scan_future.wait();
        }
    });

    ASSERT_EQ(data_read_started.wait_for(5s), std::future_status::ready);

    // Join cell 0 from a peer demand reader while batch 0's data read is
    // already in flight, then cancel the prefetching scan.
    OpContext peer_ctx;
    folly::ManualExecutor peer_exec;
    auto peer_future = group->TestCacheSlot()
                           ->PinCells(&peer_ctx, {file0_cid})
                           .via(&peer_exec);
    peer_exec.drain();
    EXPECT_FALSE(peer_future.isReady());
    cancel_source.requestCancellation();
    release_data_read_p.set_value();
    unblock.dismiss();

    // The already-started shared data read must complete and publish cell 0 for
    // the peer without cancelling or reopening file 0, while the cancelled scan
    // returns FollyCancel and file 1 is never opened.
    peer_exec.waitFor(peer_future);
    auto peer_accessor = std::move(peer_future).get();
    ASSERT_NE(peer_accessor, nullptr);
    auto* peer_group_chunk = peer_accessor->get_cell_of(file0_cid);
    ASSERT_NE(peer_group_chunk, nullptr);
    auto* peer_chunk = peer_group_chunk->GetChunkRaw(pk_fid);
    ASSERT_NE(peer_chunk, nullptr);
    EXPECT_GT(peer_chunk->RowNums(), 0);

    ASSERT_EQ(scan_future.wait_for(5s), std::future_status::ready);
    try {
        (void)scan_future.get();
        FAIL() << "expected FollyCancel from cancelled raw scan";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }

    EXPECT_EQ(fs->CountsFor(files[0])->opens.load(), 2);
    EXPECT_GT(fs->CountsFor(files[0])->data_reads.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->opens.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->data_reads.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[0])->handles.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->handles.load(), 0);
}

TEST_P(GroupChunkTranslatorTest,
       RollingPrefetchCancelStopsBeforeSecondFileOpen) {
    using namespace std::chrono_literals;

    auto fs = std::make_shared<test::CountedFileSystem>(fs_);
    std::vector<std::string> files;
    auto translator = MakeFooterReuseTranslator(fs, files);
    const auto file1_cid =
        static_cast<int64_t>(translator->get_global_row_group_idx(1, 0));
    auto group = std::make_shared<ChunkedColumnGroup>(std::move(translator));
    const auto pk_fid = schema_->get_primary_field_id().value();
    auto column =
        std::make_shared<ProxyChunkColumn>(group, pk_fid, (*schema_)[pk_fid]);

    std::promise<void> first_open_entered;
    auto first_entered = first_open_entered.get_future();
    std::promise<void> release_first_open;
    auto release_first = release_first_open.get_future().share();
    std::atomic<bool> blocked_first{false};
    fs->before_open = [&](const std::string& path) {
        if (path == files[0] && !blocked_first.exchange(true)) {
            first_open_entered.set_value();
            release_first.wait();
        }
        return arrow::Status::OK();
    };

    folly::CancellationSource cancel_source;
    OpContext scan_ctx(cancel_source.getToken());
    auto options = ColumnInterface::ScanOptions::ForData(
        0, ColumnInterface::TargetType::Int64);
    options.prefetch = true;
    options.prefetch_group = 1;

    auto cursor = column->Scan(&scan_ctx, options);
    ASSERT_NE(cursor, nullptr);
    auto unblock = folly::makeGuard([&] {
        try {
            release_first_open.set_value();
        } catch (const std::future_error&) {
        }
        cursor.reset();
    });

    ASSERT_EQ(first_entered.wait_for(5s), std::future_status::ready);
    cancel_source.requestCancellation();
    release_first_open.set_value();
    cursor.reset();
    unblock.dismiss();

    // First file was prepared only once (never reopened by MakeReader and zero
    // data reads submitted after cancel), and second file was never opened.
    EXPECT_EQ(fs->CountsFor(files[0])->opens.load(), 1);
    EXPECT_EQ(fs->CountsFor(files[0])->data_reads.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->opens.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->data_reads.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[0])->handles.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->handles.load(), 0);

    // Remaining claimed cells from both files must be returned to demand so
    // subsequent uncancelled demand reads load cleanly.
    fs->before_open = {};
    OpContext demand_ctx;
    auto chunk0 = column->GetChunk(&demand_ctx, 0);
    ASSERT_NE(chunk0.get(), nullptr);
    EXPECT_GT(chunk0.get()->RowNums(), 0);
    EXPECT_GT(fs->CountsFor(files[0])->data_reads.load(), 0);
    auto chunk1 = column->GetChunk(&demand_ctx, file1_cid);
    ASSERT_NE(chunk1.get(), nullptr);
    EXPECT_GT(chunk1.get()->RowNums(), 0);
    EXPECT_GT(fs->CountsFor(files[1])->opens.load(), 0);
    EXPECT_GT(fs->CountsFor(files[1])->data_reads.load(), 0);
}

TEST_P(GroupChunkTranslatorTest,
       RollingPrefetchCancelPreservesStartedDataRead) {
    using namespace std::chrono_literals;

    // Limit admission to one slot so batch 0's ReadCellBatch starts while
    // batch 1 (file 1) cannot race ahead and open file 1 before cancellation.
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    const auto prev_bytes = budget.CapacityBytes();
    const auto prev_slots = budget.CapacitySlots();
    budget.SetCapacityBytes(0);
    budget.SetCapacitySlots(1);
    auto restore_budget = folly::makeGuard([&] {
        budget.SetCapacityBytes(prev_bytes);
        budget.SetCapacitySlots(prev_slots);
    });

    auto fs = std::make_shared<test::CountedFileSystem>(fs_);
    std::vector<std::string> files;
    auto translator = MakeFooterReuseTranslator(fs, files);
    const auto file0_cid =
        static_cast<int64_t>(translator->get_global_row_group_idx(0, 0));
    const auto file1_cid =
        static_cast<int64_t>(translator->get_global_row_group_idx(1, 0));
    auto group = std::make_shared<ChunkedColumnGroup>(std::move(translator));
    const auto pk_fid = schema_->get_primary_field_id().value();
    auto column =
        std::make_shared<ProxyChunkColumn>(group, pk_fid, (*schema_)[pk_fid]);

    // First open of file 0 is PreparedParquetFile::Open; the second open comes
    // from MakeReader inside an already-submitted ReadCellBatch data read.
    std::atomic<int> file0_open_calls{0};
    std::promise<void> data_read_started_p;
    auto data_read_started = data_read_started_p.get_future();
    std::promise<void> release_data_read_p;
    auto release_data_read = release_data_read_p.get_future().share();
    fs->before_open = [&](const std::string& path) {
        if (path == files[0]) {
            const int call = ++file0_open_calls;
            if (call == 2) {
                data_read_started_p.set_value();
                release_data_read.wait();
            }
        }
        return arrow::Status::OK();
    };

    folly::CancellationSource cancel_source;
    OpContext scan_ctx(cancel_source.getToken());
    auto options = ColumnInterface::ScanOptions::ForData(
        0, ColumnInterface::TargetType::Int64);
    options.prefetch = true;
    options.prefetch_group = 1;

    auto cursor = column->Scan(&scan_ctx, options);
    ASSERT_NE(cursor, nullptr);
    auto unblock = folly::makeGuard([&] {
        try {
            release_data_read_p.set_value();
        } catch (const std::future_error&) {
        }
        cursor.reset();
    });

    ASSERT_EQ(data_read_started.wait_for(5s), std::future_status::ready);

    // Join cell 0 from a peer demand reader while batch 0's data read is
    // already in flight, then cancel the rolling prefetch request.
    OpContext peer_ctx;
    folly::ManualExecutor peer_exec;
    auto peer_future = group->TestCacheSlot()
                           ->PinCells(&peer_ctx, {file0_cid})
                           .via(&peer_exec);
    peer_exec.drain();
    EXPECT_FALSE(peer_future.isReady());
    cancel_source.requestCancellation();
    release_data_read_p.set_value();

    // The already-started shared data read must complete and publish cell 0 for
    // the peer without cancelling or reopening file 0, while file 1 is never
    // opened by the cancelled rolling prefetch window.
    peer_exec.waitFor(peer_future);
    auto peer_accessor = std::move(peer_future).get();
    ASSERT_NE(peer_accessor, nullptr);
    auto* peer_group_chunk = peer_accessor->get_cell_of(file0_cid);
    ASSERT_NE(peer_group_chunk, nullptr);
    auto* peer_chunk = peer_group_chunk->GetChunkRaw(pk_fid);
    ASSERT_NE(peer_chunk, nullptr);
    EXPECT_GT(peer_chunk->RowNums(), 0);

    cursor.reset();
    unblock.dismiss();

    EXPECT_EQ(fs->CountsFor(files[0])->opens.load(), 2);
    EXPECT_GT(fs->CountsFor(files[0])->data_reads.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->opens.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->data_reads.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[0])->handles.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->handles.load(), 0);

    // Unsubmitted file 1 cells were returned to demand and load cleanly later.
    fs->before_open = {};
    OpContext demand_ctx;
    auto chunk1 = column->GetChunk(&demand_ctx, file1_cid);
    ASSERT_NE(chunk1.get(), nullptr);
    EXPECT_GT(chunk1.get()->RowNums(), 0);
    EXPECT_GT(fs->CountsFor(files[1])->opens.load(), 0);
    EXPECT_GT(fs->CountsFor(files[1])->data_reads.load(), 0);
}

TEST_P(GroupChunkTranslatorTest, SpeculativeAdmissionRejectionSkipsFileOpen) {
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    const auto prev_bytes = budget.CapacityBytes();
    const auto prev_slots = budget.CapacitySlots();
    budget.SetCapacityBytes(0);
    budget.SetCapacitySlots(1);
    auto restore_budget = folly::makeGuard([&] {
        budget.SetCapacityBytes(prev_bytes);
        budget.SetCapacitySlots(prev_slots);
    });
    ASSERT_TRUE(
        budget.TryAcquire({0, 1}, milvus::LoadSchedulingPriority::High));
    auto release_occupied = folly::makeGuard([&] { budget.Release({0, 1}); });

    auto fs = std::make_shared<test::CountedFileSystem>(fs_);
    std::vector<std::string> files;
    auto translator = MakeFooterReuseTranslator(fs, files);
    const std::vector<cachinglayer::cid_t> cids{
        translator->get_global_row_group_idx(0, 0),
        translator->get_global_row_group_idx(1, 0)};

    OpContext ctx;
    ctx.speculative = true;
    EXPECT_THROW(folly::coro::blockingWait(translator->load_cells(
                     &ctx,
                     cids,
                     [](cachinglayer::cid_t, std::unique_ptr<GroupChunk>) {
                         ADD_FAILURE()
                             << "rejected speculative load must not publish";
                     },
                     /*speculative=*/true)),
                 cachinglayer::PrefetchDeferred);
    EXPECT_EQ(fs->CountsFor(files[0])->opens.load(), 0);
    EXPECT_EQ(fs->CountsFor(files[1])->opens.load(), 0);
}

TEST_P(GroupChunkTranslatorTest, TestWithMmap) {
    const auto previous_enabled = milvus::storage::LoadAsyncReadEnabled();
    auto restore_mode = folly::makeGuard(
        [&] { milvus::storage::SetLoadAsyncReadEnabled(previous_enabled); });
    milvus::storage::SetLoadAsyncReadEnabled(false);
    auto temp_dir =
        std::filesystem::path(TestLocalPath) / "gctt_test_with_mmap";
    std::filesystem::create_directory(temp_dir);

    auto use_mmap = GetParam();
    std::unordered_map<FieldId, FieldMeta> field_metas = schema_->get_fields();
    auto column_group_info = FieldDataInfo(0, 3000, temp_dir.string());
    const auto make_translator = [&] {
        auto metadata = LoadGroupChunkMetadata(paths_, {}, "test_group_chunk");

        return std::make_unique<GroupChunkTranslator>(
            segment_id_,
            GroupChunkType::DEFAULT,
            field_metas,
            column_group_info,
            fs_,
            paths_,
            std::move(metadata.row_group_meta_list),
            use_mmap,
            true,
            schema_->get_field_ids().size(),
            milvus::proto::common::LoadPriority::LOW,
            /* warmup_policy */ "",
            MmapChunkWritebackMode::Disabled);
    };
    auto translator = make_translator();
    milvus::storage::SetLoadAsyncReadEnabled(true);
    EXPECT_FALSE(
        make_translator()->meta()->loading_overhead_config.has_value());
    milvus::storage::SetLoadAsyncReadEnabled(false);

    auto memory_group =
        milvus::cachinglayer::LoadMemoryOverheadController::GetInstance()
            .GetOrCreate(milvus::storage::InitialLoadOverheadExecutorSlots());
    ASSERT_TRUE(translator->meta()->loading_overhead_config.has_value());
    ASSERT_TRUE(
        translator->meta()->loading_overhead_config->memory.has_value());
    EXPECT_EQ(translator->meta()->loading_overhead_config->memory->group,
              memory_group);
    ASSERT_TRUE(
        translator->meta()
            ->loading_overhead_config->memory->max_runtime_unit.has_value());
    EXPECT_GE(
        *translator->meta()->loading_overhead_config->memory->max_runtime_unit,
        FieldDataLoadBatchTargetBytes());
    if (use_mmap) {
        ASSERT_TRUE(
            translator->meta()->loading_overhead_config->file.has_value());
        EXPECT_EQ(
            translator->meta()->loading_overhead_config->file->group,
            milvus::cachinglayer::LoadFileOverheadController::GetInstance()
                .GetOrCreate(
                    milvus::storage::InitialLoadOverheadExecutorSlots()));
        ASSERT_TRUE(
            translator->meta()
                ->loading_overhead_config->file->max_runtime_unit.has_value());
        EXPECT_GE(*translator->meta()
                       ->loading_overhead_config->file->max_runtime_unit,
                  FieldDataLoadBatchTargetBytes());
    } else {
        EXPECT_FALSE(
            translator->meta()->loading_overhead_config->file.has_value());
    }

    // num cells - get the expected number from the file directly
    auto reader_result =
        milvus_storage::FileRowGroupReader::Make(fs_, paths_[0]);
    AssertInfo(reader_result.ok(),
               "[StorageV2] Failed to create file row group reader: " +
                   reader_result.status().ToString());
    auto fr = reader_result.ValueOrDie();
    auto row_group_metadata_vector =
        fr->file_metadata()->GetRowGroupMetadataVector();
    // Default force keeps one cell per row group even without skip metrics.
    auto expected_num_cells = row_group_metadata_vector.size();
    auto status = fr->Close();
    AssertInfo(status.ok(), "failed to close file reader");
    EXPECT_EQ(translator->num_cells(), expected_num_cells);

    // cell id of
    for (size_t i = 0; i < translator->num_cells(); ++i) {
        EXPECT_EQ(translator->cell_id_of(i), i);
    }

    // key
    EXPECT_EQ(translator->key(), "seg_0_cg_0");

    // estimated byte size
    for (size_t i = 0; i < translator->num_cells(); ++i) {
        auto [start, end] = static_cast<GroupCTMeta*>(translator->meta())
                                ->get_row_group_range(i);
        auto expected_size = 0;
        for (size_t j = start; j < end; ++j) {
            auto [file_idx, row_group_idx] =
                translator->get_file_and_row_group_offset(j);
            // Get the expected size from the file directly
            expected_size += static_cast<int64_t>(
                row_group_metadata_vector.Get(row_group_idx).memory_size());
        }
        auto usage =
            translator
                ->estimated_loading_usage({static_cast<cachinglayer::cid_t>(i)})
                .resident;
        if (use_mmap) {
            EXPECT_EQ(usage.file_bytes, expected_size);
        } else {
            EXPECT_EQ(usage.memory_bytes, expected_size);
        }
    }

    std::vector<cachinglayer::cid_t> estimate_cids{0};
    if (translator->num_cells() > 1) {
        estimate_cids.push_back(translator->num_cells() - 1);
    }
    int64_t expected_batch_bytes = 0;
    for (const auto cid : estimate_cids) {
        expected_batch_bytes += static_cast<GroupCTMeta*>(translator->meta())
                                    ->chunk_memory_size_[cid];
    }
    const auto batch = translator->estimated_loading_usage(estimate_cids);
    EXPECT_EQ(
        batch.resident,
        (use_mmap ? cachinglayer::ResourceUsage{0, expected_batch_bytes}
                  : cachinglayer::ResourceUsage{expected_batch_bytes, 0}));
    // This schema contains ARRAY fields, whose memory scratch is doubled.
    const cachinglayer::ResourceUsage expected_overhead{
        2 * expected_batch_bytes, use_mmap ? expected_batch_bytes : 0};
    EXPECT_EQ(batch.private_overhead + batch.shared_overhead,
              expected_overhead);
    EXPECT_EQ(batch.shared_overhead,
              translator->meta()->loading_overhead_config
                  ? expected_overhead
                  : cachinglayer::ResourceUsage{});
    const auto empty = translator->estimated_loading_usage({});
    EXPECT_EQ(empty.resident, cachinglayer::ResourceUsage{});
    EXPECT_EQ(empty.private_overhead, cachinglayer::ResourceUsage{});
    EXPECT_EQ(empty.shared_overhead, cachinglayer::ResourceUsage{});

    // getting cells - use all valid cell IDs
    std::vector<cachinglayer::cid_t> cids;
    for (size_t i = 0; i < translator->num_cells(); ++i) {
        cids.push_back(i);
    }
    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), cids.size());

    // Test DataByteSize from meta
    auto meta = static_cast<GroupCTMeta*>(translator->meta());
    size_t expected_total_size = 0;
    for (const auto& chunk_size : meta->chunk_memory_size_) {
        expected_total_size += chunk_size;
    }
    EXPECT_GT(expected_total_size, 0);
    auto num_cells = translator->num_cells();

    auto chunked_column_group =
        std::make_shared<ChunkedColumnGroup>(std::move(translator));

    EXPECT_EQ(meta->chunk_memory_size_.size(), num_cells);
    EXPECT_EQ(expected_total_size, chunked_column_group->memory_size());

    // Verify mmap files are created (file names include a generation suffix)
    if (use_mmap) {
        size_t mmap_file_count = 0;
        for (const auto& entry :
             std::filesystem::directory_iterator(temp_dir)) {
            auto name = entry.path().filename().string();
            if (name.rfind("seg_0_cg_0_", 0) == 0) {
                mmap_file_count++;
            }
        }
        EXPECT_EQ(mmap_file_count, num_cells);
        std::filesystem::remove_all(temp_dir);
    }
}

TEST_P(GroupChunkTranslatorTest, TestMultipleFiles) {
    auto use_mmap = GetParam();
    std::unordered_map<FieldId, FieldMeta> field_metas = schema_->get_fields();

    // Create multiple files for testing
    std::vector<std::string> multi_file_paths;
    std::vector<int64_t> expected_row_groups_per_file;
    int64_t total_rows = 0;

    // Create 3 files with different numbers of row groups
    for (int file_idx = 0; file_idx < 3; ++file_idx) {
        std::string file_path =
            path_ + "/multi_file_" + std::to_string(file_idx) + ".parquet";
        multi_file_paths.push_back(file_path);

        int64_t per_batch = 1000;
        int64_t n_batch =
            2 + file_idx;  // Different number of batches per file: 2, 3, 4
        int64_t dim = 128;

        auto column_groups = std::vector<std::vector<int>>{
            {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}};
        auto writer_memory = 16 * 1024 * 1024;
        auto storage_config = milvus_storage::StorageConfig();
        std::vector<std::string> single_file_paths{file_path};
        auto result = milvus_storage::PackedRecordBatchWriter::Make(
            fs_,
            single_file_paths,
            arrow_schema_,
            storage_config,
            column_groups,
            writer_memory,
            ::parquet::default_writer_properties());
        EXPECT_TRUE(result.ok());
        auto writer = result.ValueOrDie();

        for (int64_t i = 0; i < n_batch; i++) {
            auto dataset = DataGen(schema_, per_batch);
            auto record_batch =
                ConvertToArrowRecordBatch(dataset, dim, arrow_schema_);
            total_rows += record_batch->num_rows();
            EXPECT_TRUE(writer->Write(record_batch).ok());
        }
        EXPECT_TRUE(writer->Close().ok());

        // Get the number of row groups in this file
        auto reader_result =
            milvus_storage::FileRowGroupReader::Make(fs_, file_path);
        AssertInfo(reader_result.ok(),
                   "[StorageV2] Failed to create file row group reader: " +
                       reader_result.status().ToString());
        auto fr = reader_result.ValueOrDie();
        expected_row_groups_per_file.push_back(
            fr->file_metadata()->GetRowGroupMetadataVector().size());
        auto status = fr->Close();
        AssertInfo(status.ok(), "failed to close file reader");
    }

    auto temp_dir =
        std::filesystem::path(TestLocalPath) / "gctt_test_multiple_files";
    std::filesystem::create_directory(temp_dir);
    auto column_group_info = FieldDataInfo(0, total_rows, temp_dir.string());
    auto metadata =
        LoadGroupChunkMetadata(multi_file_paths, {}, "test_group_chunk");

    auto translator = std::make_unique<GroupChunkTranslator>(
        segment_id_,
        GroupChunkType::DEFAULT,
        field_metas,
        column_group_info,
        fs_,
        multi_file_paths,
        std::move(metadata.row_group_meta_list),
        use_mmap,
        true,
        schema_->get_field_ids().size(),
        milvus::proto::common::LoadPriority::LOW,
        /* warmup_policy */ "",
        MmapChunkWritebackMode::Disabled,
        /* force_one_row_group_per_cell */ false);

    // Test total number of cells across all files
    // Cells never span files, so count per-file ceil. The cell-per-count is
    // derived from the average row-group size (kDefaultCellTargetSizeBytes)
    // across the same aggregated sizes the translator sees.
    std::vector<int64_t> all_row_group_sizes;
    for (const auto& file_path : multi_file_paths) {
        auto fr_result =
            milvus_storage::FileRowGroupReader::Make(fs_, file_path);
        ASSERT_TRUE(fr_result.ok());
        auto fr = fr_result.ValueOrDie();
        auto rgmv = fr->file_metadata()->GetRowGroupMetadataVector();
        for (int i = 0; i < rgmv.size(); ++i) {
            all_row_group_sizes.push_back(
                static_cast<int64_t>(rgmv.Get(i).memory_size()));
        }
        ASSERT_TRUE(fr->Close().ok());
    }
    auto rgs_per_cell =
        ComputeRowGroupsPerCell(all_row_group_sizes, GetCellTargetSizeBytes());
    int64_t expected_total_cells = 0;
    for (auto row_groups : expected_row_groups_per_file) {
        expected_total_cells += (row_groups + rgs_per_cell - 1) / rgs_per_cell;
    }
    EXPECT_EQ(translator->num_cells(), expected_total_cells);

    // Test get_file_and_row_group_offset for global row group indices across
    // different files
    size_t global_rg_idx = 0;
    for (size_t file_idx = 0; file_idx < expected_row_groups_per_file.size();
         ++file_idx) {
        for (int64_t row_group_idx = 0;
             row_group_idx < expected_row_groups_per_file[file_idx];
             ++row_group_idx) {
            auto [actual_file_idx, actual_row_group_idx] =
                translator->get_file_and_row_group_offset(global_rg_idx);
            EXPECT_EQ(actual_file_idx, file_idx);
            EXPECT_EQ(actual_row_group_idx, row_group_idx);
            global_rg_idx++;
        }
    }

    // Test get_cells with first two cells (if available)
    auto num_cells = translator->num_cells();
    std::vector<cachinglayer::cid_t> first_cids;
    for (size_t i = 0; i < std::min(num_cells, static_cast<size_t>(2)); ++i) {
        first_cids.push_back(i);
    }
    auto first_cells = translator->get_cells(nullptr, first_cids);
    EXPECT_EQ(first_cells.size(), first_cids.size());
    int i = 0;
    for (const auto& [cid, chunk] : first_cells) {
        EXPECT_EQ(cid, first_cids[i++]);
    }

    // Test get_cells with cids in reverse order to verify order preservation
    // Use all valid cells in reverse order
    std::vector<cachinglayer::cid_t> reverse_cids;
    for (size_t j = num_cells; j > 0; --j) {
        reverse_cids.push_back(j - 1);
    }
    auto cells = translator->get_cells(nullptr, reverse_cids);
    // Returned cids should be in the same order as input (reverse order)
    i = 0;
    for (const auto& [cid, chunk] : cells) {
        EXPECT_EQ(cid, reverse_cids[i]);  // Verify order preservation
        i++;
    }
    EXPECT_EQ(cells.size(), num_cells);

    // Test estimated byte size for cids across different files
    // First, build a vector of all row group metadata for easy lookup
    std::vector<std::pair<size_t, milvus_storage::RowGroupMetadataVector>>
        all_rg_metas;
    for (size_t file_idx = 0; file_idx < multi_file_paths.size(); ++file_idx) {
        auto reader_result = milvus_storage::FileRowGroupReader::Make(
            fs_, multi_file_paths[file_idx]);
        AssertInfo(reader_result.ok(),
                   "[StorageV2] Failed to create file row group reader: " +
                       reader_result.status().ToString());
        auto fr = reader_result.ValueOrDie();
        all_rg_metas.emplace_back(
            file_idx, fr->file_metadata()->GetRowGroupMetadataVector());
        auto status = fr->Close();
        AssertInfo(status.ok(), "failed to close file reader");
    }

    for (size_t cid = 0; cid < translator->num_cells(); ++cid) {
        auto usage = translator
                         ->estimated_loading_usage(
                             {static_cast<cachinglayer::cid_t>(cid)})
                         .resident;

        // Calculate expected size by summing all row groups in this cell
        auto [rg_start, rg_end] = static_cast<GroupCTMeta*>(translator->meta())
                                      ->get_row_group_range(cid);
        int64_t expected_size = 0;
        for (size_t rg_idx = rg_start; rg_idx < rg_end; ++rg_idx) {
            auto [file_idx, local_rg_idx] =
                translator->get_file_and_row_group_offset(rg_idx);
            expected_size += static_cast<int64_t>(
                all_rg_metas[file_idx].second.Get(local_rg_idx).memory_size());
        }

        if (use_mmap) {
            EXPECT_EQ(usage.file_bytes, expected_size);
        } else {
            EXPECT_EQ(usage.memory_bytes, expected_size);
        }
    }

    // Clean up test files
    for (const auto& file_path : multi_file_paths) {
        if (std::filesystem::exists(file_path)) {
            std::filesystem::remove(file_path);
        }
    }
    // Clean up cached column group files
    if (use_mmap && std::filesystem::exists(temp_dir)) {
        std::filesystem::remove_all(temp_dir);
    }
}

TEST_P(GroupChunkTranslatorTest,
       SkipMetricsAreGroupOwnedAndRequireExactCellAlignment) {
    auto temp_dir =
        std::filesystem::path(TestLocalPath) / "gctt_skip_metrics_alignment";
    std::filesystem::create_directory(temp_dir);
    auto field_metas = schema_->get_fields();
    const auto field_id = field_metas.begin()->first;

    auto build_translator = [&](int64_t metric_count_delta) {
        auto metadata =
            LoadGroupChunkMetadata(paths_, {}, "test_group_skip_metrics");
        size_t total_row_groups = 0;
        for (const auto& file_metadata : metadata.row_group_meta_list) {
            total_row_groups += file_metadata.size();
        }
        AssertInfo(total_row_groups > 0,
                   "skip metrics test requires at least one row group");

        const auto metric_count = static_cast<size_t>(
            static_cast<int64_t>(total_row_groups) + metric_count_delta);
        SkipMetricsByField metrics_by_field;
        auto& metrics = metrics_by_field[field_id.get()];
        metrics.reserve(metric_count);
        for (size_t i = 0; i < metric_count; ++i) {
            metrics.push_back(std::make_shared<index::NoneFieldChunkMetrics>());
        }

        auto translator = std::make_unique<GroupChunkTranslator>(
            segment_id_,
            GroupChunkType::DEFAULT,
            field_metas,
            FieldDataInfo(0, 3000, temp_dir.string()),
            fs_,
            paths_,
            std::move(metadata.row_group_meta_list),
            GetParam(),
            true,
            schema_->get_field_ids().size(),
            milvus::proto::common::LoadPriority::LOW,
            /* warmup_policy */ "",
            MmapChunkWritebackMode::Disabled,
            /* force_one_row_group_per_cell */ true,
            std::move(metrics_by_field));
        return std::make_pair(std::move(translator), total_row_groups);
    };

    auto [aligned, total_row_groups] = build_translator(0);
    ASSERT_EQ(aligned->num_cells(), total_row_groups);
    auto aligned_meta = static_cast<GroupCTMeta*>(aligned->meta());
    ASSERT_TRUE(aligned_meta->HasSkipMetrics(field_id.get()));
    for (size_t cell = 0; cell < aligned->num_cells(); ++cell) {
        EXPECT_NE(aligned_meta->FindSkipMetric(field_id.get(), cell), nullptr)
            << "aligned metrics must cover every cell, missing cell " << cell;
    }
    EXPECT_EQ(
        aligned_meta->FindSkipMetric(field_id.get(), aligned->num_cells()),
        nullptr)
        << "lookup past the last cell must fail open";

    auto [mismatched, mismatched_total_row_groups] = build_translator(-1);
    EXPECT_EQ(mismatched->num_cells(), mismatched_total_row_groups);
    auto mismatched_meta = static_cast<GroupCTMeta*>(mismatched->meta());
    EXPECT_FALSE(mismatched_meta->HasSkipMetrics(field_id.get()))
        << "a partial positional vector must disable pruning for the field";
    EXPECT_EQ(mismatched_meta->FindSkipMetric(field_id.get(), 0), nullptr)
        << "a dropped field must fail open on lookup";
}

INSTANTIATE_TEST_SUITE_P(GroupChunkTranslatorTest,
                         GroupChunkTranslatorTest,
                         testing::Bool());

// Pins ComputeRowGroupsPerCell behavior with hardcoded inputs so a regression
// in the helper fails here independently of the integration tests above,
// which feed the helper's own output into their expectations.
TEST(ComputeRowGroupsPerCellTest, EmptyReturnsOne) {
    std::vector<int64_t> sizes;
    EXPECT_EQ(ComputeRowGroupsPerCell(sizes, 2 * 1024 * 1024), 1u);
}

TEST(ComputeRowGroupsPerCellTest, SingleRowGroup) {
    std::vector<int64_t> sizes{512 * 1024};
    // target much larger than rg, but n is floored by rg count semantics -
    // helper itself returns target/avg; caller clamps by rg count.
    EXPECT_EQ(ComputeRowGroupsPerCell(sizes, 4 * 1024 * 1024), 8u);
    EXPECT_EQ(ComputeRowGroupsPerCell(sizes, 512 * 1024), 1u);
}

TEST(ComputeRowGroupsPerCellTest, TargetEqualToAverage) {
    std::vector<int64_t> sizes{1024 * 1024, 1024 * 1024, 1024 * 1024};
    EXPECT_EQ(ComputeRowGroupsPerCell(sizes, 1024 * 1024), 1u);
}

TEST(ComputeRowGroupsPerCellTest, TargetMultipleOfAverage) {
    std::vector<int64_t> sizes{1024 * 1024, 1024 * 1024, 1024 * 1024};
    EXPECT_EQ(ComputeRowGroupsPerCell(sizes, 4 * 1024 * 1024), 4u);
    EXPECT_EQ(ComputeRowGroupsPerCell(sizes, 8 * 1024 * 1024), 8u);
}

TEST(ComputeRowGroupsPerCellTest, TargetSmallerThanAverageClampsToOne) {
    std::vector<int64_t> sizes{4 * 1024 * 1024, 4 * 1024 * 1024};
    EXPECT_EQ(ComputeRowGroupsPerCell(sizes, 1024 * 1024), 1u);
    EXPECT_EQ(ComputeRowGroupsPerCell(sizes, 0), 1u);
}

TEST(ComputeRowGroupsPerCellTest, ZeroSizeRowGroups) {
    std::vector<int64_t> sizes{0, 0, 0};
    EXPECT_EQ(ComputeRowGroupsPerCell(sizes, 4 * 1024 * 1024), 1u);
}

TEST(ComputeRowGroupsPerCellTest, UsesGlobalAverage) {
    // Documents current behavior: helper uses a single average across the
    // input vector. Mixing small (128 KiB) and large (4 MiB) row groups
    // yields avg ~2 MiB and therefore 2 rgs/cell at the 4 MiB target -
    // callers that want per-file sizing must split the vector themselves.
    std::vector<int64_t> sizes{
        128 * 1024, 128 * 1024, 4 * 1024 * 1024, 4 * 1024 * 1024};
    int64_t total = 128 * 1024 * 2 + 4 * 1024 * 1024 * 2;
    int64_t avg = total / 4;
    size_t expected = static_cast<size_t>((4 * 1024 * 1024) / avg);
    EXPECT_EQ(ComputeRowGroupsPerCell(sizes, 4 * 1024 * 1024), expected);
}

TEST(ComputeRowGroupsPerCellTest, AcceptsUnsignedSizes) {
    std::vector<uint64_t> sizes{1024 * 1024, 1024 * 1024};
    EXPECT_EQ(ComputeRowGroupsPerCell(sizes, 4 * 1024 * 1024), 4u);
}
