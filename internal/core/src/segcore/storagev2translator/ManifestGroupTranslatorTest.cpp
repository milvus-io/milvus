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

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <future>
#include <limits>
#include <memory>
#include <numeric>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cachinglayer/Utils.h"
#include "common/FieldMeta.h"
#include "common/GroupChunk.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/WithCancellation.h"
#include "cachinglayer/LoadAdmissionController.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "gtest/gtest.h"
#include "mmap/ChunkedColumnGroup.h"
#include "milvus-storage/common/extend_status.h"
#include "pb/common.pb.h"
#include "segcore/memory_planner.h"
#include "segcore/storagev2translator/GroupCTMeta.h"
#include "segcore/storagev2translator/ManifestGroupTranslator.h"
#include "storage/LoadConfig.h"
#include "storage/EntryStreamUtils.h"
#include "cachinglayer/LoadOverheadController.h"
#include "storage/LocalFileIOPool.h"
#include "storage/ThreadPools.h"
#include "test_utils/Constants.h"
#include "test_utils/DataGen.h"
#include "test_utils/DaxArenaTestPeer.h"
#include "test_utils/ManifestTestUtil.h"

using namespace milvus;
using namespace milvus::segcore;
using namespace milvus::segcore::storagev2translator;

enum class ColumnEstimateMode {
    PASSTHROUGH,
    UNAVAILABLE,
    ZERO,
    FIRST_ZERO,
};

class ColumnEstimateTestChunkReader : public milvus_storage::api::ChunkReader {
 public:
    explicit ColumnEstimateTestChunkReader(
        std::unique_ptr<milvus_storage::api::ChunkReader> delegate,
        bool total_estimate_available = true,
        ColumnEstimateMode column_estimate_mode =
            ColumnEstimateMode::UNAVAILABLE,
        size_t* column_lookup_count = nullptr)
        : delegate_(std::move(delegate)),
          total_estimate_available_(total_estimate_available),
          column_estimate_mode_(column_estimate_mode),
          column_lookup_count_(column_lookup_count) {
    }

    size_t
    total_number_of_chunks() const override {
        return delegate_->total_number_of_chunks();
    }

    arrow::Result<std::vector<int64_t>>
    get_chunk_indices(const std::vector<int64_t>& row_indices) override {
        return delegate_->get_chunk_indices(row_indices);
    }

    arrow::Result<std::shared_ptr<arrow::RecordBatch>>
    get_chunk(int64_t chunk_index) override {
        return delegate_->get_chunk(chunk_index);
    }

    arrow::Result<std::vector<std::shared_ptr<arrow::RecordBatch>>>
    get_chunks(const std::vector<int64_t>& chunk_indices,
               size_t parallelism) override {
        return delegate_->get_chunks(chunk_indices, parallelism);
    }

    arrow::Result<std::vector<uint64_t>>
    get_chunk_estimated_size() override {
        if (!total_estimate_available_) {
            return arrow::Status::NotImplemented(
                "total estimate unavailable for last-resort test");
        }
        return delegate_->get_chunk_estimated_size();
    }

    arrow::Result<std::vector<std::vector<uint64_t>>>
    get_chunk_column_estimated_size() override {
        if (column_lookup_count_ != nullptr) {
            ++*column_lookup_count_;
        }
        if (column_estimate_mode_ == ColumnEstimateMode::UNAVAILABLE) {
            return arrow::Status::NotImplemented(
                "column estimate unavailable for fallback test");
        }
        auto result = delegate_->get_chunk_column_estimated_size();
        if (!result.ok()) {
            return result.status();
        }
        auto sizes = std::move(result).ValueOrDie();
        if (column_estimate_mode_ == ColumnEstimateMode::ZERO) {
            for (auto& column_sizes : sizes) {
                std::fill(column_sizes.begin(), column_sizes.end(), 0);
            }
        } else if (column_estimate_mode_ == ColumnEstimateMode::FIRST_ZERO) {
            for (auto& column_sizes : sizes) {
                if (!column_sizes.empty()) {
                    column_sizes.front() = 0;
                }
            }
        }
        return sizes;
    }

    arrow::Result<std::vector<uint64_t>>
    get_chunk_rows() override {
        return delegate_->get_chunk_rows();
    }

 private:
    std::unique_ptr<milvus_storage::api::ChunkReader> delegate_;
    bool total_estimate_available_;
    ColumnEstimateMode column_estimate_mode_;
    size_t* column_lookup_count_;
};

class FullyDeletedTestChunkReader : public milvus_storage::api::ChunkReader {
 public:
    FullyDeletedTestChunkReader(
        std::unique_ptr<milvus_storage::api::ChunkReader> delegate,
        size_t column_count)
        : delegate_(std::move(delegate)), column_count_(column_count) {
    }

    size_t
    total_number_of_chunks() const override {
        return 1;
    }

    arrow::Result<std::vector<int64_t>>
    get_chunk_indices(const std::vector<int64_t>& row_indices) override {
        if (row_indices.empty()) {
            return std::vector<int64_t>{};
        }
        return arrow::Status::Invalid(
            "fully deleted test chunk contains no rows");
    }

    arrow::Result<std::shared_ptr<arrow::RecordBatch>>
    get_chunk(int64_t chunk_index) override {
        if (chunk_index != 0) {
            return arrow::Status::Invalid("test chunk index out of range");
        }
        ARROW_ASSIGN_OR_RAISE(auto batch, delegate_->get_chunk(0));
        return batch->Slice(0, 0);
    }

    arrow::Result<std::vector<std::shared_ptr<arrow::RecordBatch>>>
    get_chunks(const std::vector<int64_t>& chunk_indices,
               size_t /*parallelism*/) override {
        std::vector<std::shared_ptr<arrow::RecordBatch>> chunks;
        chunks.reserve(chunk_indices.size());
        for (auto chunk_index : chunk_indices) {
            ARROW_ASSIGN_OR_RAISE(auto chunk, get_chunk(chunk_index));
            chunks.push_back(std::move(chunk));
        }
        return chunks;
    }

    arrow::Result<std::vector<uint64_t>>
    get_chunk_estimated_size() override {
        return std::vector<uint64_t>{0};
    }

    arrow::Result<std::vector<std::vector<uint64_t>>>
    get_chunk_column_estimated_size() override {
        return std::vector<std::vector<uint64_t>>(column_count_,
                                                  std::vector<uint64_t>{0});
    }

    arrow::Result<std::vector<uint64_t>>
    get_chunk_rows() override {
        return std::vector<uint64_t>{0};
    }

 private:
    std::unique_ptr<milvus_storage::api::ChunkReader> delegate_;
    size_t column_count_;
};

namespace {

class CountingChunkReader : public milvus_storage::api::ChunkReader {
 public:
    explicit CountingChunkReader(
        std::shared_ptr<milvus_storage::api::ChunkReader> inner)
        : inner_(std::move(inner)) {
    }

    size_t
    total_number_of_chunks() const override {
        return inner_->total_number_of_chunks();
    }

    arrow::Result<std::vector<int64_t>>
    get_chunk_indices(const std::vector<int64_t>& row_indices) override {
        return inner_->get_chunk_indices(row_indices);
    }

    arrow::Result<std::shared_ptr<arrow::RecordBatch>>
    get_chunk(int64_t chunk_index) override {
        return inner_->get_chunk(chunk_index);
    }

    arrow::Result<std::vector<std::shared_ptr<arrow::RecordBatch>>>
    get_chunks(const std::vector<int64_t>& chunk_indices,
               size_t parallelism) override {
        sync_calls_.fetch_add(1);
        if (before_sync_read) {
            before_sync_read();
        }
        return inner_->get_chunks(chunk_indices, parallelism);
    }

    folly::SemiFuture<
        arrow::Result<std::vector<std::shared_ptr<arrow::RecordBatch>>>>
    get_chunks_async(const std::vector<int64_t>& chunk_indices,
                     size_t parallelism,
                     folly::CancellationToken cancellation) override {
        async_calls_.fetch_add(1);
        return inner_->get_chunks_async(
            chunk_indices, parallelism, cancellation);
    }

    arrow::Result<std::vector<uint64_t>>
    get_chunk_estimated_size() override {
        return inner_->get_chunk_estimated_size();
    }

    arrow::Result<std::vector<std::vector<uint64_t>>>
    get_chunk_column_estimated_size() override {
        return inner_->get_chunk_column_estimated_size();
    }

    arrow::Result<std::vector<uint64_t>>
    get_chunk_rows() override {
        if (!chunk_rows_status_.ok()) {
            return chunk_rows_status_;
        }
        return inner_->get_chunk_rows();
    }

    std::function<void()> before_sync_read;

    size_t
    SyncCalls() const {
        return sync_calls_.load();
    }

    size_t
    AsyncCalls() const {
        return async_calls_.load();
    }

    void
    SetChunkRowsStatus(arrow::Status status) {
        chunk_rows_status_ = std::move(status);
    }

 private:
    std::shared_ptr<milvus_storage::api::ChunkReader> inner_;
    std::atomic<size_t> sync_calls_{0};
    std::atomic<size_t> async_calls_{0};
    arrow::Status chunk_rows_status_;
};

}  // namespace

class ManifestGroupTranslatorTest : public ::testing::TestWithParam<bool> {
    void
    SetUp() override {
        schema_ = CreateTestSchema();
        base_path_ = "manifest_translator_test";
        mmap_dir_ = TestMmapPath + "/manifest_translator_mmap/";
        std::filesystem::create_directories(mmap_dir_);

        test_data_ = std::make_unique<milvus::test::V3SegmentTestData>(
            schema_, n_batch_, per_batch_, dim_, TestLocalPath, base_path_);
    }

    void
    TearDown() override {
        storage::LocalFileIOPool::GetInstance().Configure(0);
    }

 protected:
    ~ManifestGroupTranslatorTest() override {
        if (std::filesystem::exists(mmap_dir_)) {
            std::filesystem::remove_all(mmap_dir_);
        }
    }

    std::unordered_map<std::string, std::vector<FieldId>>
    GetPhysicalColumnFieldIds(
        const std::unordered_map<FieldId, FieldMeta>& field_metas) const {
        std::unordered_map<std::string, std::vector<FieldId>> result;
        for (const auto& [field_id, _] : field_metas) {
            result[schema_->get_storage_column_name(field_id)].push_back(
                field_id);
        }
        return result;
    }

    // Helper to create a ManifestGroupTranslator for a given column group
    std::unique_ptr<ManifestGroupTranslator>
    MakeTranslator(int64_t cg_index,
                   bool use_mmap,
                   bool enable_async_load = false,
                   std::shared_ptr<milvus_storage::api::ChunkReader>
                       chunk_reader = nullptr,
                   std::shared_ptr<storage::DaxArena> dax_arena = nullptr,
                   const std::string& warmup_policy = "",
                   bool eager_load = true) {
        if (chunk_reader == nullptr) {
            chunk_reader = test_data_->CreateChunkReader(cg_index);
        }
        auto field_metas = test_data_->GetFieldMetas(cg_index);
        return std::make_unique<ManifestGroupTranslator>(
            segment_id_,
            GroupChunkType::DEFAULT,
            cg_index,
            std::move(chunk_reader),
            field_metas,
            GetPhysicalColumnFieldIds(field_metas),
            test_data_->GetColumnGroups()->at(cg_index)->columns,
            test_data_->GetColumnGroups()->at(cg_index)->columns,
            use_mmap,
            /*mmap_populate=*/true,
            mmap_dir_,
            field_metas.size(),
            milvus::proto::common::LoadPriority::LOW,
            eager_load,
            warmup_policy,
            /*cache_key_suffix=*/"",
            /*fallback_bytes_per_row=*/0,
            /*shard=*/"",
            /*column_size_estimate=*/std::nullopt,
            /*writeback_mode=*/MmapChunkWritebackMode::Disabled,
            /*enable_async_load=*/enable_async_load,
            OrdinaryStructProjections{},
            std::move(dax_arena));
    }

    SchemaPtr schema_;
    std::unique_ptr<milvus::test::V3SegmentTestData> test_data_;
    std::string base_path_;
    std::string mmap_dir_;
    int64_t segment_id_ = 0;
    int64_t n_batch_ = 8;
    int64_t per_batch_ = 1000;
    int64_t dim_ = 128;
};

// Exercise both existing I/O pipelines while selecting the DAX target.
TEST_P(ManifestGroupTranslatorTest, DaxWarmupAndCapacityFailure) {
    auto arena = storage::DaxArenaTestPeer::Create(32 * 1024 * 1024);
    auto translator =
        MakeTranslator(0, true, GetParam(), nullptr, arena, "sync");
    const auto count = translator->num_cells();
    auto group = std::make_unique<ChunkedColumnGroup>(std::move(translator));
    EXPECT_GT(arena->ReservedBytes(), 0);
    const auto fields = test_data_->GetFieldMetas(0);
    auto file_translator = MakeTranslator(0, true, GetParam());
    for (size_t cid = 0; cid < count; ++cid) {
        auto actual = group->GetGroupChunk(nullptr, cid);
        auto expected = file_translator->get_cells(
            nullptr, {static_cast<cachinglayer::cid_t>(cid)});
        ASSERT_EQ(expected.size(), 1);
        for (const auto& [field_id, meta] : fields) {
            auto a = actual.get()->GetChunk(field_id);
            auto b = expected.front().second->GetChunk(field_id);
            ASSERT_EQ(a->Size(), b->Size());
            EXPECT_EQ(memcmp(a->Data(), b->Data(), a->Size()), 0);
            EXPECT_TRUE(storage::DaxArenaTestPeer::Contains(
                arena, a->Data(), a->Size()));
        }
    }
    group.reset();
    EXPECT_EQ(arena->ReservedBytes(), 0);

    auto small = storage::DaxArenaTestPeer::Create(8192);
    auto existing = small->Allocate(4096);
    memset(existing->Data(), 0x21, existing->Size());
    auto failing =
        MakeTranslator(0, true, GetParam(), nullptr, small, "disable", false);
    try {
        ChunkedColumnGroup failed(std::move(failing));
        FAIL() << "DAX exhaustion must fail synchronous load";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), InsufficientResource);
    }
    EXPECT_EQ(small->ReservedBytes(), 4096);
    for (size_t i = 0; i < existing->Size(); ++i) {
        ASSERT_EQ(existing->Data()[i], 0x21);
    }
    existing.reset();
    EXPECT_EQ(small->ReservedBytes(), 0);
    // Failure has not poisoned the cache manager or the arena.
    EXPECT_NO_THROW(ChunkedColumnGroup(
        MakeTranslator(0, true, GetParam(), nullptr, arena, "sync")));
    EXPECT_EQ(arena->ReservedBytes(), 0);
}

TEST_P(ManifestGroupTranslatorTest,
       DaxForcesSyncWarmupAndCancellationReleasesSpace) {
    auto arena = storage::DaxArenaTestPeer::Create(32 * 1024 * 1024);
    for (const auto& policy : {"", "sync", "async", "disable"}) {
        for (const bool eager_load : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "policy=" << policy << ", eager=" << eager_load);
            {
                auto translator = MakeTranslator(
                    0, true, GetParam(), nullptr, arena, policy, eager_load);
                std::vector<cachinglayer::cid_t> cids(translator->num_cells());
                std::iota(cids.begin(), cids.end(), 0);
                ChunkedColumnGroup group(std::move(translator));
                EXPECT_TRUE(group.CellsLoaded(cids));
                EXPECT_GT(arena->ReservedBytes(), 0);
            }
            EXPECT_EQ(arena->ReservedBytes(), 0);
        }
    }
    ChunkedColumnGroup file_group(
        MakeTranslator(0, true, GetParam(), nullptr, nullptr, "disable"));
    EXPECT_FALSE(file_group.CellsLoaded({0}));
    EXPECT_THROW(MakeTranslator(0, false, GetParam(), nullptr, arena, "sync"),
                 SegcoreError);
    auto translator =
        MakeTranslator(0, true, GetParam(), nullptr, arena, "sync");
    folly::CancellationSource cancellation;
    cancellation.requestCancellation();
    OpContext ctx(cancellation.getToken());
    EXPECT_THROW(translator->get_cells(&ctx, {0}), SegcoreError);
    EXPECT_EQ(arena->ReservedBytes(), 0);
}

// Test the scalar column group (cg 0): num_cells, cell_id_of, key,
// estimated_byte_size, get_cells, ChunkedColumnGroup integration, mmap files.
TEST_P(ManifestGroupTranslatorTest, TestScalarColumnGroup) {
    // Verify schema_based policy produces 2 column groups
    ASSERT_EQ(test_data_->NumColumnGroups(), 2);
    ASSERT_EQ(test_data_->TotalRows(), n_batch_ * per_batch_);

    auto use_mmap = GetParam();
    auto translator = MakeTranslator(/*cg_index=*/0, use_mmap);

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

    // Verify scalar group field metas
    auto field_metas = test_data_->GetFieldMetas(0);
    for (const auto& [fid, meta] : field_metas) {
        EXPECT_FALSE(IsVectorDataType(meta.get_data_type()))
            << "cg 0 field " << fid.get() << " should be scalar";
    }

    // num_cells
    auto num_cells = translator->num_cells();
    auto chunk_reader = test_data_->CreateChunkReader(0);
    auto expected_num_chunks = chunk_reader->total_number_of_chunks();
    auto row_group_sizes =
        chunk_reader->get_chunk_estimated_size().ValueOrDie();
    auto rgs_per_cell =
        ComputeRowGroupsPerCell(row_group_sizes, GetCellTargetSizeBytes());
    auto expected_num_cells =
        (expected_num_chunks + rgs_per_cell - 1) / rgs_per_cell;
    EXPECT_EQ(num_cells, expected_num_cells);

    // cell_id_of — identity mapping
    for (size_t i = 0; i < num_cells; ++i) {
        EXPECT_EQ(translator->cell_id_of(i), i);
    }

    // key
    EXPECT_EQ(translator->key(), "seg_0_cg_0");

    // estimated byte size
    for (size_t i = 0; i < num_cells; ++i) {
        auto [loading, private_overhead, shared_overhead] =
            translator->estimated_loading_usage(
                {static_cast<cachinglayer::cid_t>(i)});
        const auto storage = private_overhead + shared_overhead;
        if (use_mmap) {
            EXPECT_GT(loading.file_bytes, 0) << "cid=" << i;
            EXPECT_GT(storage.file_bytes, 0) << "cid=" << i;
        } else {
            EXPECT_GT(loading.memory_bytes, 0) << "cid=" << i;
            EXPECT_GT(storage.memory_bytes, 0) << "cid=" << i;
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
    // The scalar group contains ARRAY fields, whose memory scratch is doubled.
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

    // get_cells — load all cells
    std::vector<cachinglayer::cid_t> cids;
    for (size_t i = 0; i < num_cells; ++i) {
        cids.push_back(static_cast<cachinglayer::cid_t>(i));
    }
    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), cids.size());
    for (size_t i = 0; i < cells.size(); ++i) {
        EXPECT_EQ(cells[i].first, cids[i]);
        EXPECT_NE(cells[i].second, nullptr);
    }

    // DataByteSize from meta
    auto meta = static_cast<GroupCTMeta*>(translator->meta());
    size_t expected_total_size = 0;
    for (const auto& chunk_size : meta->chunk_memory_size_) {
        expected_total_size += chunk_size;
    }
    EXPECT_GT(expected_total_size, 0);

    // ChunkedColumnGroup integration
    auto saved_num_cells = num_cells;
    auto chunked_column_group =
        std::make_shared<ChunkedColumnGroup>(std::move(translator));
    EXPECT_EQ(meta->chunk_memory_size_.size(), saved_num_cells);
    EXPECT_EQ(expected_total_size, chunked_column_group->memory_size());

    // Verify mmap files if in mmap mode (file names include generation suffix)
    if (use_mmap) {
        size_t mmap_file_count = 0;
        for (const auto& entry :
             std::filesystem::directory_iterator(mmap_dir_)) {
            auto name = entry.path().filename().string();
            if (name.rfind("seg_0_cg_0_", 0) == 0) {
                mmap_file_count++;
            }
        }
        EXPECT_EQ(mmap_file_count, saved_num_cells);
    }
}

// Test the vector column group (cg 1): similar checks, single vector field.
TEST_P(ManifestGroupTranslatorTest, TestVectorColumnGroup) {
    ASSERT_EQ(test_data_->NumColumnGroups(), 2);

    auto use_mmap = GetParam();
    auto translator = MakeTranslator(/*cg_index=*/1, use_mmap);

    // Verify vector group field metas
    auto field_metas = test_data_->GetFieldMetas(1);
    EXPECT_EQ(field_metas.size(), 1);
    for (const auto& [fid, meta] : field_metas) {
        EXPECT_TRUE(IsVectorDataType(meta.get_data_type()))
            << "cg 1 field " << fid.get() << " should be vector";
    }

    // num_cells
    auto num_cells = translator->num_cells();
    EXPECT_GT(num_cells, 0);

    // key
    EXPECT_EQ(translator->key(), "seg_0_cg_1");

    // estimated byte size
    for (size_t i = 0; i < num_cells; ++i) {
        auto [loading, private_overhead, shared_overhead] =
            translator->estimated_loading_usage(
                {static_cast<cachinglayer::cid_t>(i)});
        const auto storage = private_overhead + shared_overhead;
        if (use_mmap) {
            EXPECT_GT(loading.file_bytes, 0) << "cid=" << i;
        } else {
            EXPECT_GT(loading.memory_bytes, 0) << "cid=" << i;
        }
    }

    // get_cells
    std::vector<cachinglayer::cid_t> cids;
    for (size_t i = 0; i < num_cells; ++i) {
        cids.push_back(static_cast<cachinglayer::cid_t>(i));
    }
    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), cids.size());
    for (size_t i = 0; i < cells.size(); ++i) {
        EXPECT_EQ(cells[i].first, cids[i]);
        EXPECT_NE(cells[i].second, nullptr);
    }

    // ChunkedColumnGroup integration
    auto saved_num_cells = num_cells;
    auto chunked_column_group =
        std::make_shared<ChunkedColumnGroup>(std::move(translator));
    EXPECT_EQ(chunked_column_group->num_chunks(), saved_num_cells);
    EXPECT_GT(chunked_column_group->memory_size(), 0);

    // Verify mmap files if in mmap mode (file names include generation suffix)
    if (use_mmap) {
        size_t mmap_file_count = 0;
        for (const auto& entry :
             std::filesystem::directory_iterator(mmap_dir_)) {
            auto name = entry.path().filename().string();
            if (name.rfind("seg_0_cg_1_", 0) == 0) {
                mmap_file_count++;
            }
        }
        EXPECT_EQ(mmap_file_count, saved_num_cells);
    }
}

TEST_P(ManifestGroupTranslatorTest,
       TestFullProjectionUsesLogicalColumnEstimates) {
    const auto& column_group = test_data_->GetColumnGroups()->at(0);
    ASSERT_GT(column_group->columns.size(), 1);

    auto needed_columns =
        std::make_shared<std::vector<std::string>>(column_group->columns);
    auto delegate = test_data_->CreateChunkReader(0, needed_columns);

    auto all_column_sizes_result = delegate->get_chunk_column_estimated_size();
    ASSERT_TRUE(all_column_sizes_result.ok())
        << all_column_sizes_result.status().ToString();
    const auto& all_column_sizes = all_column_sizes_result.ValueOrDie();
    ASSERT_EQ(all_column_sizes.size(), column_group->columns.size());
    ASSERT_FALSE(all_column_sizes.empty());

    std::vector<uint64_t> logical_sizes(all_column_sizes.front().size(), 0);
    for (const auto& column_sizes : all_column_sizes) {
        ASSERT_EQ(column_sizes.size(), logical_sizes.size());
        for (size_t i = 0; i < column_sizes.size(); ++i) {
            logical_sizes[i] += column_sizes[i];
        }
    }

    auto rgs_per_cell =
        ComputeRowGroupsPerCell(logical_sizes, GetCellTargetSizeBytes());
    std::vector<int64_t> expected_cell_sizes;
    for (size_t start = 0; start < logical_sizes.size();
         start += rgs_per_cell) {
        const auto end = std::min(start + rgs_per_cell, logical_sizes.size());
        int64_t cell_size = 0;
        for (size_t i = start; i < end; ++i) {
            cell_size += static_cast<int64_t>(logical_sizes[i]);
        }
        expected_cell_sizes.push_back(cell_size);
    }

    auto field_metas = test_data_->GetFieldMetas(0);
    size_t column_lookup_count = 0;
    auto chunk_reader = std::make_unique<ColumnEstimateTestChunkReader>(
        std::move(delegate),
        /*total_estimate_available=*/false,
        ColumnEstimateMode::PASSTHROUGH,
        &column_lookup_count);
    auto translator = std::make_unique<ManifestGroupTranslator>(
        segment_id_,
        GroupChunkType::DEFAULT,
        /*column_group_index=*/0,
        std::move(chunk_reader),
        field_metas,
        GetPhysicalColumnFieldIds(field_metas),
        column_group->columns,
        *needed_columns,
        GetParam(),
        /*mmap_populate=*/true,
        mmap_dir_,
        field_metas.size(),
        milvus::proto::common::LoadPriority::LOW,
        /*eager_load=*/true,
        /*warmup_policy=*/"");

    auto meta = static_cast<GroupCTMeta*>(translator->meta());
    EXPECT_EQ(column_lookup_count, 1);
    EXPECT_EQ(meta->chunk_memory_size_, expected_cell_sizes);
}

TEST_P(ManifestGroupTranslatorTest,
       TestFullProjectionFallsBackToTotalEstimate) {
    const auto& column_group = test_data_->GetColumnGroups()->at(0);
    ASSERT_GT(column_group->columns.size(), 1);

    auto needed_columns =
        std::make_shared<std::vector<std::string>>(column_group->columns);
    auto delegate = test_data_->CreateChunkReader(0, needed_columns);

    auto total_sizes_result = delegate->get_chunk_estimated_size();
    ASSERT_TRUE(total_sizes_result.ok())
        << total_sizes_result.status().ToString();
    const auto& total_sizes = total_sizes_result.ValueOrDie();

    auto rgs_per_cell =
        ComputeRowGroupsPerCell(total_sizes, GetCellTargetSizeBytes());
    std::vector<int64_t> expected_cell_sizes;
    for (size_t start = 0; start < total_sizes.size(); start += rgs_per_cell) {
        const auto end = std::min(start + rgs_per_cell, total_sizes.size());
        int64_t cell_size = 0;
        for (size_t i = start; i < end; ++i) {
            cell_size += static_cast<int64_t>(total_sizes[i]);
        }
        expected_cell_sizes.push_back(cell_size);
    }

    auto field_metas = test_data_->GetFieldMetas(0);
    size_t column_lookup_count = 0;
    auto chunk_reader = std::make_unique<ColumnEstimateTestChunkReader>(
        std::move(delegate),
        /*total_estimate_available=*/true,
        ColumnEstimateMode::UNAVAILABLE,
        &column_lookup_count);
    auto translator = std::make_unique<ManifestGroupTranslator>(
        segment_id_,
        GroupChunkType::DEFAULT,
        /*column_group_index=*/0,
        std::move(chunk_reader),
        field_metas,
        GetPhysicalColumnFieldIds(field_metas),
        column_group->columns,
        *needed_columns,
        GetParam(),
        /*mmap_populate=*/true,
        mmap_dir_,
        field_metas.size(),
        milvus::proto::common::LoadPriority::LOW,
        /*eager_load=*/true,
        /*warmup_policy=*/"");

    auto meta = static_cast<GroupCTMeta*>(translator->meta());
    EXPECT_EQ(column_lookup_count, 1);
    EXPECT_EQ(meta->chunk_memory_size_, expected_cell_sizes);
}

TEST_P(ManifestGroupTranslatorTest, TestPrecomputedColumnEstimatesAreReused) {
    const auto& column_group = test_data_->GetColumnGroups()->at(0);
    ASSERT_GT(column_group->columns.size(), 1);

    auto all_columns =
        std::make_shared<std::vector<std::string>>(column_group->columns);
    auto estimate_reader = test_data_->CreateChunkReader(0, all_columns);
    auto size_estimate = FetchColumnSizeEstimates(*estimate_reader);
    ASSERT_TRUE(size_estimate.error.empty());
    ASSERT_NE(size_estimate.sizes, nullptr);

    size_t column_lookup_count = 0;
    auto all_field_metas = test_data_->GetFieldMetas(0);
    for (size_t i = 0; i < 2; ++i) {
        const auto& projected_column = column_group->columns[i];
        auto needed_columns = std::make_shared<std::vector<std::string>>(
            std::initializer_list<std::string>{projected_column});
        auto chunk_reader = std::make_unique<ColumnEstimateTestChunkReader>(
            test_data_->CreateChunkReader(0, needed_columns),
            /*total_estimate_available=*/true,
            ColumnEstimateMode::PASSTHROUGH,
            &column_lookup_count);
        auto field_id = FieldId(std::stoll(projected_column));
        std::unordered_map<FieldId, FieldMeta> field_metas;
        field_metas.emplace(field_id, all_field_metas.at(field_id));

        auto translator = std::make_unique<ManifestGroupTranslator>(
            segment_id_,
            GroupChunkType::DEFAULT,
            /*column_group_index=*/0,
            std::move(chunk_reader),
            field_metas,
            GetPhysicalColumnFieldIds(field_metas),
            column_group->columns,
            *needed_columns,
            GetParam(),
            /*mmap_populate=*/true,
            mmap_dir_,
            /*num_fields=*/1,
            milvus::proto::common::LoadPriority::LOW,
            /*eager_load=*/false,
            /*warmup_policy=*/"",
            projected_column,
            /*fallback_bytes_per_row=*/0,
            /*shard=*/"",
            size_estimate);
        auto meta = static_cast<GroupCTMeta*>(translator->meta());
        EXPECT_FALSE(meta->chunk_memory_size_.empty());
    }
    EXPECT_EQ(column_lookup_count, 0);
}

TEST_P(ManifestGroupTranslatorTest,
       TestProjectedColumnUsesProjectedEstimatedSize) {
    const auto& column_group = test_data_->GetColumnGroups()->at(0);
    ASSERT_GT(column_group->columns.size(), 1);

    const auto projected_column_index = column_group->columns.size() - 1;
    const auto& projected_column =
        column_group->columns[projected_column_index];
    auto needed_columns = std::make_shared<std::vector<std::string>>(
        std::initializer_list<std::string>{projected_column});
    auto chunk_reader = test_data_->CreateChunkReader(0, needed_columns);

    auto all_column_sizes_result =
        chunk_reader->get_chunk_column_estimated_size();
    ASSERT_TRUE(all_column_sizes_result.ok())
        << all_column_sizes_result.status().ToString();
    const auto& all_column_sizes = all_column_sizes_result.ValueOrDie();
    ASSERT_EQ(all_column_sizes.size(), column_group->columns.size());
    const auto& projected_sizes = all_column_sizes[projected_column_index];

    auto total_sizes_result = chunk_reader->get_chunk_estimated_size();
    ASSERT_TRUE(total_sizes_result.ok())
        << total_sizes_result.status().ToString();
    const auto& total_sizes = total_sizes_result.ValueOrDie();
    ASSERT_EQ(projected_sizes.size(), total_sizes.size());

    uint64_t projected_total = 0;
    uint64_t total = 0;
    for (size_t i = 0; i < projected_sizes.size(); ++i) {
        projected_total += projected_sizes[i];
        total += total_sizes[i];
    }
    ASSERT_LT(projected_total, total);

    auto all_field_metas = test_data_->GetFieldMetas(0);
    auto projected_field_id = FieldId(std::stoll(projected_column));
    std::unordered_map<FieldId, FieldMeta> projected_field_metas;
    projected_field_metas.emplace(projected_field_id,
                                  all_field_metas.at(projected_field_id));

    auto translator = std::make_unique<ManifestGroupTranslator>(
        segment_id_,
        GroupChunkType::DEFAULT,
        /*column_group_index=*/0,
        std::move(chunk_reader),
        projected_field_metas,
        GetPhysicalColumnFieldIds(projected_field_metas),
        column_group->columns,
        *needed_columns,
        GetParam(),
        /*mmap_populate=*/true,
        mmap_dir_,
        projected_field_metas.size(),
        milvus::proto::common::LoadPriority::LOW,
        /*eager_load=*/true,
        /*warmup_policy=*/"",
        projected_column);

    auto rgs_per_cell =
        ComputeRowGroupsPerCell(projected_sizes, GetCellTargetSizeBytes());
    std::vector<int64_t> expected_cell_sizes;
    for (size_t start = 0; start < projected_sizes.size();
         start += rgs_per_cell) {
        const auto end = std::min(start + rgs_per_cell, projected_sizes.size());
        int64_t cell_size = 0;
        for (size_t i = start; i < end; ++i) {
            cell_size += static_cast<int64_t>(projected_sizes[i]);
        }
        expected_cell_sizes.push_back(cell_size);
    }

    auto meta = static_cast<GroupCTMeta*>(translator->meta());
    EXPECT_EQ(meta->chunk_memory_size_, expected_cell_sizes);
}

TEST_P(ManifestGroupTranslatorTest,
       TestProjectedColumnEstimateTakesPrecedenceOverFallback) {
    const auto& column_group = test_data_->GetColumnGroups()->at(0);
    ASSERT_GT(column_group->columns.size(), 1);

    const auto& projected_column = column_group->columns.front();
    auto needed_columns = std::make_shared<std::vector<std::string>>(
        std::initializer_list<std::string>{projected_column});
    auto chunk_reader = test_data_->CreateChunkReader(0, needed_columns);

    auto all_column_sizes_result =
        chunk_reader->get_chunk_column_estimated_size();
    ASSERT_TRUE(all_column_sizes_result.ok())
        << all_column_sizes_result.status().ToString();
    const auto& all_column_sizes = all_column_sizes_result.ValueOrDie();
    ASSERT_EQ(all_column_sizes.size(), column_group->columns.size());
    const auto& projected_sizes = all_column_sizes.front();

    constexpr int64_t kFallbackBytesPerRow = 8 * 1024;
    auto rgs_per_cell =
        ComputeRowGroupsPerCell(projected_sizes, GetCellTargetSizeBytes());

    std::vector<int64_t> expected_cell_sizes;
    for (size_t start = 0; start < projected_sizes.size();
         start += rgs_per_cell) {
        const auto end = std::min(start + rgs_per_cell, projected_sizes.size());
        int64_t cell_size = 0;
        for (size_t i = start; i < end; ++i) {
            cell_size += static_cast<int64_t>(projected_sizes[i]);
        }
        expected_cell_sizes.push_back(cell_size);
    }

    auto all_field_metas = test_data_->GetFieldMetas(0);
    auto projected_field_id = FieldId(std::stoll(projected_column));
    std::unordered_map<FieldId, FieldMeta> projected_field_metas;
    projected_field_metas.emplace(projected_field_id,
                                  all_field_metas.at(projected_field_id));

    auto translator = std::make_unique<ManifestGroupTranslator>(
        segment_id_,
        GroupChunkType::DEFAULT,
        /*column_group_index=*/0,
        std::move(chunk_reader),
        projected_field_metas,
        GetPhysicalColumnFieldIds(projected_field_metas),
        column_group->columns,
        *needed_columns,
        GetParam(),
        /*mmap_populate=*/true,
        mmap_dir_,
        projected_field_metas.size(),
        milvus::proto::common::LoadPriority::LOW,
        /*eager_load=*/false,
        /*warmup_policy=*/"",
        projected_column + "_fallback",
        kFallbackBytesPerRow);

    auto meta = static_cast<GroupCTMeta*>(translator->meta());
    EXPECT_EQ(meta->chunk_memory_size_, expected_cell_sizes);
}

TEST_P(ManifestGroupTranslatorTest,
       TestLiveRowsWithZeroProjectedEstimateUsePositiveFallback) {
    const auto& column_group = test_data_->GetColumnGroups()->at(0);
    ASSERT_GT(column_group->columns.size(), 1);

    const auto& projected_column = column_group->columns.front();
    auto needed_columns = std::make_shared<std::vector<std::string>>(
        std::initializer_list<std::string>{projected_column});
    auto delegate = test_data_->CreateChunkReader(0, needed_columns);

    auto row_group_rows_result = delegate->get_chunk_rows();
    ASSERT_TRUE(row_group_rows_result.ok())
        << row_group_rows_result.status().ToString();
    const auto& row_group_rows = row_group_rows_result.ValueOrDie();
    ASSERT_FALSE(row_group_rows.empty());
    ASSERT_GT(row_group_rows.front(), 0);

    auto all_field_metas = test_data_->GetFieldMetas(0);
    auto projected_field_id = FieldId(std::stoll(projected_column));
    std::unordered_map<FieldId, FieldMeta> projected_field_metas;
    projected_field_metas.emplace(projected_field_id,
                                  all_field_metas.at(projected_field_id));

    auto chunk_reader = std::make_unique<ColumnEstimateTestChunkReader>(
        std::move(delegate),
        /*total_estimate_available=*/true,
        ColumnEstimateMode::ZERO);
    auto translator = std::make_unique<ManifestGroupTranslator>(
        segment_id_,
        GroupChunkType::DEFAULT,
        /*column_group_index=*/0,
        std::move(chunk_reader),
        projected_field_metas,
        GetPhysicalColumnFieldIds(projected_field_metas),
        column_group->columns,
        *needed_columns,
        GetParam(),
        /*mmap_populate=*/true,
        mmap_dir_,
        projected_field_metas.size(),
        milvus::proto::common::LoadPriority::LOW,
        /*eager_load=*/false,
        /*warmup_policy=*/"",
        projected_column + "_zero_estimate");

    auto meta = static_cast<GroupCTMeta*>(translator->meta());
    ASSERT_FALSE(meta->chunk_memory_size_.empty());
    auto [start, end] = meta->get_row_group_range(0);
    int64_t first_cell_rows = 0;
    for (size_t i = start; i < end; ++i) {
        first_cell_rows += static_cast<int64_t>(row_group_rows[i]);
    }
    constexpr int64_t kLastResortBytesPerRow = 4096;
    EXPECT_EQ(meta->chunk_memory_size_.front(),
              first_cell_rows * kLastResortBytesPerRow);

    auto cells = translator->get_cells(nullptr, {0});
    ASSERT_EQ(cells.size(), 1);
    EXPECT_EQ(cells.front().first, 0);
}

TEST_P(ManifestGroupTranslatorTest,
       TestFullyDeletedRowGroupUsesPositiveLoadingReservation) {
    const auto& column_group = test_data_->GetColumnGroups()->at(0);
    auto field_metas = test_data_->GetFieldMetas(0);
    auto chunk_reader = std::make_unique<FullyDeletedTestChunkReader>(
        test_data_->CreateChunkReader(0), column_group->columns.size());
    auto translator = std::make_unique<ManifestGroupTranslator>(
        segment_id_,
        GroupChunkType::DEFAULT,
        /*column_group_index=*/0,
        std::move(chunk_reader),
        field_metas,
        GetPhysicalColumnFieldIds(field_metas),
        column_group->columns,
        column_group->columns,
        GetParam(),
        /*mmap_populate=*/true,
        mmap_dir_,
        field_metas.size(),
        milvus::proto::common::LoadPriority::LOW,
        /*eager_load=*/true,
        /*warmup_policy=*/"");

    auto meta = static_cast<GroupCTMeta*>(translator->meta());
    ASSERT_EQ(translator->num_cells(), 1);
    ASSERT_EQ(meta->chunk_memory_size_.size(), 1);

    std::vector<std::pair<cachinglayer::cid_t, std::unique_ptr<GroupChunk>>>
        cells;
    ASSERT_NO_THROW(cells = translator->get_cells(nullptr, {0}));
    ASSERT_EQ(cells.size(), 1);
    EXPECT_EQ(cells.front().first, 0);
    EXPECT_NE(cells.front().second, nullptr);
    EXPECT_GT(meta->chunk_memory_size_.front(), 0);
}

TEST_P(ManifestGroupTranslatorTest,
       TestMixedZeroProjectedEstimateUsesPerRowGroupFallback) {
    const auto& column_group = test_data_->GetColumnGroups()->at(0);
    ASSERT_GT(column_group->columns.size(), 1);

    const auto& projected_column = column_group->columns.front();
    auto needed_columns = std::make_shared<std::vector<std::string>>(
        std::initializer_list<std::string>{projected_column});
    auto delegate = test_data_->CreateChunkReader(0, needed_columns);

    auto row_group_rows_result = delegate->get_chunk_rows();
    ASSERT_TRUE(row_group_rows_result.ok())
        << row_group_rows_result.status().ToString();
    const auto& row_group_rows = row_group_rows_result.ValueOrDie();

    auto all_column_sizes_result = delegate->get_chunk_column_estimated_size();
    ASSERT_TRUE(all_column_sizes_result.ok())
        << all_column_sizes_result.status().ToString();
    const auto& all_column_sizes = all_column_sizes_result.ValueOrDie();
    ASSERT_EQ(all_column_sizes.size(), column_group->columns.size());
    auto expected_row_group_sizes = all_column_sizes.front();
    ASSERT_EQ(expected_row_group_sizes.size(), row_group_rows.size());
    ASSERT_GT(expected_row_group_sizes.size(), 1);
    ASSERT_GT(expected_row_group_sizes.front(), 0);
    ASSERT_GT(row_group_rows.front(), 0);

    constexpr uint64_t kLastResortBytesPerRow = 4096;
    expected_row_group_sizes.front() =
        row_group_rows.front() * kLastResortBytesPerRow;
    auto rgs_per_cell = ComputeRowGroupsPerCell(expected_row_group_sizes,
                                                GetCellTargetSizeBytes());
    std::vector<int64_t> expected_cell_sizes;
    for (size_t start = 0; start < expected_row_group_sizes.size();
         start += rgs_per_cell) {
        const auto end =
            std::min(start + rgs_per_cell, expected_row_group_sizes.size());
        int64_t cell_size = 0;
        for (size_t i = start; i < end; ++i) {
            cell_size += static_cast<int64_t>(expected_row_group_sizes[i]);
        }
        expected_cell_sizes.push_back(cell_size);
    }

    auto all_field_metas = test_data_->GetFieldMetas(0);
    auto projected_field_id = FieldId(std::stoll(projected_column));
    std::unordered_map<FieldId, FieldMeta> projected_field_metas;
    projected_field_metas.emplace(projected_field_id,
                                  all_field_metas.at(projected_field_id));

    auto chunk_reader = std::make_unique<ColumnEstimateTestChunkReader>(
        std::move(delegate),
        /*total_estimate_available=*/true,
        ColumnEstimateMode::FIRST_ZERO);
    auto translator = std::make_unique<ManifestGroupTranslator>(
        segment_id_,
        GroupChunkType::DEFAULT,
        /*column_group_index=*/0,
        std::move(chunk_reader),
        projected_field_metas,
        GetPhysicalColumnFieldIds(projected_field_metas),
        column_group->columns,
        *needed_columns,
        GetParam(),
        /*mmap_populate=*/true,
        mmap_dir_,
        projected_field_metas.size(),
        milvus::proto::common::LoadPriority::LOW,
        /*eager_load=*/false,
        /*warmup_policy=*/"",
        projected_column + "_mixed_zero_estimate");

    auto meta = static_cast<GroupCTMeta*>(translator->meta());
    EXPECT_EQ(meta->chunk_memory_size_, expected_cell_sizes);
}

TEST_P(ManifestGroupTranslatorTest,
       TestProjectedColumnEstimateErrorUsesSampledFallback) {
    const auto& column_group = test_data_->GetColumnGroups()->at(0);
    ASSERT_GT(column_group->columns.size(), 1);

    const auto& projected_column = column_group->columns.front();
    auto needed_columns = std::make_shared<std::vector<std::string>>(
        std::initializer_list<std::string>{projected_column});
    auto delegate = test_data_->CreateChunkReader(0, needed_columns);

    auto row_group_rows_result = delegate->get_chunk_rows();
    ASSERT_TRUE(row_group_rows_result.ok())
        << row_group_rows_result.status().ToString();
    const auto& row_group_rows = row_group_rows_result.ValueOrDie();
    ASSERT_GT(row_group_rows.size(), 1);

    constexpr int64_t kFallbackBytesPerRow = 8 * 1024;
    std::vector<int64_t> fallback_row_group_sizes;
    fallback_row_group_sizes.reserve(row_group_rows.size());
    for (auto rows : row_group_rows) {
        fallback_row_group_sizes.push_back(static_cast<int64_t>(rows) *
                                           kFallbackBytesPerRow);
    }
    auto rgs_per_cell = ComputeRowGroupsPerCell(fallback_row_group_sizes,
                                                GetCellTargetSizeBytes());

    std::vector<int64_t> expected_cell_sizes;
    for (size_t start = 0; start < fallback_row_group_sizes.size();
         start += rgs_per_cell) {
        const auto end =
            std::min(start + rgs_per_cell, fallback_row_group_sizes.size());
        int64_t cell_size = 0;
        for (size_t i = start; i < end; ++i) {
            cell_size += fallback_row_group_sizes[i];
        }
        expected_cell_sizes.push_back(cell_size);
    }

    auto all_field_metas = test_data_->GetFieldMetas(0);
    auto projected_field_id = FieldId(std::stoll(projected_column));
    std::unordered_map<FieldId, FieldMeta> projected_field_metas;
    projected_field_metas.emplace(projected_field_id,
                                  all_field_metas.at(projected_field_id));

    auto chunk_reader =
        std::make_unique<ColumnEstimateTestChunkReader>(std::move(delegate));
    auto translator = std::make_unique<ManifestGroupTranslator>(
        segment_id_,
        GroupChunkType::DEFAULT,
        /*column_group_index=*/0,
        std::move(chunk_reader),
        projected_field_metas,
        GetPhysicalColumnFieldIds(projected_field_metas),
        column_group->columns,
        *needed_columns,
        GetParam(),
        /*mmap_populate=*/true,
        mmap_dir_,
        projected_field_metas.size(),
        milvus::proto::common::LoadPriority::LOW,
        /*eager_load=*/false,
        /*warmup_policy=*/"",
        projected_column + "_fallback_unavailable",
        kFallbackBytesPerRow);

    auto meta = static_cast<GroupCTMeta*>(translator->meta());
    EXPECT_EQ(meta->chunk_memory_size_, expected_cell_sizes);
}

TEST_P(ManifestGroupTranslatorTest,
       TestProjectedColumnEstimateErrorUsesTotalEstimateWithoutSample) {
    const auto& column_group = test_data_->GetColumnGroups()->at(0);
    ASSERT_GT(column_group->columns.size(), 1);

    const auto& projected_column = column_group->columns.front();
    auto needed_columns = std::make_shared<std::vector<std::string>>(
        std::initializer_list<std::string>{projected_column});
    auto delegate = test_data_->CreateChunkReader(0, needed_columns);

    auto total_sizes_result = delegate->get_chunk_estimated_size();
    ASSERT_TRUE(total_sizes_result.ok())
        << total_sizes_result.status().ToString();
    const auto& total_sizes = total_sizes_result.ValueOrDie();
    auto rgs_per_cell =
        ComputeRowGroupsPerCell(total_sizes, GetCellTargetSizeBytes());

    std::vector<int64_t> expected_cell_sizes;
    for (size_t start = 0; start < total_sizes.size(); start += rgs_per_cell) {
        const auto end = std::min(start + rgs_per_cell, total_sizes.size());
        int64_t cell_size = 0;
        for (size_t i = start; i < end; ++i) {
            cell_size += static_cast<int64_t>(total_sizes[i]);
        }
        expected_cell_sizes.push_back(cell_size);
    }

    auto all_field_metas = test_data_->GetFieldMetas(0);
    auto projected_field_id = FieldId(std::stoll(projected_column));
    std::unordered_map<FieldId, FieldMeta> projected_field_metas;
    projected_field_metas.emplace(projected_field_id,
                                  all_field_metas.at(projected_field_id));

    auto chunk_reader =
        std::make_unique<ColumnEstimateTestChunkReader>(std::move(delegate));
    auto translator = std::make_unique<ManifestGroupTranslator>(
        segment_id_,
        GroupChunkType::DEFAULT,
        /*column_group_index=*/0,
        std::move(chunk_reader),
        projected_field_metas,
        GetPhysicalColumnFieldIds(projected_field_metas),
        column_group->columns,
        *needed_columns,
        GetParam(),
        /*mmap_populate=*/true,
        mmap_dir_,
        projected_field_metas.size(),
        milvus::proto::common::LoadPriority::LOW,
        /*eager_load=*/false,
        /*warmup_policy=*/"",
        projected_column + "_total_fallback");

    auto meta = static_cast<GroupCTMeta*>(translator->meta());
    EXPECT_EQ(meta->chunk_memory_size_, expected_cell_sizes);
}

TEST_P(ManifestGroupTranslatorTest,
       TestUnavailableEstimatesUseLastResortPerRow) {
    const auto& column_group = test_data_->GetColumnGroups()->at(0);
    ASSERT_GT(column_group->columns.size(), 1);

    const auto& projected_column = column_group->columns.front();
    auto needed_columns = std::make_shared<std::vector<std::string>>(
        std::initializer_list<std::string>{projected_column});
    auto delegate = test_data_->CreateChunkReader(0, needed_columns);

    auto row_group_rows_result = delegate->get_chunk_rows();
    ASSERT_TRUE(row_group_rows_result.ok())
        << row_group_rows_result.status().ToString();
    const auto& row_group_rows = row_group_rows_result.ValueOrDie();

    constexpr int64_t kLastResortBytesPerRow = 4096;
    std::vector<int64_t> expected_cell_sizes;
    expected_cell_sizes.reserve(row_group_rows.size());
    for (auto rows : row_group_rows) {
        expected_cell_sizes.push_back(static_cast<int64_t>(rows) *
                                      kLastResortBytesPerRow);
    }

    auto all_field_metas = test_data_->GetFieldMetas(0);
    auto projected_field_id = FieldId(std::stoll(projected_column));
    std::unordered_map<FieldId, FieldMeta> projected_field_metas;
    projected_field_metas.emplace(projected_field_id,
                                  all_field_metas.at(projected_field_id));

    auto chunk_reader = std::make_unique<ColumnEstimateTestChunkReader>(
        std::move(delegate),
        /*total_estimate_available=*/false);
    auto translator = std::make_unique<ManifestGroupTranslator>(
        segment_id_,
        GroupChunkType::DEFAULT,
        /*column_group_index=*/0,
        std::move(chunk_reader),
        projected_field_metas,
        GetPhysicalColumnFieldIds(projected_field_metas),
        column_group->columns,
        *needed_columns,
        GetParam(),
        /*mmap_populate=*/true,
        mmap_dir_,
        projected_field_metas.size(),
        milvus::proto::common::LoadPriority::LOW,
        /*eager_load=*/false,
        /*warmup_policy=*/"",
        projected_column + "_last_resort");

    auto meta = static_cast<GroupCTMeta*>(translator->meta());
    EXPECT_EQ(meta->chunk_memory_size_, expected_cell_sizes);
}

// Test get_cells with cids in reverse order to verify order preservation.
TEST_P(ManifestGroupTranslatorTest, TestGetCellsOrderPreservation) {
    auto use_mmap = GetParam();
    auto translator = MakeTranslator(/*cg_index=*/0, use_mmap);
    auto num_cells = translator->num_cells();
    ASSERT_GT(num_cells, 1);

    // Request cells in reverse order
    std::vector<cachinglayer::cid_t> reverse_cids;
    for (size_t i = num_cells; i > 0; --i) {
        reverse_cids.push_back(static_cast<cachinglayer::cid_t>(i - 1));
    }
    auto cells = translator->get_cells(nullptr, reverse_cids);
    EXPECT_EQ(cells.size(), reverse_cids.size());

    // Returned cids should be in the same order as input (reverse)
    for (size_t i = 0; i < cells.size(); ++i) {
        EXPECT_EQ(cells[i].first, reverse_cids[i])
            << "Order mismatch at index " << i;
    }

    // Also test with a subset of cids
    if (num_cells >= 3) {
        std::vector<cachinglayer::cid_t> subset_cids = {
            static_cast<cachinglayer::cid_t>(num_cells - 1), 0, 1};
        auto subset_cells = translator->get_cells(nullptr, subset_cids);
        EXPECT_EQ(subset_cells.size(), subset_cids.size());
        for (size_t i = 0; i < subset_cells.size(); ++i) {
            EXPECT_EQ(subset_cells[i].first, subset_cids[i]);
        }
    }
}

TEST_P(ManifestGroupTranslatorTest, TestAsyncLoadParity) {
    auto use_mmap = GetParam();
    auto count_mmap_files = [this]() {
        size_t count = 0;
        for (const auto& entry :
             std::filesystem::directory_iterator(mmap_dir_)) {
            count += entry.is_regular_file() ? 1 : 0;
        }
        return count;
    };
    auto sync_translator = MakeTranslator(0, use_mmap, false);
    auto async_translator = MakeTranslator(0, use_mmap, true);
    ASSERT_TRUE(sync_translator->meta()->loading_overhead_config.has_value());
    ASSERT_TRUE(async_translator->meta()->loading_overhead_config.has_value());
    EXPECT_EQ(sync_translator->meta()->loading_overhead_config->memory->group,
              async_translator->meta()->loading_overhead_config->memory->group);
    EXPECT_EQ(
        async_translator->meta()->loading_overhead_config->memory->group,
        cachinglayer::LoadMemoryOverheadController::GetInstance().GetOrCreate(
            milvus::storage::InitialLoadOverheadExecutorSlots()));
    if (use_mmap) {
        EXPECT_EQ(
            sync_translator->meta()->loading_overhead_config->file->group,
            async_translator->meta()->loading_overhead_config->file->group);
        EXPECT_EQ(
            async_translator->meta()->loading_overhead_config->file->group,
            cachinglayer::LoadFileOverheadController::GetInstance().GetOrCreate(
                milvus::storage::InitialLoadOverheadExecutorSlots()));
    }
    ASSERT_EQ(sync_translator->num_cells(), async_translator->num_cells());

    std::vector<milvus::cachinglayer::cid_t> cids(sync_translator->num_cells());
    std::iota(cids.begin(), cids.end(), 0);
    std::reverse(cids.begin(), cids.end());

    auto mmap_files_before_sync = count_mmap_files();
    auto sync_cells = sync_translator->get_cells(nullptr, cids);
    auto mmap_files_before_async = count_mmap_files();
    if (use_mmap) {
        EXPECT_GT(mmap_files_before_async, mmap_files_before_sync);
    } else {
        EXPECT_EQ(mmap_files_before_async, mmap_files_before_sync);
    }
    storage::LocalFileIOPool::GetInstance().Configure(1);
    auto async_cells = folly::coro::blockingWait(
        async_translator->get_cells_async(nullptr, cids));
    auto mmap_files_after_async = count_mmap_files();
    if (use_mmap) {
        EXPECT_GT(mmap_files_after_async, mmap_files_before_async);
    } else {
        EXPECT_EQ(mmap_files_after_async, mmap_files_before_async);
    }
    ASSERT_EQ(sync_cells.size(), async_cells.size());
    const auto field_metas = test_data_->GetFieldMetas(0);
    for (size_t i = 0; i < sync_cells.size(); ++i) {
        EXPECT_EQ(sync_cells[i].first, async_cells[i].first);
        for (const auto& field_meta : field_metas) {
            const auto field_id = field_meta.first;
            auto sync_chunk = sync_cells[i].second->GetChunk(field_id);
            auto async_chunk = async_cells[i].second->GetChunk(field_id);
            ASSERT_NE(sync_chunk, nullptr);
            ASSERT_NE(async_chunk, nullptr);
            ASSERT_EQ(sync_chunk->RowNums(), async_chunk->RowNums());
            ASSERT_EQ(sync_chunk->Size(), async_chunk->Size());
            EXPECT_EQ(std::memcmp(sync_chunk->RawData(),
                                  async_chunk->RawData(),
                                  sync_chunk->Size()),
                      0);
        }
    }
}

TEST_P(ManifestGroupTranslatorTest, LegacyReadYieldsAndDrainsOnCancellation) {
    auto reader =
        std::make_shared<CountingChunkReader>(test_data_->CreateChunkReader(0));
    auto translator = MakeTranslator(0, GetParam(), false, reader);
    const std::vector<cachinglayer::cid_t> cids{0};
    folly::CPUThreadPoolExecutor caller(1);
    folly::CancellationSource cancellation;
    std::promise<void> started;
    auto started_future = started.get_future();
    std::promise<void> release;
    auto released = release.get_future().share();
    reader->before_sync_read = [&] {
        started.set_value();
        released.wait();
    };
    auto operation = std::async(std::launch::async, [&] {
        return folly::coro::blockingWait(folly::coro::co_withExecutor(
            &caller,
            folly::coro::co_withCancellation(
                cancellation.getToken(),
                translator->get_cells_async(nullptr, cids))));
    });
    auto cleanup = folly::makeGuard([&] { release.set_value(); });
    ASSERT_EQ(started_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    auto marker = std::make_shared<std::promise<void>>();
    auto marker_future = marker->get_future();
    caller.add([marker] { marker->set_value(); });
    EXPECT_EQ(marker_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    cancellation.requestCancellation();
    EXPECT_EQ(operation.wait_for(std::chrono::milliseconds(30)),
              std::future_status::timeout);
    release.set_value();
    cleanup.dismiss();
    ASSERT_EQ(operation.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    try {
        operation.get();
        FAIL()
            << "expected inherited cancellation after synchronous read drains";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }
    EXPECT_GT(reader->SyncCalls(), 0);
    EXPECT_EQ(reader->AsyncCalls(), 0);
}

TEST_P(ManifestGroupTranslatorTest,
       LegacyBudgetWaitYieldsAndCancelsBeforeRead) {
    auto reader =
        std::make_shared<CountingChunkReader>(test_data_->CreateChunkReader(0));
    auto translator = MakeTranslator(0, GetParam(), false, reader);
    const std::vector<cachinglayer::cid_t> cids{0};
    auto& budget = cachinglayer::LoadAdmissionController::GetInstance();
    const auto capacity = budget.CapacityBytes();
    budget.SetCapacityBytes(1);
    budget.Acquire({1, 1}, LoadSchedulingPriority::High);
    auto restore = folly::makeGuard([&] { budget.SetCapacityBytes(capacity); });
    folly::CPUThreadPoolExecutor caller(1);
    folly::CancellationSource cancellation;
    std::promise<void> started;
    auto started_future = started.get_future();
    auto load = [&]()
        -> folly::coro::Task<std::vector<
            std::pair<cachinglayer::cid_t, std::unique_ptr<GroupChunk>>>> {
        started.set_value();
        co_return co_await translator->get_cells_async(nullptr, cids);
    };
    auto operation = std::async(std::launch::async, [&] {
        return folly::coro::blockingWait(folly::coro::co_withExecutor(
            &caller,
            folly::coro::co_withCancellation(cancellation.getToken(), load())));
    });
    auto cleanup = folly::makeGuard([&] {
        cancellation.requestCancellation();
        budget.Release({1, 1});
    });
    ASSERT_EQ(started_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    auto marker = std::make_shared<std::promise<void>>();
    auto marker_future = marker->get_future();
    caller.add([marker] { marker->set_value(); });
    EXPECT_EQ(marker_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    EXPECT_EQ(operation.wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    cancellation.requestCancellation();
    ASSERT_EQ(operation.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    try {
        operation.get();
        FAIL() << "expected inherited cancellation while awaiting budget";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }
    EXPECT_EQ(reader->SyncCalls(), 0);
    EXPECT_EQ(reader->AsyncCalls(), 0);
}

TEST_P(ManifestGroupTranslatorTest, AsyncOverheadBoundsWholeWindows) {
    const auto previous_window =
        milvus::storage::LoadFieldDataReadWindowSizeBytes();
    const auto previous_cell_target = GetCellTargetSizeBytes();
    auto restore = folly::makeGuard([&] {
        milvus::storage::SetLoadFieldDataReadWindowSizeBytes(previous_window);
        SetCellTargetSizeBytes(previous_cell_target);
    });
    SetCellTargetSizeBytes(1);
    const int64_t wide_window = 4 * FieldDataLoadBatchTargetBytes();
    for (const int64_t window :
         {int64_t{1}, wide_window, std::numeric_limits<int64_t>::max()}) {
        milvus::storage::SetLoadFieldDataReadWindowSizeBytes(window);
        // Group 0 contains arrays; group 1 contains only a vector field.
        for (const int64_t group : {int64_t{0}, int64_t{1}}) {
            auto translator = MakeTranslator(group, GetParam(), true);
            const auto* meta = static_cast<GroupCTMeta*>(translator->meta());
            ASSERT_GT(meta->chunk_memory_size_.size(), 1);
            const auto largest_cell =
                *std::max_element(meta->chunk_memory_size_.begin(),
                                  meta->chunk_memory_size_.end());
            if (window == wide_window) {
                ASSERT_LT(largest_cell, window);
            }
            const auto data_bound = std::max(window, largest_cell);
            const auto memory_bound =
                group == 0
                    ? (data_bound > std::numeric_limits<int64_t>::max() / 2
                           ? std::numeric_limits<int64_t>::max()
                           : 2 * data_bound)
                    : data_bound;
            ASSERT_TRUE(meta->loading_overhead_config.has_value());
            const auto& config = *meta->loading_overhead_config;
            ASSERT_TRUE(config.memory.has_value());
            EXPECT_EQ(config.memory->max_runtime_unit, memory_bound);
            if (GetParam()) {
                ASSERT_TRUE(config.file.has_value());
                EXPECT_EQ(config.file->max_runtime_unit, data_bound);
            }
        }
    }
}

TEST_P(ManifestGroupTranslatorTest, AsyncReadWindowIsCapturedForReloads) {
    auto previous = milvus::storage::LoadFieldDataReadWindowSizeBytes();
    auto restore = folly::makeGuard([previous]() {
        milvus::storage::SetLoadFieldDataReadWindowSizeBytes(previous);
    });
    auto previous_cell_target = GetCellTargetSizeBytes();
    auto restore_cell_target = folly::makeGuard([previous_cell_target]() {
        SetCellTargetSizeBytes(previous_cell_target);
    });
    auto use_mmap = GetParam();

    SetCellTargetSizeBytes(1);
    milvus::storage::SetLoadFieldDataReadWindowSizeBytes(
        std::numeric_limits<int64_t>::max());
    auto wide_window_reader =
        std::make_shared<CountingChunkReader>(test_data_->CreateChunkReader(0));
    auto wide_window_translator =
        MakeTranslator(0, use_mmap, true, wide_window_reader);
    auto num_cells = wide_window_translator->num_cells();
    ASSERT_GT(num_cells, 1);
    std::vector<cachinglayer::cid_t> cids(num_cells);
    std::iota(cids.begin(), cids.end(), 0);
    auto wide_window_cells = wide_window_translator->get_cells(nullptr, cids);
    EXPECT_EQ(wide_window_cells.size(), num_cells);
    EXPECT_EQ(wide_window_reader->AsyncCalls(), 1);

    milvus::storage::SetLoadFieldDataReadWindowSizeBytes(1);
    auto reloaded_cells = wide_window_translator->get_cells(nullptr, cids);
    EXPECT_EQ(reloaded_cells.size(), num_cells);
    EXPECT_EQ(wide_window_reader->AsyncCalls(), 2);

    auto limited_reader =
        std::make_shared<CountingChunkReader>(test_data_->CreateChunkReader(0));
    auto limited_translator = MakeTranslator(0, use_mmap, true, limited_reader);
    auto limited_cells = limited_translator->get_cells(nullptr, cids);
    EXPECT_EQ(limited_cells.size(), num_cells);
    EXPECT_EQ(limited_reader->AsyncCalls(), num_cells);

    milvus::storage::SetLoadFieldDataReadWindowSizeBytes(
        std::numeric_limits<int64_t>::max());
    auto limited_reload = limited_translator->get_cells(nullptr, cids);
    EXPECT_EQ(limited_reload.size(), num_cells);
    EXPECT_EQ(limited_reader->AsyncCalls(), 2 * num_cells);
}

TEST_P(ManifestGroupTranslatorTest, RoutesAsyncFinalizationByMmapMode) {
    auto use_mmap = GetParam();
    auto& pool = storage::LocalFileIOPool::GetInstance();
    pool.Configure(1);
    auto io_executor = pool.GetExecutor();
    ASSERT_TRUE(io_executor);
    auto* worker_executor =
        dynamic_cast<folly::CPUThreadPoolExecutor*>(io_executor.get());
    ASSERT_NE(worker_executor, nullptr);

    auto blocker_started_promise = std::make_shared<std::promise<void>>();
    auto blocker_started = blocker_started_promise->get_future();
    auto release_blocker_promise = std::make_shared<std::promise<void>>();
    auto release_blocker = release_blocker_promise->get_future().share();
    io_executor->add([blocker_started_promise, release_blocker]() {
        blocker_started_promise->set_value();
        release_blocker.wait();
    });
    if (blocker_started.wait_for(std::chrono::seconds(5)) !=
        std::future_status::ready) {
        release_blocker_promise->set_value();
        FAIL() << "local file I/O blocker did not start";
    }

    auto translator = MakeTranslator(0, use_mmap, true);
    std::vector<cachinglayer::cid_t> cids{0};
    using CellResult =
        std::pair<cachinglayer::cid_t, std::unique_ptr<GroupChunk>>;
    folly::CPUThreadPoolExecutor caller(1);
    std::future<std::vector<CellResult>> load;
    bool blocker_released = false;
    auto release_guard = folly::makeGuard([&]() {
        if (!blocker_released) {
            release_blocker_promise->set_value();
        }
    });
    load = std::async(std::launch::async, [&translator, &cids, &caller]() {
        return folly::coro::blockingWait(folly::coro::co_withExecutor(
            &caller, translator->get_cells_async(nullptr, cids)));
    });

    if (use_mmap) {
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (worker_executor->getPendingTaskCount() == 0 &&
               load.wait_for(std::chrono::milliseconds(0)) !=
                   std::future_status::ready &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_GT(worker_executor->getPendingTaskCount(), 0);
        auto progress = std::make_shared<std::promise<void>>();
        auto progressed = progress->get_future();
        caller.add([progress] { progress->set_value(); });
        EXPECT_EQ(progressed.wait_for(std::chrono::seconds(2)),
                  std::future_status::ready)
            << "the translator must release its caller while local I/O waits";
        EXPECT_EQ(load.wait_for(std::chrono::milliseconds(0)),
                  std::future_status::timeout);
    } else {
        EXPECT_EQ(load.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        EXPECT_EQ(worker_executor->getPendingTaskCount(), 0);
    }

    release_blocker_promise->set_value();
    blocker_released = true;
    release_guard.dismiss();
    auto cells = load.get();
    ASSERT_EQ(cells.size(), 1);
    EXPECT_EQ(cells.front().first, cids.front());
}

TEST_P(ManifestGroupTranslatorTest, CapturesAsyncRolloutAtConstruction) {
    milvus::storage::SetLoadAsyncReadEnabled(false);
    auto sync_reader =
        std::make_shared<CountingChunkReader>(test_data_->CreateChunkReader(0));
    auto sync_translator = MakeTranslator(
        0, GetParam(), milvus::storage::LoadAsyncReadEnabled(), sync_reader);
    milvus::storage::SetLoadAsyncReadEnabled(true);
    sync_translator->get_cells(nullptr, {0});
    EXPECT_GT(sync_reader->SyncCalls(), 0);
    EXPECT_EQ(sync_reader->AsyncCalls(), 0);

    auto async_reader =
        std::make_shared<CountingChunkReader>(test_data_->CreateChunkReader(0));
    auto async_translator = MakeTranslator(
        0, GetParam(), milvus::storage::LoadAsyncReadEnabled(), async_reader);
    milvus::storage::SetLoadAsyncReadEnabled(false);
    async_translator->get_cells(nullptr, {0});
    EXPECT_EQ(async_reader->SyncCalls(), 0);
    EXPECT_GT(async_reader->AsyncCalls(), 0);
}

TEST_P(ManifestGroupTranslatorTest, PreservesMetadataStorageError) {
    auto reader =
        std::make_shared<CountingChunkReader>(test_data_->CreateChunkReader(0));
    reader->SetChunkRowsStatus(milvus_storage::MakeExtendError(
        milvus_storage::ExtendStatusCode::StorageTransientTimeout,
        "metadata timeout"));

    try {
        MakeTranslator(0, GetParam(), true, reader);
        FAIL() << "expected storage metadata error";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::StorageTransientError);
    }
}

// Test cells_storage_bytes sums up correctly.
TEST_P(ManifestGroupTranslatorTest, TestCellsStorageBytes) {
    auto use_mmap = GetParam();
    auto translator = MakeTranslator(/*cg_index=*/0, use_mmap);
    auto num_cells = translator->num_cells();
    auto meta = static_cast<GroupCTMeta*>(translator->meta());

    // cells_storage_bytes for all cids
    std::vector<cachinglayer::cid_t> all_cids;
    for (size_t i = 0; i < num_cells; ++i) {
        all_cids.push_back(static_cast<cachinglayer::cid_t>(i));
    }
    auto total_bytes = translator->cells_storage_bytes(all_cids);
    EXPECT_GT(total_bytes, 0);

    // Should match summing individual cells (with min 1MB per cell)
    constexpr int64_t MIN_STORAGE_BYTES = 1 * 1024 * 1024;
    int64_t expected_total = 0;
    for (size_t i = 0; i < num_cells; ++i) {
        expected_total +=
            std::max(meta->chunk_memory_size_[i], MIN_STORAGE_BYTES);
    }
    EXPECT_EQ(total_bytes, expected_total);
}

// Test num_rows_until_chunk prefix sums are correct.
TEST_P(ManifestGroupTranslatorTest, TestNumRowsUntilChunk) {
    auto use_mmap = GetParam();

    for (int64_t cg_idx = 0; cg_idx < test_data_->NumColumnGroups(); ++cg_idx) {
        auto translator = MakeTranslator(cg_idx, use_mmap);
        auto meta = static_cast<GroupCTMeta*>(translator->meta());

        // num_rows_until_chunk_ is prefix sum with size = num_cells + 1
        EXPECT_EQ(meta->num_rows_until_chunk_.size(),
                  translator->num_cells() + 1);

        // First element should be 0
        EXPECT_EQ(meta->num_rows_until_chunk_[0], 0);

        // Should be monotonically increasing
        for (size_t i = 1; i < meta->num_rows_until_chunk_.size(); ++i) {
            EXPECT_GT(meta->num_rows_until_chunk_[i],
                      meta->num_rows_until_chunk_[i - 1])
                << "non-increasing at index " << i << " for cg " << cg_idx;
        }

        // Total rows across cells should match what the chunk reader
        // reports. The Parquet writer may split input batches into more
        // row groups, so this can exceed n_batch * per_batch.
        auto chunk_reader = test_data_->CreateChunkReader(cg_idx);
        auto chunk_rows_result = chunk_reader->get_chunk_rows();
        ASSERT_TRUE(chunk_rows_result.ok());
        int64_t expected_total_rows = 0;
        for (auto r : chunk_rows_result.ValueOrDie()) {
            expected_total_rows += static_cast<int64_t>(r);
        }
        EXPECT_EQ(meta->num_rows_until_chunk_.back(), expected_total_rows)
            << "total rows mismatch for cg " << cg_idx;
    }
}

// Test cell_row_group_ranges_ cover all row groups without gaps.
TEST_P(ManifestGroupTranslatorTest, TestRowGroupRangesCoverage) {
    auto use_mmap = GetParam();
    auto translator = MakeTranslator(/*cg_index=*/0, use_mmap);
    auto meta = static_cast<GroupCTMeta*>(translator->meta());
    auto num_cells = translator->num_cells();

    EXPECT_EQ(meta->cell_row_group_ranges_.size(), num_cells);

    auto chunk_reader = test_data_->CreateChunkReader(0);
    auto row_group_sizes =
        chunk_reader->get_chunk_estimated_size().ValueOrDie();
    auto rgs_per_cell =
        ComputeRowGroupsPerCell(row_group_sizes, GetCellTargetSizeBytes());

    // Ranges should be contiguous and cover [0, total_row_groups_)
    size_t expected_start = 0;
    for (size_t cid = 0; cid < num_cells; ++cid) {
        auto [start, end] = meta->get_row_group_range(cid);
        EXPECT_EQ(start, expected_start) << "gap at cid " << cid;
        EXPECT_GT(end, start) << "empty range at cid " << cid;
        EXPECT_LE(end - start, rgs_per_cell)
            << "range too large at cid " << cid;
        expected_start = end;
    }
    EXPECT_EQ(expected_start, meta->total_row_groups_);
}

INSTANTIATE_TEST_SUITE_P(ManifestGroupTranslator,
                         ManifestGroupTranslatorTest,
                         testing::Bool());

// One physical Struct column, with deterministic sizes for each estimate path.
class StructProjectionTestReader : public milvus_storage::api::ChunkReader {
 public:
    explicit StructProjectionTestReader(int estimate_mode,
                                        bool missing_child = false)
        : estimate_mode_(estimate_mode) {
        arrow::Int64Builder builder;
        EXPECT_TRUE(builder.AppendValues({11, 22}).ok());
        auto values = builder.Finish().ValueOrDie();
        auto items = arrow::StructArray::Make(
                         missing_child ? arrow::ArrayVector{values}
                                       : arrow::ArrayVector{values, values},
                         missing_child ? std::vector<std::string>{"a"}
                                       : std::vector<std::string>{"a", "b"})
                         .ValueOrDie();
        batch_ = arrow::RecordBatch::Make(
            arrow::schema({arrow::field("items", items->type())}), 2, {items});
    }
    size_t
    total_number_of_chunks() const override {
        return 1;
    }
    arrow::Result<std::vector<int64_t>>
    get_chunk_indices(const std::vector<int64_t>&) override {
        return std::vector<int64_t>{0};
    }
    arrow::Result<std::shared_ptr<arrow::RecordBatch>>
    get_chunk(int64_t) override {
        return batch_;
    }
    arrow::Result<std::vector<std::shared_ptr<arrow::RecordBatch>>>
    get_chunks(const std::vector<int64_t>&, size_t) override {
        return std::vector<std::shared_ptr<arrow::RecordBatch>>{batch_};
    }
    arrow::Result<std::vector<uint64_t>>
    get_chunk_rows() override {
        return std::vector<uint64_t>{2};
    }
    arrow::Result<std::vector<uint64_t>>
    get_chunk_estimated_size() override {
        if (estimate_mode_ > 1)
            return arrow::Status::NotImplemented("no total estimate");
        return std::vector<uint64_t>{100};
    }
    arrow::Result<std::vector<std::vector<uint64_t>>>
    get_chunk_column_estimated_size() override {
        if (estimate_mode_ > 0)
            return arrow::Status::NotImplemented("no column estimate");
        return std::vector<std::vector<uint64_t>>{{100}};
    }

 private:
    int estimate_mode_;
    std::shared_ptr<arrow::RecordBatch> batch_;
};

TEST_P(ManifestGroupTranslatorTest,
       StructProjectionSelectedChildrenAndEstimates) {
    milvus::proto::schema::CollectionSchema source;
    source.set_external_source("s3://bucket/path");
    source.set_external_spec(R"({"format":"parquet"})");
    auto* pk = source.add_fields();
    pk->set_fieldid(100);
    pk->set_name("pk");
    pk->set_data_type(milvus::proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);
    pk->set_external_field("pk");
    auto* parent = source.add_struct_array_fields();
    parent->set_name("items");
    parent->set_fieldid(200);
    for (int64_t id : {201, 202}) {
        auto* child = parent->add_fields();
        child->set_fieldid(id);
        child->set_name(id == 201 ? "items[a]" : "items[b]");
        child->set_external_field(child->name());
        child->set_data_type(milvus::proto::schema::DataType::Array);
        child->set_element_type(milvus::proto::schema::DataType::Int64);
    }
    auto schema = Schema::ParseFrom(source);
    for (bool async : {false, true}) {
        for (int count : {1, 2}) {
            std::vector<FieldId> selected{FieldId(201)};
            if (count == 2)
                selected.emplace_back(202);
            std::unordered_map<FieldId, FieldMeta> metas;
            for (auto id : selected) metas.emplace(id, (*schema)[id]);
            for (int mode : {0, 1, 2, 3}) {
                SCOPED_TRACE(testing::Message()
                             << "children=" << count << " mode=" << mode);
                ManifestGroupTranslator translator(
                    segment_id_,
                    GroupChunkType::DEFAULT,
                    0,
                    std::make_shared<StructProjectionTestReader>(mode,
                                                                 count == 1),
                    metas,
                    {},
                    std::vector<std::string>{"items"},
                    std::vector<std::string>{"items"},
                    GetParam(),
                    true,
                    mmap_dir_,
                    count,
                    milvus::proto::common::LoadPriority::LOW,
                    true,
                    "",
                    "",
                    mode == 2 ? 10 : 0,
                    "",
                    std::nullopt,
                    MmapChunkWritebackMode::Disabled,
                    async,
                    schema->GetOrdinaryStructProjections(selected));
                auto* meta = static_cast<GroupCTMeta*>(translator.meta());
                const int64_t base_size =
                    mode < 2 ? 100 : (mode == 2 ? 20 : 8192);
                EXPECT_EQ(meta->chunk_memory_size_,
                          std::vector<int64_t>{base_size * count});
                auto cells = translator.get_cells(nullptr, {0});
                ASSERT_EQ(cells.size(), 1);
                ASSERT_NE(cells[0].second->GetChunk(FieldId(201)), nullptr);
                EXPECT_EQ(cells[0].second->GetChunk(FieldId(201))->RowNums(),
                          2);
                EXPECT_EQ(cells[0].second->GetChunk(FieldId(202)) != nullptr,
                          count == 2);
            }
        }
    }
    std::vector<FieldId> selected{FieldId(201), FieldId(202)};
    std::unordered_map<FieldId, FieldMeta> metas;
    for (auto id : selected) metas.emplace(id, (*schema)[id]);
    auto make = [&](OrdinaryStructProjections projections, bool missing_child) {
        return std::make_unique<ManifestGroupTranslator>(
            segment_id_,
            GroupChunkType::DEFAULT,
            0,
            std::make_shared<StructProjectionTestReader>(0, missing_child),
            metas,
            std::unordered_map<std::string, std::vector<FieldId>>{},
            std::vector<std::string>{"items"},
            std::vector<std::string>{"items"},
            GetParam(),
            true,
            mmap_dir_,
            2,
            milvus::proto::common::LoadPriority::LOW,
            true,
            "",
            "",
            0,
            "",
            std::nullopt,
            MmapChunkWritebackMode::Disabled,
            false,
            std::move(projections));
    };
    auto projections = schema->GetOrdinaryStructProjections(selected);
    auto missing = make(projections, true);
    EXPECT_THROW(missing->get_cells(nullptr, {0}), milvus::SegcoreError);
    projections.at("items").child_field_ids.push_back(FieldId(201));
    EXPECT_THROW(make(projections, false), milvus::SegcoreError);
    projections = schema->GetOrdinaryStructProjections(selected);
    projections.at("items").parent_field_id = FieldId(201);
    EXPECT_THROW(make(projections, false), milvus::SegcoreError);
}
