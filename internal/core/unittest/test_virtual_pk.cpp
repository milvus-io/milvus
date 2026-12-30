// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <gtest/gtest.h>

#include "common/VirtualPK.h"
#include "mmap/ColumnGetter.h"
#include "mmap/ChunkedColumnFilter.h"
#include "mmap/VirtualPKChunkedColumn.h"

using namespace milvus;

class VirtualPKTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
    }
};

// Test GetVirtualPK function
TEST_F(VirtualPKTest, GetVirtualPK) {
    // Test basic virtual PK generation
    int64_t segment_id = 12345;
    int64_t offset = 100;
    int64_t virtual_pk = GetVirtualPK(segment_id, offset);

    // Virtual PK format: (segment_id << 32) | offset
    int64_t expected = (segment_id << 32) | offset;
    ASSERT_EQ(virtual_pk, expected);
}

TEST_F(VirtualPKTest, GetVirtualPKWithLargeOffset) {
    // Test with large offset (near 32-bit limit)
    int64_t segment_id = 1;
    int64_t offset = 0xFFFFFFFF;  // Max 32-bit value
    int64_t virtual_pk = GetVirtualPK(segment_id, offset);

    ASSERT_EQ(ExtractSegmentIDFromVirtualPK(virtual_pk), 1);
    ASSERT_EQ(ExtractOffsetFromVirtualPK(virtual_pk), 0xFFFFFFFF);
}

TEST_F(VirtualPKTest, GetVirtualPKWithLargeSegmentID) {
    // Milvus segment IDs are TSO-allocated 64-bit values.
    // GetVirtualPK truncates to lower 32 bits - this is expected.
    int64_t segment_id = 0x100000001;  // 33-bit value, lower 32 bits = 1
    int64_t offset = 42;
    int64_t virtual_pk = GetVirtualPK(segment_id, offset);

    ASSERT_TRUE(IsVirtualPKFromSegment(virtual_pk, segment_id));
    ASSERT_EQ(ExtractOffsetFromVirtualPK(virtual_pk), 42);
    ASSERT_EQ(ExtractSegmentIDFromVirtualPK(virtual_pk),
              GetTruncatedSegmentID(segment_id));
}

// Test ExtractSegmentIDFromVirtualPK function
TEST_F(VirtualPKTest, ExtractSegmentID) {
    int64_t segment_id = 999;
    int64_t offset = 500;
    int64_t virtual_pk = GetVirtualPK(segment_id, offset);

    ASSERT_EQ(ExtractSegmentIDFromVirtualPK(virtual_pk), segment_id);
}

// Test ExtractOffsetFromVirtualPK function
TEST_F(VirtualPKTest, ExtractOffset) {
    int64_t segment_id = 999;
    int64_t offset = 500;
    int64_t virtual_pk = GetVirtualPK(segment_id, offset);

    ASSERT_EQ(ExtractOffsetFromVirtualPK(virtual_pk), offset);
}

// Test IsVirtualPKFromSegment function
TEST_F(VirtualPKTest, IsVirtualPKFromSegment) {
    int64_t segment_id = 12345;
    int64_t offset = 100;
    int64_t virtual_pk = GetVirtualPK(segment_id, offset);

    ASSERT_TRUE(IsVirtualPKFromSegment(virtual_pk, segment_id));
    ASSERT_FALSE(IsVirtualPKFromSegment(virtual_pk, segment_id + 1));
    ASSERT_FALSE(IsVirtualPKFromSegment(virtual_pk, 0));
}

TEST_F(VirtualPKTest, IsVirtualPKFromSegmentWithTruncation) {
    // Test that comparison works when segment IDs differ in upper bits
    int64_t segment_id = 0x1000000001;  // Upper bits set
    int64_t truncated_segment_id = 1;   // Same lower 32 bits
    int64_t offset = 100;
    int64_t virtual_pk = GetVirtualPK(segment_id, offset);

    // Both should match because only lower 32 bits are compared
    ASSERT_TRUE(IsVirtualPKFromSegment(virtual_pk, segment_id));
    ASSERT_TRUE(IsVirtualPKFromSegment(virtual_pk, truncated_segment_id));
}

// Test GetTruncatedSegmentID function
TEST_F(VirtualPKTest, GetTruncatedSegmentID) {
    int64_t segment_id = 0x1FFFFFFFF;  // 33-bit value
    int64_t truncated = GetTruncatedSegmentID(segment_id);

    ASSERT_EQ(truncated, segment_id & 0xFFFFFFFF);
    ASSERT_EQ(truncated, 0xFFFFFFFF);
}

// Test round-trip: create virtual PK, extract components, verify
TEST_F(VirtualPKTest, RoundTrip) {
    for (int64_t seg = 0; seg < 100; seg++) {
        for (int64_t off = 0; off < 100; off++) {
            int64_t virtual_pk = GetVirtualPK(seg, off);
            ASSERT_EQ(ExtractSegmentIDFromVirtualPK(virtual_pk), seg);
            ASSERT_EQ(ExtractOffsetFromVirtualPK(virtual_pk), off);
            ASSERT_TRUE(IsVirtualPKFromSegment(virtual_pk, seg));
        }
    }
}

// Test VirtualPKChunkedColumn
class VirtualPKChunkedColumnTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
    }
};

class TrackingVirtualPKChunkedColumn : public VirtualPKChunkedColumn {
 public:
    using VirtualPKChunkedColumn::Take;

    TrackingVirtualPKChunkedColumn(int64_t segment_id, int64_t num_rows)
        : VirtualPKChunkedColumn(segment_id, num_rows) {
    }

    PinWrapper<Chunk*>
    GetChunk(milvus::OpContext* op_ctx, int64_t chunk_id) const override {
        ++get_chunk_calls;
        return VirtualPKChunkedColumn::GetChunk(op_ctx, chunk_id);
    }

    PinWrapper<SpanBase>
    Span(milvus::OpContext* op_ctx, int64_t chunk_id) const override {
        ++span_calls;
        return VirtualPKChunkedColumn::Span(op_ctx, chunk_id);
    }

    mutable int get_chunk_calls{0};
    mutable int span_calls{0};
};

TEST_F(VirtualPKChunkedColumnTest, TakeCandidateMaskSkipsUnrequestedOffsets) {
    TrackingVirtualPKChunkedColumn column(12345, 10);
    const int32_t offsets[]{3, -1, 3, 100};
    TargetBitmap backing(4 + 13, false);
    auto candidates = backing.view(7, 4);
    const auto candidate_view = candidates.view();
    candidates.set(0);
    candidates.set(2);
    for (const auto policy :
         {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
        auto options = TakeOptions{OffsetView::From(offsets, 4),
                                   TargetType::Int64,
                                   nullptr,
                                   policy,
                                   &candidate_view};
        auto take = column.Take(nullptr, options);
        ASSERT_NE(take, nullptr);
        EXPECT_EQ(*take->Get<int64_t>(0).value, GetVirtualPK(12345, 3));
        EXPECT_EQ(*take->Get<int64_t>(2).value, GetVirtualPK(12345, 3));
        EXPECT_THROW(take->IsValid(1), SegcoreError);
        EXPECT_EQ(take->GetOwn().size, 4);
        EXPECT_EQ(column.get_chunk_calls, 0);
        TargetBitmap wrong_size(1, true);
        const auto wrong_size_view = wrong_size.view();
        options.candidate_mask = &wrong_size_view;
        EXPECT_THROW(column.Take(nullptr, options), SegcoreError);
    }
}

TEST_F(VirtualPKChunkedColumnTest, BasicProperties) {
    int64_t segment_id = 12345;
    int64_t num_rows = 1000;

    VirtualPKChunkedColumn column(segment_id, num_rows);

    ASSERT_EQ(column.NumRows(), num_rows);
    ASSERT_EQ(column.num_chunks(), 1);
    ASSERT_EQ(column.chunk_row_nums(0), num_rows);
    ASSERT_EQ(column.DataByteSize(), num_rows * sizeof(int64_t));
    ASSERT_FALSE(column.IsNullable());
    ASSERT_EQ(column.GetSegmentID(), segment_id);
    ASSERT_EQ(column.GetTruncatedSegmentID(),
              GetTruncatedSegmentID(segment_id));
}

TEST_F(VirtualPKChunkedColumnTest, GetVirtualPKAt) {
    int64_t segment_id = 100;
    int64_t num_rows = 50;

    TrackingVirtualPKChunkedColumn column(segment_id, num_rows);
    using Policy = GetterPinPolicy;
    ColumnGetter<int64_t> cached(nullptr, column);
    ColumnGetter<int64_t> automatic(nullptr, column, Policy::Auto);
    ColumnGetter<int64_t> transient(nullptr, column, Policy::Transient);
    EXPECT_THROW(ColumnGetter<double>(nullptr, column), SegcoreError);
    EXPECT_THROW(transient.Get(0), SegcoreError);
    EXPECT_THROW(cached.Get(-1), SegcoreError);
    EXPECT_THROW(automatic.Get(num_rows), SegcoreError);
    EXPECT_THROW(transient.GetOwn(num_rows), SegcoreError);
    auto range =
        column.Take(nullptr, {OffsetView::Range(7, 3), TargetType::Int64});
    ASSERT_NE(range, nullptr);
    EXPECT_FALSE(range->IsOwned());
    EXPECT_EQ(range->Get<int64_t>(2).value, GetVirtualPK(segment_id, 9));
    auto values = range->GetOwn();
    EXPECT_TRUE(range->IsOwned());
    EXPECT_EQ(range->Get<int64_t>(0).value, GetVirtualPK(segment_id, 7));
    range.reset();
    ASSERT_EQ(values.size, 3);
    EXPECT_EQ(values.values.data_as<int64_t>()[1], GetVirtualPK(segment_id, 8));
    EXPECT_THROW(
        column.Take(nullptr,
                    {OffsetView::Range(num_rows - 1, 2), TargetType::Int64}),
        SegcoreError);

    for (int64_t i = 0; i < num_rows; i++) {
        int64_t expected = GetVirtualPK(segment_id, i);
        ASSERT_EQ(column.GetVirtualPKAt(i), expected);
        EXPECT_EQ(cached.Get(i), expected);
        EXPECT_EQ(automatic.Get(i), expected);
        EXPECT_EQ(transient.GetOwn(i), expected);
    }
    EXPECT_EQ(column.get_chunk_calls, 0);
    EXPECT_EQ(column.span_calls, 0);
}

TEST_F(VirtualPKChunkedColumnTest, BatchTake) {
    int64_t segment_id = 200;
    int64_t num_rows = 100;

    VirtualPKChunkedColumn column(segment_id, num_rows);

    std::vector<int64_t> offsets = {99, 0, 10, 50, 10};
    auto take = column.Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(offsets.data(), offsets.size()),
            ColumnInterface::TargetType::Int64,
            nullptr,
            TakePinPolicy::Batch});
    ASSERT_NE(take, nullptr);
    ASSERT_EQ(take->Size(), offsets.size());

    for (size_t i = 0; i < offsets.size(); i++) {
        int64_t expected = GetVirtualPK(segment_id, offsets[i]);
        const auto item = take->Get<int64_t>(i);
        EXPECT_TRUE(item.is_valid);
        ASSERT_TRUE(item.value.has_value());
        ASSERT_EQ(*item.value, expected);
    }
}

TEST_F(VirtualPKChunkedColumnTest,
       Int64VirtualPrimaryKeyUsesFixedWidthScanCursor) {
    constexpr int64_t segment_id = 200;
    constexpr int64_t num_rows = 5;
    VirtualPKChunkedColumn column(segment_id, num_rows);

    auto cursor = column.Scan(nullptr,
                              ColumnInterface::ScanOptions::ForData(
                                  1, ColumnInterface::TargetType::Int64));
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        num_rows + 10, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 1);
    EXPECT_EQ(batch.size, num_rows - 1);
    EXPECT_EQ(batch.values.target_type, ColumnInterface::TargetType::Int64);
    const auto* values = batch.values.data_as<int64_t>();
    for (int64_t i = 0; i < batch.size; ++i) {
        EXPECT_EQ(values[i], GetVirtualPK(segment_id, i + 1));
    }
    EXPECT_FALSE(cursor->Next(
        1024, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
}

TEST_F(VirtualPKChunkedColumnTest,
       ScanAndTakeGenerateRequestedRowsWithoutChunkAccess) {
    constexpr int64_t segment_id = 200;
    constexpr int64_t num_rows = 20;
    TrackingVirtualPKChunkedColumn column(segment_id, num_rows);

    const int64_t* no_offsets = nullptr;
    auto empty_take =
        column.Take(nullptr,
                    ColumnInterface::TakeOptions{
                        ColumnInterface::OffsetView::From(no_offsets, 0),
                        ColumnInterface::TargetType::Int64});
    ASSERT_NE(empty_take, nullptr);
    EXPECT_EQ(empty_take->Size(), 0);
    EXPECT_TRUE(empty_take->IsOwned());
    auto empty_owned = empty_take->GetOwn();
    EXPECT_EQ(empty_owned.size, 0);
    EXPECT_NE(empty_owned.owner, nullptr);

    const std::vector<int64_t> offsets{7, 1, 7, 19};
    auto take = column.Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(
                offsets.data(), static_cast<int64_t>(offsets.size())),
            ColumnInterface::TargetType::Int64});
    ASSERT_NE(take, nullptr);
    ASSERT_EQ(take->Size(), static_cast<int64_t>(offsets.size()));
    EXPECT_TRUE(take->IsOwned());
    for (int64_t i = 0; i < take->Size(); ++i) {
        EXPECT_TRUE(take->IsValid(i));
        const auto item = take->Get<int64_t>(i);
        ASSERT_TRUE(item.value.has_value());
        EXPECT_EQ(*item.value, GetVirtualPK(segment_id, offsets[i]));
    }
    auto owned = take->GetOwn();
    ASSERT_EQ(owned.size, static_cast<int64_t>(offsets.size()));
    const auto* owned_values = owned.values.data_as<int64_t>();
    for (int64_t i = 0; i < owned.size; ++i) {
        EXPECT_EQ(owned_values[i], GetVirtualPK(segment_id, offsets[i]));
    }

    auto cursor = column.Scan(nullptr,
                              ColumnInterface::ScanOptions::ForData(
                                  3, ColumnInterface::TargetType::Int64));
    ASSERT_NE(cursor, nullptr);
    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        5, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    ASSERT_EQ(batch.row_id_start, 3);
    ASSERT_EQ(batch.size, 5);
    ASSERT_FALSE(batch.validity);
    const auto* values = batch.values.data_as<int64_t>();
    for (int64_t i = 0; i < batch.size; ++i) {
        EXPECT_EQ(values[i], GetVirtualPK(segment_id, 3 + i));
    }

    EXPECT_THROW(
        cursor->Next(2, ColumnInterface::ScanReadMode::ValidityOnly, &batch),
        std::exception);

    EXPECT_EQ(column.get_chunk_calls, 0);
}

TEST_F(VirtualPKChunkedColumnTest,
       ScanAndTakeApplyFilterWithoutExposingPhysicalCells) {
    constexpr int64_t segment_id = 200;
    constexpr int64_t num_rows = 20;
    VirtualPKChunkedColumn column(segment_id, num_rows);
    std::vector<int64_t> visited_cells;
    auto filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [&](int64_t cell_id) {
            visited_cells.emplace_back(cell_id);
            return true;
        });

    auto scan_options = ColumnInterface::ScanOptions::ForData(
        2, ColumnInterface::TargetType::Int64);
    scan_options.filter = filter;
    auto cursor = column.Scan(nullptr, scan_options);
    ASSERT_NE(cursor, nullptr);
    EXPECT_TRUE(visited_cells.empty());
    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        3, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.row_id_start, 2);
    EXPECT_EQ(batch.size, 3);
    EXPECT_TRUE(batch.data_skipped);
    EXPECT_TRUE(batch.values.empty());

    const int64_t* no_offsets = nullptr;
    auto empty_take =
        column.Take(nullptr,
                    ColumnInterface::TakeOptions{
                        ColumnInterface::OffsetView::From(no_offsets, 0),
                        ColumnInterface::TargetType::Int64,
                        filter});
    ASSERT_NE(empty_take, nullptr);
    EXPECT_EQ(empty_take->Size(), 0);
    EXPECT_EQ(visited_cells, (std::vector<int64_t>{0}));

    const std::vector<int64_t> offsets{7, 1, 7};
    auto take = column.Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(
                offsets.data(), static_cast<int64_t>(offsets.size())),
            ColumnInterface::TargetType::Int64,
            filter});
    ASSERT_NE(take, nullptr);
    ASSERT_EQ(take->Size(), static_cast<int64_t>(offsets.size()));
    for (int64_t i = 0; i < take->Size(); ++i) {
        EXPECT_TRUE(take->IsValid(i));
        const auto item = take->Get<int64_t>(i);
        EXPECT_TRUE(item.data_skipped);
        EXPECT_FALSE(item.value.has_value());
    }
    const auto owned = take->GetOwn();
    EXPECT_TRUE(owned.values.empty());
    ASSERT_TRUE(owned.data_skipped);
    for (int64_t i = 0; i < owned.size; ++i) {
        EXPECT_TRUE(owned.data_skipped[i]);
    }
    EXPECT_EQ(visited_cells, (std::vector<int64_t>{0, 0}));
}

TEST_F(VirtualPKChunkedColumnTest,
       NoneTargetCanOpenUniformValidityCursorButCannotReadData) {
    VirtualPKChunkedColumn column(/*segment_id=*/200, /*num_rows=*/5);
    auto cursor = column.Scan(nullptr,
                              ColumnInterface::ScanOptions::ForData(
                                  0, ColumnInterface::TargetType::None));
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch batch;
    EXPECT_THROW(
        cursor->Next(1, ColumnInterface::ScanReadMode::DataAndValidity, &batch),
        std::exception);
    EXPECT_THROW(
        cursor->Next(1, ColumnInterface::ScanReadMode::ValidityOnly, &batch),
        std::exception);
}

TEST_F(VirtualPKChunkedColumnTest, UnsupportedRowIdScanReturnsNoCursor) {
    VirtualPKChunkedColumn column(/*segment_id=*/200, /*num_rows=*/5);
    ColumnInterface::ScanOptions options;
    options.output = ColumnInterface::ScanOutput::RowIds;
    options.predicate = ColumnInterface::ScanPredicate::Unary;
    EXPECT_EQ(column.Scan(nullptr, options), nullptr);
}

TEST_F(VirtualPKChunkedColumnTest, ValidityOnlyTakeDoesNotMaterializeKeys) {
    VirtualPKChunkedColumn column(/*segment_id=*/200, /*num_rows=*/5);
    const int64_t offsets[] = {4, 0, 4};
    auto result =
        column.Take(nullptr, TakeOptions{OffsetView::From(offsets, 3)});
    ASSERT_NE(result, nullptr);
    for (int i = 0; i < 3; ++i) {
        EXPECT_TRUE(result->IsValid(i));
    }
    EXPECT_THROW(result->Get<int64_t>(0), std::exception);
    const auto owned = result->GetOwn();
    EXPECT_TRUE(owned.values.empty());
    EXPECT_FALSE(owned.validity);
    EXPECT_EQ(owned.size, 3);
}

TEST_F(VirtualPKChunkedColumnTest, BulkValueAt) {
    int64_t segment_id = 300;
    int64_t num_rows = 50;

    VirtualPKChunkedColumn column(segment_id, num_rows);

    std::vector<int64_t> offsets = {0, 10, 20, 30, 40};
    std::vector<int64_t> collected_values;
    std::vector<size_t> collected_indices;

    column.BulkValueAt(
        nullptr,
        [&](const char* data, size_t idx) {
            int64_t value = *reinterpret_cast<const int64_t*>(data);
            collected_values.push_back(value);
            collected_indices.push_back(idx);
        },
        offsets.data(),
        offsets.size());

    ASSERT_EQ(collected_values.size(), offsets.size());
    for (size_t i = 0; i < offsets.size(); i++) {
        int64_t expected = GetVirtualPK(segment_id, offsets[i]);
        ASSERT_EQ(collected_values[i], expected);
        ASSERT_EQ(collected_indices[i], i);
    }
}

TEST_F(VirtualPKChunkedColumnTest, IsValid) {
    int64_t segment_id = 100;
    int64_t num_rows = 50;

    VirtualPKChunkedColumn column(segment_id, num_rows);

    // Valid offsets
    ASSERT_TRUE(column.IsValid(nullptr, 0));
    ASSERT_TRUE(column.IsValid(nullptr, 25));
    ASSERT_TRUE(column.IsValid(nullptr, 49));

    // Invalid offsets
    ASSERT_FALSE(column.IsValid(nullptr, 50));
    ASSERT_FALSE(column.IsValid(nullptr, 100));
}

TEST_F(VirtualPKChunkedColumnTest, BulkIsValid) {
    int64_t segment_id = 100;
    int64_t num_rows = 50;

    VirtualPKChunkedColumn column(segment_id, num_rows);

    // Test with offsets
    std::vector<int64_t> offsets = {0, 10, 20};
    int count = 0;
    column.BulkIsValid(
        nullptr,
        [&](bool valid, size_t idx) {
            ASSERT_TRUE(valid);
            count++;
        },
        offsets.data(),
        offsets.size());
    ASSERT_EQ(count, offsets.size());

    // Test without offsets (nullptr)
    count = 0;
    column.BulkIsValid(
        nullptr,
        [&](bool valid, size_t idx) {
            ASSERT_TRUE(valid);
            count++;
        },
        nullptr,
        0);
    ASSERT_EQ(count, num_rows);
}

TEST_F(VirtualPKChunkedColumnTest, GetChunkIDByOffset) {
    int64_t segment_id = 100;
    int64_t num_rows = 100;

    VirtualPKChunkedColumn column(segment_id, num_rows);

    // All offsets should map to chunk 0
    auto [chunk_id, offset_in_chunk] = column.GetChunkIDByOffset(0);
    ASSERT_EQ(chunk_id, 0);
    ASSERT_EQ(offset_in_chunk, 0);

    auto [chunk_id2, offset_in_chunk2] = column.GetChunkIDByOffset(50);
    ASSERT_EQ(chunk_id2, 0);
    ASSERT_EQ(offset_in_chunk2, 50);
}

TEST_F(VirtualPKChunkedColumnTest, GetChunkIDsByOffsets) {
    int64_t segment_id = 100;
    int64_t num_rows = 100;

    VirtualPKChunkedColumn column(segment_id, num_rows);

    std::vector<int64_t> offsets = {0, 25, 50, 75, 99};
    auto [cids, offsets_in_chunk] =
        column.GetChunkIDsByOffsets(offsets.data(), offsets.size());

    ASSERT_EQ(cids.size(), offsets.size());
    ASSERT_EQ(offsets_in_chunk.size(), offsets.size());

    for (size_t i = 0; i < offsets.size(); i++) {
        ASSERT_EQ(cids[i], 0);  // All in chunk 0
        ASSERT_EQ(offsets_in_chunk[i], offsets[i]);
    }
}

TEST_F(VirtualPKChunkedColumnTest, GetNumRowsUntilChunk) {
    int64_t segment_id = 100;
    int64_t num_rows = 100;

    VirtualPKChunkedColumn column(segment_id, num_rows);

    ASSERT_EQ(column.GetNumRowsUntilChunk(0), 0);
    ASSERT_EQ(column.GetNumRowsUntilChunk(1), num_rows);

    const auto& all_nums = column.GetNumRowsUntilChunk();
    ASSERT_EQ(all_nums.size(), 2);
    ASSERT_EQ(all_nums[0], 0);
    ASSERT_EQ(all_nums[1], num_rows);
}

TEST_F(VirtualPKChunkedColumnTest, SupportedOperations) {
    int64_t segment_id = 100;
    int64_t num_rows = 50;

    VirtualPKChunkedColumn column(segment_id, num_rows);

    // Chunk-backed access remains available for legacy Chunk consumers.
    EXPECT_NO_THROW(column.DataOfChunk(nullptr, 0));
    EXPECT_NO_THROW(column.Span(nullptr, 0));
    EXPECT_NO_THROW(column.GetChunk(nullptr, 0));
    EXPECT_NO_THROW(column.GetAllChunks(nullptr));

    // Verify DataOfChunk returns valid data
    auto data = column.DataOfChunk(nullptr, 0);
    auto pks = reinterpret_cast<const int64_t*>(data.get());
    ASSERT_NE(pks, nullptr);
    ASSERT_EQ(pks[0], GetVirtualPK(GetTruncatedSegmentID(segment_id), 0));

    auto chunks = column.GetAllChunks(nullptr);
    ASSERT_EQ(chunks.size(), 1);
    ASSERT_EQ(chunks[0].get()->RowNums(), num_rows);
}

TEST_F(VirtualPKChunkedColumnTest, MaterializedChunkKeepsVirtualPkBufferAlive) {
    constexpr int64_t segment_id = 100;
    constexpr int64_t num_rows = 50;
    auto pinned_chunk = [=]() {
        auto column =
            std::make_shared<VirtualPKChunkedColumn>(segment_id, num_rows);
        return column->GetChunk(nullptr, 0);
    }();

    ASSERT_NE(pinned_chunk.get(), nullptr);
    for (int64_t i = 0; i < num_rows; ++i) {
        EXPECT_EQ(
            *reinterpret_cast<const int64_t*>(pinned_chunk.get()->ValueAt(i)),
            GetVirtualPK(segment_id, i));
    }
}

TEST_F(VirtualPKChunkedColumnTest, UnsupportedOperations) {
    int64_t segment_id = 100;
    int64_t num_rows = 50;

    VirtualPKChunkedColumn column(segment_id, num_rows);

    EXPECT_THROW(column.StringViews(nullptr, 0, std::nullopt), std::exception);
    EXPECT_THROW(column.ArrayViews(nullptr, 0, std::nullopt), std::exception);
}

TEST_F(VirtualPKChunkedColumnTest, LargeSegmentID) {
    // Test with segment ID that has upper bits set (real Milvus TSO IDs)
    int64_t segment_id = 0x100000001;  // 33-bit value
    int64_t num_rows = 10;

    VirtualPKChunkedColumn column(segment_id, num_rows);

    // Truncated segment ID should only have lower 32 bits
    ASSERT_EQ(column.GetTruncatedSegmentID(), 1);

    // Virtual PKs should use truncated segment ID
    int64_t pk = column.GetVirtualPKAt(5);
    ASSERT_EQ(ExtractSegmentIDFromVirtualPK(pk), 1);
    ASSERT_EQ(ExtractOffsetFromVirtualPK(pk), 5);
}
