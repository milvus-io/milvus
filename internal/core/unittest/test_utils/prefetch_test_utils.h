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

#pragma once

#include <folly/system/ThreadName.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "mmap/ChunkedColumnInterface.h"

namespace milvus {

// Records the prefetch requests that reach a column on a driver prefetch
// worker (thread name prefix MILVUS_PREFETCH). Query execution reads the same
// cells on its own thread, so these requests are what driver prefetch adds.
// Every virtual call, including the prefetch itself, is forwarded to the
// column. The valid-row mappings of ChunkedColumnInterface are state of the
// object, not virtual calls, so only non-nullable columns are supported.
class PrefetchWorkerRecordingColumn : public ChunkedColumnInterface {
 public:
    explicit PrefetchWorkerRecordingColumn(
        std::shared_ptr<ChunkedColumnInterface> column)
        : column_(std::move(column)) {
        AssertInfo(!column_->IsNullable(),
                   "PrefetchWorkerRecordingColumn supports only non-nullable "
                   "columns");
    }

    void
    PrefetchChunks(milvus::OpContext* op_ctx,
                   const std::vector<int64_t>& chunk_ids) const override {
        Record(chunk_ids);
        column_->PrefetchChunks(op_ctx, chunk_ids);
    }

    int64_t
    WorkerRequests() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return worker_requests_;
    }

    std::set<int64_t>
    WorkerChunkIds() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return worker_chunk_ids_;
    }

    void
    Prepare(milvus::OpContext* op_ctx) const override {
        column_->Prepare(op_ctx);
    }

    bool
    IsInMultiFieldColumnGroup() const override {
        return column_->IsInMultiFieldColumnGroup();
    }

    void
    ManualEvictCache() const override {
        column_->ManualEvictCache();
    }

    void
    CancelWarmup() override {
        column_->CancelWarmup();
    }

    PinWrapper<const char*>
    DataOfChunk(milvus::OpContext* op_ctx, int chunk_id) const override {
        return column_->DataOfChunk(op_ctx, chunk_id);
    }

    bool
    IsValid(milvus::OpContext* op_ctx, size_t offset) const override {
        return column_->IsValid(op_ctx, offset);
    }

    void
    BulkIsValid(milvus::OpContext* ctx,
                std::function<void(bool, size_t)> fn,
                const int64_t* offsets,
                int64_t count) const override {
        column_->BulkIsValid(ctx, std::move(fn), offsets, count);
    }

    bool
    IsNullable() const override {
        return column_->IsNullable();
    }

    size_t
    NumRows() const override {
        return column_->NumRows();
    }

    int64_t
    num_chunks() const override {
        return column_->num_chunks();
    }

    size_t
    DataByteSize() const override {
        return column_->DataByteSize();
    }

    int64_t
    chunk_row_nums(int64_t chunk_id) const override {
        return column_->chunk_row_nums(chunk_id);
    }

    PinWrapper<SpanBase>
    Span(milvus::OpContext* op_ctx, int64_t chunk_id) const override {
        return column_->Span(op_ctx, chunk_id);
    }

    bool
    CellsLoaded(const int64_t* offsets, int64_t count) const override {
        return column_->CellsLoaded(offsets, count);
    }

    PinWrapper<std::pair<std::vector<std::string_view>, ValidityView>>
    StringViews(milvus::OpContext* op_ctx,
                int64_t chunk_id,
                std::optional<std::pair<int64_t, int64_t>> offset_len =
                    std::nullopt) const override {
        return column_->StringViews(op_ctx, chunk_id, offset_len);
    }

    PinWrapper<std::pair<std::vector<ArrayView>, ValidityView>>
    ArrayViews(
        milvus::OpContext* op_ctx,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> offset_len) const override {
        return column_->ArrayViews(op_ctx, chunk_id, offset_len);
    }

    PinWrapper<std::pair<std::vector<ArrayValueView>, ValidityView>>
    ArrayValueViews(
        milvus::OpContext* op_ctx,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> offset_len) const override {
        return column_->ArrayValueViews(op_ctx, chunk_id, offset_len);
    }

    PinWrapper<std::pair<std::vector<VectorArrayView>, ValidityView>>
    VectorArrayViews(
        milvus::OpContext* op_ctx,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> offset_len) const override {
        return column_->VectorArrayViews(op_ctx, chunk_id, offset_len);
    }

    PinWrapper<const size_t*>
    VectorArrayOffsets(milvus::OpContext* op_ctx,
                       int64_t chunk_id) const override {
        return column_->VectorArrayOffsets(op_ctx, chunk_id);
    }

    PinWrapper<std::pair<std::vector<std::string_view>, FixedVector<bool>>>
    StringViewsByOffsets(milvus::OpContext* op_ctx,
                         int64_t chunk_id,
                         const FixedVector<int32_t>& offsets) const override {
        return column_->StringViewsByOffsets(op_ctx, chunk_id, offsets);
    }

    PinWrapper<std::pair<std::vector<ArrayView>, FixedVector<bool>>>
    ArrayViewsByOffsets(milvus::OpContext* op_ctx,
                        int64_t chunk_id,
                        const FixedVector<int32_t>& offsets) const override {
        return column_->ArrayViewsByOffsets(op_ctx, chunk_id, offsets);
    }

    PinWrapper<std::pair<std::vector<ArrayValueView>, FixedVector<bool>>>
    ArrayValueViewsByOffsets(
        milvus::OpContext* op_ctx,
        int64_t chunk_id,
        const FixedVector<int32_t>& offsets) const override {
        return column_->ArrayValueViewsByOffsets(op_ctx, chunk_id, offsets);
    }

    std::pair<size_t, size_t>
    GetChunkIDByOffset(int64_t offset) const override {
        return column_->GetChunkIDByOffset(offset);
    }

    std::pair<std::vector<milvus::cachinglayer::cid_t>, std::vector<int64_t>>
    GetChunkIDsByOffsets(const int64_t* offsets, int64_t count) const override {
        return column_->GetChunkIDsByOffsets(offsets, count);
    }

    PinWrapper<Chunk*>
    GetChunk(milvus::OpContext* op_ctx, int64_t chunk_id) const override {
        return column_->GetChunk(op_ctx, chunk_id);
    }

    std::vector<PinWrapper<Chunk*>>
    GetAllChunks(milvus::OpContext* op_ctx) const override {
        return column_->GetAllChunks(op_ctx);
    }

    void
    ApplyValidDataInChunk(milvus::OpContext* op_ctx,
                          int64_t chunk_id,
                          int64_t offset,
                          int64_t size,
                          TargetBitmapView valid_result) const override {
        column_->ApplyValidDataInChunk(
            op_ctx, chunk_id, offset, size, valid_result);
    }

    int64_t
    GetNumRowsUntilChunk(int64_t chunk_id) const override {
        return column_->GetNumRowsUntilChunk(chunk_id);
    }

    const std::vector<int64_t>&
    GetNumRowsUntilChunk() const override {
        return column_->GetNumRowsUntilChunk();
    }

    void
    BulkValueAt(milvus::OpContext* op_ctx,
                std::function<void(const char*, size_t)> fn,
                const int64_t* offsets,
                int64_t count) override {
        column_->BulkValueAt(op_ctx, std::move(fn), offsets, count);
    }

    void
    BulkPrimitiveValueAt(milvus::OpContext* op_ctx,
                         void* dst,
                         const int64_t* offsets,
                         int64_t count,
                         bool small_int_raw_type = false) override {
        column_->BulkPrimitiveValueAt(
            op_ctx, dst, offsets, count, small_int_raw_type);
    }

    void
    BulkVectorValueAt(milvus::OpContext* op_ctx,
                      void* dst,
                      const int64_t* offsets,
                      int64_t element_sizeof,
                      int64_t count) override {
        column_->BulkVectorValueAt(op_ctx, dst, offsets, element_sizeof, count);
    }

    void
    BulkRawStringAt(milvus::OpContext* op_ctx,
                    std::function<void(std::string_view, size_t, bool)> fn,
                    const int64_t* offsets = nullptr,
                    int64_t count = 0) const override {
        column_->BulkRawStringAt(op_ctx, std::move(fn), offsets, count);
    }

    void
    BulkRawJsonAt(milvus::OpContext* op_ctx,
                  std::function<void(Json, size_t, bool)> fn,
                  const int64_t* offsets,
                  int64_t count) const override {
        column_->BulkRawJsonAt(op_ctx, std::move(fn), offsets, count);
    }

    void
    BulkRawBsonAt(milvus::OpContext* op_ctx,
                  std::function<void(BsonView, uint32_t, uint32_t)> fn,
                  const uint32_t* row_offsets,
                  const uint32_t* value_offsets,
                  int64_t count) const override {
        column_->BulkRawBsonAt(
            op_ctx, std::move(fn), row_offsets, value_offsets, count);
    }

    void
    BulkArrayAt(milvus::OpContext* op_ctx,
                std::function<void(const ArrayView&, size_t)> fn,
                const int64_t* offsets,
                int64_t count) const override {
        column_->BulkArrayAt(op_ctx, std::move(fn), offsets, count);
    }

    void
    BulkArrayValueAt(milvus::OpContext* op_ctx,
                     std::function<void(ScalarFieldProto&&, size_t)> fn,
                     const int64_t* offsets,
                     int64_t count) const override {
        column_->BulkArrayValueAt(op_ctx, std::move(fn), offsets, count);
    }

    void
    BulkVectorArrayAt(milvus::OpContext* op_ctx,
                      std::function<void(VectorFieldProto&&, size_t)> fn,
                      const int64_t* offsets,
                      int64_t count) const override {
        column_->BulkVectorArrayAt(op_ctx, std::move(fn), offsets, count);
    }

 private:
    void
    Record(const std::vector<int64_t>& chunk_ids) const {
        auto name = folly::getCurrentThreadName();
        if (!name.has_value() || name->rfind("MILVUS_PREFETCH", 0) != 0) {
            return;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        ++worker_requests_;
        worker_chunk_ids_.insert(chunk_ids.begin(), chunk_ids.end());
    }

    std::shared_ptr<ChunkedColumnInterface> column_;
    mutable std::mutex mutex_;
    mutable int64_t worker_requests_{0};
    mutable std::set<int64_t> worker_chunk_ids_;
};

}  // namespace milvus
