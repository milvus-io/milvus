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

#include <functional>
#include <optional>
#include <span>
#include <variant>

#include "mmap/ChunkedColumnScanCommon.h"

namespace milvus {

struct OpContext;

// Query columns use segment row offsets; physical layout and pins belong to the backend.
class ColumnInterface {
 public:
    using TargetType = milvus::TargetType;
    using ValueView = milvus::ValueView;
    using ScanBatch = milvus::ScanBatch;
    using ScanReadMode = milvus::ScanReadMode;
    using ScanCursor = milvus::ScanCursor;
    using ScanPinPolicy = milvus::ScanPinPolicy;
    using ScanOutput = milvus::ScanOutput;
    using ScanPredicate = milvus::ScanPredicate;
    using ScanOptions = milvus::ScanOptions;
    using ScanResult = milvus::ScanResult;
    using OffsetView = milvus::OffsetView;
    using OwnedTakeData = milvus::OwnedTakeData;
    using TakeBatch = milvus::TakeBatch;
    template <typename T>
    using TakeItem = milvus::TakeItem<T>;
    using TakeItemState = milvus::TakeItemState;
    using TakeOptions = milvus::TakeOptions;
    using TakePinPolicy = milvus::TakePinPolicy;
    using TakeResult = milvus::TakeResult;
    using TakeResultPtr = milvus::TakeResultPtr;

    virtual ~ColumnInterface() = default;

    virtual ScanResult
    Scan(milvus::OpContext* op_ctx, const ScanOptions& options) const = 0;

    // Convenience positional access. Backends consume segment offsets without
    // exposing physical Cell/file locations. Results preserve input order and
    // duplicates.
    virtual TakeResultPtr
    Take(milvus::OpContext* op_ctx, TakeOptions options) const = 0;

    struct RowRange {
        int64_t start;
        int64_t count;
    };

    enum class ChunkReadMode {
        // Address the published prefix directly, even for virtual keys.
        Direct,
        // Copy the fixed-width value, then release its Cell pin.
        SingleRow,
        // Reuse a Take within each logical chunk.
        Block,
    };

    // Return the column's preferred read mode for this value type.
    // Reject incompatible targets without loading column data.
    virtual ChunkReadMode
    GetChunkReadMode(TargetType target) const = 0;

    // Return the logical chunk range containing row. Lazy columns may read
    // metadata on first access. Ranges are stable and disjoint, and reads
    // within a range must preserve earlier borrowed views from the same Take.
    virtual RowRange
    GetChunkRowRange(OpContext*, int64_t row) const {
        return {row, 1};
    }

    using ArrayLengthRows = std::variant<RowRange, OffsetView>;
    // Lengths of the input rows [out_pos, out_pos + size). NULL elements count
    // towards their containing array's length. An empty validity means every
    // row is valid; the length of a NULL row is unspecified. The column owns
    // both buffers, which are valid only during the consumer call.
    struct ArrayLengthBatch {
        int64_t out_pos;
        int64_t size;
        const int64_t* lengths;
        ValidityView validity;
    };
    // Synchronous, input-ordered, bounded batches that cover the input once.
    using ArrayLengthConsumer = std::function<void(const ArrayLengthBatch&)>;
    virtual void
    ReadArrayLengths(OpContext*,
                     const ArrayLengthRows&,
                     const ArrayLengthConsumer&) const {
        ThrowInfo(ErrorCode::Unsupported,
                  "column does not support ARRAY lengths");
    }

    // Resolve lazy metadata with the caller's context, without pinning data.
    virtual void
    Prepare(milvus::OpContext* op_ctx) const {
    }

    // Optional eager warmup, from this segment row to the end of the column.
    virtual void
    PrefetchFrom(OpContext*,
                 int64_t start,
                 const detail::ColumnFilterPtr&) const {
    }

    // True means preloaded statistics rule out all matches. Callers that
    // distinguish NULL from FALSE still need row validity.
    // Missing statistics or an empty column are not proof of exclusion.
    virtual bool
    CanSkipAll(OpContext*, const detail::ColumnFilterPtr&) const {
        return false;
    }

    // Check if this column is part of a multi-field column group.
    // Used to guard DropFieldData from breaking shared storage.
    virtual bool
    IsInMultiFieldColumnGroup() const {
        return false;
    }

    virtual bool
    SupportsScanPushdown(const ScanOptions&) const {
        return false;
    }

    // Default implementation does nothing.
    virtual void
    ManualEvictCache() const {
    }

    // Cancel any pending async warmup for this column's cache slot.
    // Default implementation does nothing.
    virtual void
    CancelWarmup() {
    }

    // Check if the column can contain null values
    virtual bool
    IsNullable() const = 0;

    // Get total number of rows in the column
    virtual size_t
    NumRows() const = 0;

    // A partially indexed field can retain only a suffix in raw storage.
    virtual bool
    CoversRowPrefix(OpContext* ctx, size_t rows) const = 0;

    virtual bool
    CellsLoaded(const int64_t* offsets, int64_t count) const = 0;
};

}  // namespace milvus
