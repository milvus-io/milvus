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

#include <folly/Function.h>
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

    // Request-local random reads of scalar rows as offsets become known.
    // The Column and OpContext outlive this single-threaded getter. A missing
    // value means NULL.
    template <typename T>
    class Getter {
     public:
        using Value = T;
        using Owned = std::
            conditional_t<std::is_same_v<T, std::string_view>, std::string, T>;
        static_assert((std::is_arithmetic_v<T> && HasTargetType<T>) ||
                      std::is_same_v<T, std::string_view> ||
                      std::is_same_v<T, Json>);
        std::optional<T>
        Get(int64_t offset) {
            AssertInfo(access_.index() == 0,
                       "transient getter requires GetOwn");
            return std::get<0>(access_)(offset);
        }
        std::optional<Owned>
        GetOwn(int64_t offset) {
            return access_.index() == 0
                       ? OwnGetterValue<T>(std::get<0>(access_)(offset))
                       : std::get<1>(access_)(offset);
        }

        // Backend construction: a borrowing read (0) or an owning read (1).
        template <size_t I, typename F>
        Getter(std::in_place_index_t<I> mode, F&& read)
            : access_(mode, std::forward<F>(read)) {
        }

     private:
        friend class ColumnInterface;
        Getter() = default;
        using Access =
            std::variant<folly::Function<std::optional<T>(int64_t)>,
                         folly::Function<std::optional<Owned>(int64_t)>>;
        Access access_;
    };

    // Auto lets the column choose what to retain. Transient only allows GetOwn().
    // Cache and Auto support Get(). Borrowed views live until getter destruction.
    enum class GetterPinPolicy { Cache, Transient, Auto };
    // Reject incompatible column/target pairs at open, even if no row is read.
    template <typename T>
    Getter<T>
    OpenGetter(OpContext* ctx,
               GetterPinPolicy policy = GetterPinPolicy::Cache) const {
        Getter<T> getter;
        InitGetter(ctx, policy, &getter);
        return getter;
    }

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

 protected:
    template <typename T>
    static std::optional<typename Getter<T>::Owned>
    OwnGetterValue(std::optional<T> value) {
        if constexpr (std::is_same_v<T, Json>) {
            if (!value) {
                return std::nullopt;
            }
            const std::string_view bytes(*value);
            return Json(simdjson::padded_string(bytes.data(), bytes.size()));
        } else {
            return std::optional<typename Getter<T>::Owned>(std::move(value));
        }
    }

    // Dispatch the target once at open, never on a row read.
    using AnyGetter = std::variant<Getter<bool>*,
                                   Getter<int8_t>*,
                                   Getter<int16_t>*,
                                   Getter<int32_t>*,
                                   Getter<int64_t>*,
                                   Getter<float>*,
                                   Getter<double>*,
                                   Getter<std::string_view>*,
                                   Getter<Json>*>;
    virtual void
    InitGetter(OpContext* ctx,
               GetterPinPolicy policy,
               AnyGetter getter) const = 0;
};

}  // namespace milvus
