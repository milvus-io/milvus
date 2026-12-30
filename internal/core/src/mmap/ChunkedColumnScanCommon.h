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

#include <folly/ScopeGuard.h>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/Array.h"
#include "common/ArrayValue.h"
#include "common/EasyAssert.h"
#include "common/Json.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "common/ValidityView.h"
#include "pb/plan.pb.h"

namespace milvus {

namespace detail {
class ColumnFilter;
using ColumnFilterPtr = std::shared_ptr<const ColumnFilter>;
}  // namespace detail

// The exact value representation requested by a Scan/Take caller. A backend
// validates this contract when the operation is opened and may normalize its
// storage representation while producing results. Next()/Get() never
// renegotiate the selected target.
enum class TargetType {
    None,
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    Float,
    Double,
    StringView,
    Json,
    ArrayView,
    ArrayValueView,
    VectorArrayView,
};

namespace detail {

template <typename T>
constexpr TargetType
TargetTypeOfOrNone() {
    using ValueType = std::remove_cv_t<std::remove_reference_t<T>>;
    if constexpr (std::is_same_v<ValueType, bool>) {
        return TargetType::Bool;
    } else if constexpr (std::is_same_v<ValueType, int8_t>) {
        return TargetType::Int8;
    } else if constexpr (std::is_same_v<ValueType, int16_t>) {
        return TargetType::Int16;
    } else if constexpr (std::is_same_v<ValueType, int32_t>) {
        return TargetType::Int32;
    } else if constexpr (std::is_same_v<ValueType, int64_t>) {
        return TargetType::Int64;
    } else if constexpr (std::is_same_v<ValueType, float>) {
        return TargetType::Float;
    } else if constexpr (std::is_same_v<ValueType, double>) {
        return TargetType::Double;
    } else if constexpr (std::is_same_v<ValueType, std::string_view>) {
        return TargetType::StringView;
    } else if constexpr (std::is_same_v<ValueType, Json>) {
        return TargetType::Json;
    } else if constexpr (std::is_same_v<ValueType, ArrayView>) {
        return TargetType::ArrayView;
    } else if constexpr (std::is_same_v<ValueType, ArrayValueView>) {
        return TargetType::ArrayValueView;
    } else if constexpr (std::is_same_v<ValueType, VectorArrayView>) {
        return TargetType::VectorArrayView;
    } else {
        return TargetType::None;
    }
}

}  // namespace detail

template <typename T>
inline constexpr bool HasTargetType =
    detail::TargetTypeOfOrNone<T>() != TargetType::None;

template <typename T>
constexpr TargetType
TargetTypeOf() {
    static_assert(HasTargetType<T>, "unsupported Scan/Take target type");
    return detail::TargetTypeOfOrNone<T>();
}

inline bool
IsFixedWidthTargetType(TargetType target_type) {
    return target_type == TargetType::Bool || target_type == TargetType::Int8 ||
           target_type == TargetType::Int16 ||
           target_type == TargetType::Int32 ||
           target_type == TargetType::Int64 ||
           target_type == TargetType::Float ||
           target_type == TargetType::Double;
}

inline bool
CanReadAsTargetType(DataType data_type, TargetType target_type) {
    switch (data_type) {
        case DataType::BOOL:
            return target_type == TargetType::Bool;
        case DataType::INT8:
            return target_type == TargetType::Int8;
        case DataType::INT16:
            return target_type == TargetType::Int16;
        case DataType::INT32:
            return target_type == TargetType::Int32;
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
            return target_type == TargetType::Int64;
        case DataType::FLOAT:
            return target_type == TargetType::Float;
        case DataType::DOUBLE:
            return target_type == TargetType::Double;
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
        case DataType::GEOMETRY:
            return target_type == TargetType::StringView;
        case DataType::JSON:
            return target_type == TargetType::Json;
        case DataType::ARRAY:
            return target_type == TargetType::ArrayView ||
                   target_type == TargetType::ArrayValueView;
        case DataType::VECTOR_ARRAY:
            return target_type == TargetType::VectorArrayView;
        default:
            return false;
    }
}

enum class OffsetElementType {
    Int32,
    Int64,
    UInt32,
    Range,
};

// Explicit offset arrays are borrowed for the duration of a lazy Take.
// Dense ranges are self-contained, including when a result outlives its caller.
struct OffsetView {
    const void* data = nullptr;
    int64_t size = 0;
    OffsetElementType element_type = OffsetElementType::Int32;
    int64_t first = 0;

    static OffsetView
    Range(int64_t first, int64_t count) {
        AssertInfo(
            first >= 0 && count >= 0 &&
                (count == 0 ||
                 first <= std::numeric_limits<int64_t>::max() - (count - 1)),
            "invalid dense offset range [{}, +{})",
            first,
            count);
        return {nullptr, count, OffsetElementType::Range, first};
    }

    bool
    HasData() const {
        return element_type == OffsetElementType::Range || data != nullptr;
    }

    static OffsetView
    From(const int32_t* offsets, int64_t count) {
        return OffsetView{offsets, count, OffsetElementType::Int32};
    }

    static OffsetView
    From(const int64_t* offsets, int64_t count) {
        return OffsetView{offsets, count, OffsetElementType::Int64};
    }

    static OffsetView
    From(const uint32_t* offsets, int64_t count) {
        return OffsetView{offsets, count, OffsetElementType::UInt32};
    }

    int64_t
    operator[](int64_t index) const {
        AssertInfo(index >= 0 && index < size,
                   "take offset index {} out of range {}",
                   index,
                   size);
        AssertInfo(
            HasData(), "take offsets are null with non-empty size {}", size);
        return AtUnchecked(index);
    }

    int64_t
    AtUnchecked(int64_t index) const {
        return element_type == OffsetElementType::Int32
                   ? static_cast<const int32_t*>(data)[index]
               : element_type == OffsetElementType::Int64
                   ? static_cast<const int64_t*>(data)[index]
               : element_type == OffsetElementType::UInt32
                   ? static_cast<const uint32_t*>(data)[index]
                   : first + index;
    }
};

struct ValueView {
    TargetType target_type = TargetType::None;
    const void* data = nullptr;
    int64_t offset = 0;
    int32_t byte_width = 0;

    bool
    empty() const {
        return target_type == TargetType::None || data == nullptr;
    }

    template <typename T>
    const T*
    data_as() const {
        AssertInfo(target_type == TargetTypeOf<T>() && data != nullptr,
                   "scan value view is empty");
        AssertInfo(byte_width == sizeof(T),
                   "scan value width {} does not match requested type width {}",
                   byte_width,
                   sizeof(T));
        return static_cast<const T*>(data) + offset;
    }
};

struct ScanBatch {
    // Every batch represents the dense row range
    // [row_id_start, row_id_start + size) for data scans. Filter pushdown
    // batches instead carry sparse row_ids.
    ValueView values;
    // Empty means every row in this batch is valid. The view may reference
    // expanded bools or an LSB-first packed bitmap owned by `owner`.
    ValidityView validity;
    // Filter pushdown batches may carry sparse row ids instead of a dense
    // segment range; data scans leave this empty.
    std::vector<int64_t> row_ids;
    std::shared_ptr<void> owner;
    int64_t row_id_start = 0;
    int64_t size = 0;
    // True only when the Column's filter proved that this batch's data is not
    // needed. Validity remains the field's real validity. The cursor splits at
    // filter boundaries, so this state applies to the complete dense batch.
    bool data_skipped = false;
};

struct OwnedTakeData {
    ValueView values;
    ValidityView validity;
    std::shared_ptr<void> owner;
    int64_t size = 0;
    // Empty means no positions were skipped. When present, this view is
    // aligned with the requested offsets; values at true positions are
    // unspecified and must not be evaluated.
    ValidityView data_skipped;
};

// A consecutive slice of the input positions, not a dense segment row range.
// Storage and source pins belong to TakeResult; consume before accessing that
// result again. Masked positions retain their slots but must not be read.
struct TakeBatch {
    ValueView values;
    ValidityView validity;
    ValidityView data_skipped;
    int64_t size = 0;
};

template <typename T>
struct TakeItem {
    std::optional<T> value;
    bool is_valid = true;
    bool data_skipped = false;
};

struct TakeItemState {
    bool is_valid = true;
    bool data_skipped = false;
};

// Ordered positional access over one finite offset set. For CurrentCell or when
// a candidate_mask is supplied, explicit offset arrays must outlive the result; for
// TakePinPolicy::Batch without a candidate_mask, Take() resolves all offsets
// and pins all cells upfront, so the returned TakeResult no longer borrows
// offsets or OpContext after Take() returns. Callers do not manage backend
// Cell lifetimes.
// A candidate mask selects which input positions belong to the request. Size()
// preserves input indexing, but only selected positions may be read, including
// in GetOwn() output. The immutable mask view and its backing storage must also outlive the result.
// Reader-backed results may already contain one dense owned value array. Raw
// CurrentCell results pin only the Cell used by the current borrowed access;
// a view remains valid until switching Cells, GetOwn(), or result destruction.
// Batch results retain all requested pins until result destruction, including
// across GetOwn(). Raw CurrentCell borrowed access and GetOwn() must complete
// while the OpContext passed to Take() remains alive. TakeResult is not
// thread-safe.
// TODO(local-format): Phase 2 will guarantee borrowed values until result
// destruction on every backend. Reconcile CurrentCell invalidation before
// promising that lifetime; escaping values require GetOwn and its retained owner.
class TakeResult {
 public:
    virtual ~TakeResult() = default;

    // Bulk access is guaranteed for View targets accepted by Take: StringView,
    // Json, ArrayView, ArrayValueView and VectorArrayView. For other targets,
    // prefer Get/Access or IsValid. Use NextBatch only if GetOwn() has produced
    // contiguous data and the backend supports batching that target.
    // Borrowed Raw views cover one Cell run (CurrentCell) or the full request
    // (Batch). Dense results may return the remainder at once. EOF clears the
    // batch and returns false.
    // Do not interleave Get/IsValid/GetOwn while consuming a borrowed batch.
    // GetOwn always covers the entire request, independent of this traversal.
    virtual bool
    NextBatch(TakeBatch* batch) {
        ThrowInfo(ErrorCode::NotImplemented,
                  "batched View access is unavailable for take target {}",
                  static_cast<int>(GetTargetType()));
    }

    // A non-owning type-checked view over this result for a bounded caller
    // loop. It must not outlive the TakeResult. Access() validates the stable
    // result contract once; operator[] deliberately does not repeat bounds or
    // type checks for every item.
    template <typename T>
    class TypedAccessor {
     public:
        int64_t
        Size() const {
            return size_;
        }

        TakeItem<T>
        operator[](int64_t index) const {
            return result_->template GetUnchecked<T>(index);
        }

        // A copied scalar does not need to retain a CurrentCell pin. Batch
        // pins and owned buffers remain tied to their normal owners.
        TakeItem<T>
        GetTransient(int64_t index) const
            requires std::is_arithmetic_v<T>
        {
            AssertInfo(index >= 0 && index < size_,
                       "take result index {} out of range {}",
                       index,
                       size_);
            auto release =
                folly::makeGuard([this] { result_->ResetBorrowedPin(); });
            return (*this)[index];
        }

     private:
        friend class TakeResult;

        TypedAccessor(const TakeResult* result, int64_t size)
            : result_(result), size_(size) {
        }

        const TakeResult* result_;
        int64_t size_;
    };

    virtual int64_t
    Size() const = 0;

    virtual TargetType
    GetTargetType() const = 0;

    virtual DataType
    GetDataType() const = 0;

    // Validity-only access. It may pin the physical source because nullable
    // validity is colocated with data, but it must not construct/decode data or
    // evaluate the optional data filter.
    bool
    IsValid(int64_t index) const {
        CheckIndex(index);
        return PrepareItem(index, /*read_data=*/false).is_valid;
    }

    // True when GetOwn() can return the existing dense result without
    // materializing Raw payload.
    virtual bool
    IsOwned() const = 0;

    // Return an ordered dense value collection whose lifetime is independent
    // of Raw Cell pins. Vortex results normally return their existing decoded
    // owner; Raw results materialize and cache this representation lazily.
    virtual OwnedTakeData
    GetOwn() const = 0;

    template <typename T>
    TypedAccessor<T>
    Access() const {
        const auto size = Size();
        AssertInfo(size >= 0, "take result has invalid size {}", size);
        const auto target_type = GetTargetType();
        AssertInfo(target_type == TargetTypeOf<T>(),
                   "take result target {} does not match requested target {}",
                   static_cast<int>(target_type),
                   static_cast<int>(TargetTypeOf<T>()));
        const auto data_type = GetDataType();
        AssertInfo(CanReadAsTargetType(data_type, target_type),
                   "take result type {} does not match requested target {}",
                   data_type,
                   static_cast<int>(target_type));
        return TypedAccessor<T>(this, size);
    }

    template <typename T>
    TakeItem<T>
    Get(int64_t index) const {
        auto accessor = Access<T>();
        AssertInfo(index >= 0 && index < accessor.Size(),
                   "take result index {} out of range {}",
                   index,
                   accessor.Size());
        return accessor[index];
    }

 protected:
    virtual void
    ResetBorrowedPin() const noexcept {
    }

    template <typename T>
    TakeItem<T>
    GetUnchecked(int64_t index) const {
        TakeItemState state;
        TakeItem<T> item;
        const auto set_value = [&](auto&& value) {
            if (state.is_valid && !state.data_skipped) {
                if constexpr (std::is_pointer_v<
                                  std::remove_reference_t<decltype(value)>>) {
                    // Raw fixed-width values may follow an unaligned validity bitmap.
                    std::memcpy(&item.value.emplace(), value, sizeof(T));
                } else {
                    item.value.emplace(std::forward<decltype(value)>(value));
                }
            }
        };
        if constexpr (std::is_same_v<T, std::string_view>) {
            set_value(StringViewAt(index, state));
        } else if constexpr (std::is_same_v<T, Json>) {
            set_value(JsonViewAt(index, state));
        } else if constexpr (std::is_same_v<T, ArrayView>) {
            set_value(ArrayAt(index, state));
        } else if constexpr (std::is_same_v<T, ArrayValueView>) {
            set_value(ArrayValueAt(index, state));
        } else if constexpr (std::is_same_v<T, VectorArrayView>) {
            set_value(VectorArrayAt(index, state));
        } else {
            set_value(FixedValueAt(index, state));
        }
        item.is_valid = state.is_valid;
        item.data_skipped = state.data_skipped;
        return item;
    }

    bool
    PrepareValue(int64_t index, TakeItemState& state) const {
        state = PrepareItem(index, /*read_data=*/true);
        return state.is_valid && !state.data_skipped;
    }

    void
    CheckIndex(int64_t index) const {
        const auto size = Size();
        AssertInfo(index >= 0 && index < size,
                   "take result index {} out of range {}",
                   index,
                   size);
    }

    virtual TakeItemState
    PrepareItem(int64_t index, bool read_data) const = 0;

    // Data reads fill state without accessing null or skipped payloads.
    virtual const void*
    FixedValueAt(int64_t index, TakeItemState& state) const = 0;

    virtual std::string_view
    StringViewAt(int64_t index, TakeItemState& state) const = 0;

    virtual std::string_view
    JsonViewAt(int64_t index, TakeItemState& state) const = 0;

    virtual ArrayView
    ArrayAt(int64_t index, TakeItemState& state) const = 0;

    virtual ArrayValueView
    ArrayValueAt(int64_t, TakeItemState&) const {
        ThrowInfo(ErrorCode::Unsupported,
                  "take result does not contain recursive ARRAY values");
    }

    virtual VectorArrayView
    VectorArrayAt(int64_t, TakeItemState&) const {
        ThrowInfo(ErrorCode::Unsupported,
                  "take result does not contain VECTOR_ARRAY values");
    }
};

enum class TakePinPolicy {
    // Raw reuses the current Cell pin; Vortex pins each file's decode working set.
    CurrentCell,
    // Pin all requested source Cells before reading. Borrowed results retain
    // pins until destruction; owned decoding may release them when complete.
    Batch,
};

struct TakeOptions {
    OffsetView offsets;
    // None requests only field validity: IsValid/GetOwn are available, typed
    // Get is not. Nullable sources still need pins; the data filter is ignored.
    TargetType target_type = TargetType::None;
    // Backend-neutral filter binding. Physical Cell/file planning and skip
    // decisions remain inside the Column implementation.
    detail::ColumnFilterPtr filter;
    // Source pin strategy; owned results are independent of source pins.
    TakePinPolicy pin_policy = TakePinPolicy::CurrentCell;
    // Borrow the executor's candidate selection; excluded positions require
    // neither data nor validity. This is independent of the Cell data filter.
    const TargetBitmapView* candidate_mask = nullptr;
};

enum class ScanReadMode {
    // Return data and, for nullable columns, aligned validity.
    DataAndValidity,
    // For nullable data scans, return aligned validity without constructing
    // or decoding data. Non-nullable columns must reject this mode.
    ValidityOnly,
};

// Borrowed views must be consumed before the next Next()/Seek() or cursor
// destruction. Pin retention does not extend this common data lifetime.
class ScanCursor {
 public:
    virtual ~ScanCursor() = default;

    // The next unread absolute segment position. A cursor is initialized at
    // ScanOptions::start_offset and advances by the source range consumed by
    // Next().
    virtual int64_t
    Position() const = 0;

    // Move the next unread position forward without reading the intervening
    // rows. Seeking backward is not supported; reopen a cursor instead.
    virtual void
    Seek(int64_t position) = 0;

    // Data scans return at most one dense batch beginning exactly at
    // Position(). The returned size may be smaller than length at a Cell,
    // file, reader, or ownership boundary, but must never exceed length.
    // Consume each borrowed batch before the next Next()/Seek() or cursor
    // destruction, regardless of pin policy.
    //
    // Row-id scans consume the complete requested source range in one call and
    // return one sparse payload. They return true even when no row matches;
    // ScanBatch::size is then the row_ids count rather than consumed rows.
    //
    // A zero-length request returns false.
    virtual bool
    Next(int64_t length, ScanReadMode read_mode, ScanBatch* out) = 0;
};

enum class ScanPinPolicy {
    // The returned batch owns the physical Cell pin. Destroying or replacing
    // the batch releases that pin independently of cursor movement.
    ResultOwned,
    // The cursor owns the physical Cell pin. A returned batch is borrowed and
    // must be consumed before the next Next()/Seek() call.
    CursorOwned,
    // The cursor pins every source Cell up front until destruction. This
    // changes source residency, not the borrowed batch lifetime.
    AllCells,
};

enum class ScanOutput {
    RowIds,
    Data,
};

enum class ScanPredicate {
    None,
    Unary,
    BinaryRange,
};

struct ScanOptions {
    ScanOptions() = default;

    ScanOptions(int64_t start_offset,
                TargetType target_type,
                ScanPinPolicy pin_policy = ScanPinPolicy::ResultOwned,
                bool prefetch = false)
        : start_offset(start_offset),
          target_type(target_type),
          pin_policy(pin_policy),
          prefetch(prefetch) {
    }

    static ScanOptions
    ForData(int64_t start_offset,
            TargetType target_type,
            ScanPinPolicy pin_policy = ScanPinPolicy::ResultOwned,
            bool prefetch = false) {
        return ScanOptions(start_offset, target_type, pin_policy, prefetch);
    }

    static ScanOptions
    ForUnary(int64_t start_offset,
             proto::plan::OpType op_type,
             const proto::plan::GenericValue& value,
             ScanPinPolicy pin_policy = ScanPinPolicy::ResultOwned) {
        ScanOptions options(start_offset, TargetType::None, pin_policy);
        options.output = ScanOutput::RowIds;
        options.predicate = ScanPredicate::Unary;
        options.op_type = op_type;
        options.value = value;
        return options;
    }

    static ScanOptions
    ForBinaryRange(int64_t start_offset,
                   const proto::plan::GenericValue& lower_value,
                   bool lower_inclusive,
                   const proto::plan::GenericValue& upper_value,
                   bool upper_inclusive,
                   ScanPinPolicy pin_policy = ScanPinPolicy::ResultOwned) {
        ScanOptions options(start_offset, TargetType::None, pin_policy);
        options.output = ScanOutput::RowIds;
        options.predicate = ScanPredicate::BinaryRange;
        options.lower_value = lower_value;
        options.upper_value = upper_value;
        options.lower_inclusive = lower_inclusive;
        options.upper_inclusive = upper_inclusive;
        return options;
    }

    ScanOutput output = ScanOutput::Data;
    ScanPredicate predicate = ScanPredicate::None;
    int64_t start_offset = 0;
    TargetType target_type = TargetType::None;
    ScanPinPolicy pin_policy = ScanPinPolicy::ResultOwned;
    // Batch-warm all remaining Cells at cursor creation without retaining
    // their pins, matching the legacy multi-chunk inline prefetch. Reads still
    // pin the current Cell one at a time, but cold loads are submitted
    // together so tiered-storage I/O stays parallel.
    bool prefetch = false;
    detail::ColumnFilterPtr filter;
    proto::plan::OpType op_type = proto::plan::OpType::Invalid;
    proto::plan::GenericValue value;
    proto::plan::GenericValue lower_value;
    proto::plan::GenericValue upper_value;
    bool lower_inclusive = false;
    bool upper_inclusive = false;
};

using ScanResult = std::unique_ptr<ScanCursor>;
using TakeResultPtr = std::unique_ptr<TakeResult>;

}  // namespace milvus
