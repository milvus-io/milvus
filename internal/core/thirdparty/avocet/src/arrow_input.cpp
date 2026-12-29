// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "arrow_input.h"

#include <arrow/array.h>
#include <arrow/util/bitmap_ops.h>
#include <arrow/util/utf8.h>
#include <algorithm>

#include "avocet/cancellation.h"
#include "common/EasyAssert.h"

namespace avocet::internal {
namespace {

void
CheckArrowInput(const arrow::Status& status) {
    if (!status.ok())
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Invalid Avocet Arrow input: " + status.ToString());
}

}  // namespace

void
CheckCpuBuffers(const arrow::ArrayData& data) {
    for (const auto& buffer : data.buffers) {
        if (buffer && !buffer->is_cpu())
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Avocet Arrow input must be CPU-accessible");
    }
}

// Arrow's basic validation checks bitmap bounds, but not the stored null count.
void
ValidateNullCount(const arrow::Array& array, milvus::OpContext* context) {
    const auto count = array.data()->null_count.load();
    if (count == arrow::kUnknownNullCount || !array.null_bitmap())
        return;
    int64_t nulls = 0;
    for (int64_t i = 0; i < array.length();) {
        CheckCancelled(context);
        const auto n = std::min<int64_t>(array.length() - i, 1 << 20);
        nulls += n - arrow::internal::CountSetBits(
                         array.null_bitmap_data(), array.offset() + i, n);
        i += n;
    }
    if (nulls != count)
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Invalid Avocet Arrow input: null count disagrees with bitmap");
}

namespace {

// Validate() bounds the two endpoints. Check the intervening offsets before
// slicing a list or reading any variable-length value.
template <typename Array>
void
ValidateOffsets(const Array& values, milvus::OpContext* context) {
    if (values.length() == 0)
        return;
    auto previous = values.value_offset(0);
    const auto last = values.value_offset(values.length());
    if (previous > last)
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Invalid Avocet Arrow input: offsets must be nondecreasing");
    for (int64_t i = 1; i < values.length(); ++i) {
        if ((i & 4095) == 0)
            CheckCancelled(context);
        const auto offset = values.value_offset(i);
        if (offset < previous || offset > last)
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Invalid Avocet Arrow input: offsets must be nondecreasing");
        previous = offset;
    }
}

constexpr size_t kUtf8ChunkBytes = 1 << 20;

// One LargeString can span gigabytes. Split only at UTF-8 code point
// boundaries and leave malformed sequences for Arrow to reject.
bool
ValidUtf8Chunked(std::string_view text, const auto& check_cancelled) {
    constexpr size_t chunk = kUtf8ChunkBytes;
    while (text.size() > chunk) {
        size_t end = chunk;
        while (end > chunk - 3 && (text[end] & 0xc0) == 0x80) --end;
        if (!arrow::util::ValidateUTF8(text.substr(0, end)))
            return false;
        text.remove_prefix(end);
        check_cancelled();
    }
    return arrow::util::ValidateUTF8(text);
}

template <typename Strings>
void
ValidateStrings(const Strings& values, milvus::OpContext* context) {
    ValidateOffsets(values, context);
    arrow::util::InitializeUTF8();
    const auto check_cancelled = [context] { CheckCancelled(context); };
    for (int64_t i = 0; i < values.length(); ++i) {
        check_cancelled();
        if (values.IsValid(i) &&
            !ValidUtf8Chunked(values.GetView(i), check_cancelled))
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Invalid Avocet Arrow input: invalid UTF-8");
    }
}

void
ValidateFlat(const arrow::Array& values, milvus::OpContext* context) {
    if (!context || !context->cancellation_token.canBeCancelled() ||
        values.length() == 0)
        return CheckArrowInput(values.ValidateFull());

    // Keep Arrow's structural checks on the complete array. Only the linear
    // scans need cancellation points.
    CheckArrowInput(values.Validate());
    ValidateNullCount(values, context);
    switch (values.type_id()) {
        case arrow::Type::STRING:
            return ValidateStrings(
                static_cast<const arrow::StringArray&>(values), context);
        case arrow::Type::LARGE_STRING:
            return ValidateStrings(
                static_cast<const arrow::LargeStringArray&>(values), context);
        case arrow::Type::BINARY:
            return ValidateOffsets(
                static_cast<const arrow::BinaryArray&>(values), context);
        case arrow::Type::LARGE_BINARY:
            return ValidateOffsets(
                static_cast<const arrow::LargeBinaryArray&>(values), context);
        default:
            // The remaining supported types are fixed-width numbers and bool.
            return;
    }
}

}  // namespace

bool
MatchesArrowType(arrow::Type::type actual, arrow::Type::type expected) {
    return actual == expected ||
           (expected == arrow::Type::BINARY &&
            actual == arrow::Type::LARGE_BINARY) ||
           (expected == arrow::Type::STRING &&
            actual == arrow::Type::LARGE_STRING);
}

bool
IsValidUtf8(std::span<const std::string_view> terms,
            const milvus::OpContext* context,
            const folly::CancellationToken& token) {
    arrow::util::InitializeUTF8();
    const auto check_cancelled = [&] { CheckCancelled(context, token); };
    // Check between batches of small terms as well as inside large terms.
    // The caller checks cancellation on entry and before dispatch.
    size_t remaining = kUtf8ChunkBytes;
    for (size_t i = 0; i < terms.size(); ++i) {
        const auto term = terms[i];
        if (i && (i % 4096 == 0 || term.size() > remaining)) {
            check_cancelled();
            remaining = kUtf8ChunkBytes;
        }
        if (!ValidUtf8Chunked(term, check_cancelled))
            return false;
        remaining -= std::min(remaining, term.size());
    }
    return true;
}

void
ValidateArrowValues(const arrow::Array& values,
                    arrow::Type::type key_type,
                    milvus::OpContext* context) {
    if (!MatchesArrowType(values.type_id(), key_type))
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Avocet Arrow key type differs from writer key type");
    ValidateFlat(values, context);
}

// Validate offsets before slicing. Unselected values may be invalid or huge.
template <typename List>
    requires(std::same_as<List, arrow::ListArray> ||
             std::same_as<List, arrow::LargeListArray>)
ArrowListSlice
ValidateArrowList(const List& rows, milvus::OpContext* context) {
    CheckArrowInput(rows.Validate());
    ValidateNullCount(rows, context);
    ValidateOffsets(rows, context);
    const int64_t first = rows.length() ? rows.value_offset(0) : 0;
    const int64_t last = rows.length() ? rows.value_offset(rows.length()) : 0;
    const auto& child = rows.values();
    const auto values = first == 0 && last == child->length()
                            ? child
                            : child->Slice(first, last - first);
    return {values, first};
}

template ArrowListSlice
ValidateArrowList(const arrow::ListArray&, milvus::OpContext*);
template ArrowListSlice
ValidateArrowList(const arrow::LargeListArray&, milvus::OpContext*);

}  // namespace avocet::internal
