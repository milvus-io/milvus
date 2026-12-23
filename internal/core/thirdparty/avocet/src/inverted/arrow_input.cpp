// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "inverted/arrow_input.h"

#include <arrow/array.h>
#include <arrow/util/bitmap_ops.h>
#include <arrow/util/utf8.h>
#include <algorithm>

#include "avocet/cancellation.h"
#include "common/EasyAssert.h"

namespace avocet::inverted {
namespace {

void
CheckArrowInput(const arrow::Status& status) {
    if (!status.ok())
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Invalid Avocet Arrow input: " + status.ToString());
}

// Arrow validation itself may read offsets and validity bits. Check buffer
// metadata first, including the fields of List<Struct<term, position>>.
void
CheckCpuBuffers(const arrow::ArrayData& data, unsigned depth = 0) {
    if (depth > 2 || data.dictionary)
        throw milvus::SegcoreError(milvus::InvalidParameter,
                                   "Unsupported Avocet Arrow input shape");
    for (const auto& buffer : data.buffers) {
        if (buffer && !buffer->is_cpu())
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Avocet Arrow input must be CPU-accessible");
    }
    for (const auto& child : data.child_data) {
        if (!child)
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Missing Avocet Arrow child array");
        CheckCpuBuffers(*child, depth + 1);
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
        internal::CheckCancelled(context);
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

// Validate() bounds the two endpoints. Check the intervening offsets before
// slicing a list or reading any variable-length value.
template <typename Array>
void
ValidateOffsets(const Array& values, milvus::OpContext* context) {
    if (values.length() == 0)
        return;
    auto previous = values.value_offset(0);
    const auto last = values.value_offset(values.length());
    for (int64_t i = 1; i < values.length(); ++i) {
        if ((i & 4095) == 0)
            internal::CheckCancelled(context);
        const auto offset = values.value_offset(i);
        if (offset < previous || offset > last)
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Invalid Avocet Arrow input: offsets must be nondecreasing");
        previous = offset;
    }
}

// One LargeString can span gigabytes. Split only at UTF-8 code point
// boundaries and leave malformed sequences for Arrow to reject.
bool
ValidUtf8(std::string_view text, milvus::OpContext* context) {
    constexpr size_t chunk = 1 << 20;
    while (text.size() > chunk) {
        size_t end = chunk;
        while (end > chunk - 3 && (text[end] & 0xc0) == 0x80) --end;
        if (!arrow::util::ValidateUTF8(text.substr(0, end)))
            return false;
        text.remove_prefix(end);
        internal::CheckCancelled(context);
    }
    return arrow::util::ValidateUTF8(text);
}

template <typename Strings>
void
ValidateStrings(const Strings& values, milvus::OpContext* context) {
    ValidateOffsets(values, context);
    arrow::util::InitializeUTF8();
    for (int64_t i = 0; i < values.length(); ++i) {
        internal::CheckCancelled(context);
        if (values.IsValid(i) && !ValidUtf8(values.GetView(i), context))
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

bool
MatchesKey(arrow::Type::type actual, arrow::Type::type expected) {
    return actual == expected ||
           (expected == arrow::Type::BINARY &&
            actual == arrow::Type::LARGE_BINARY) ||
           (expected == arrow::Type::STRING &&
            actual == arrow::Type::LARGE_STRING);
}

void
ValidateKeys(const arrow::Array& values,
             arrow::Type::type key_type,
             milvus::OpContext* context) {
    if (!MatchesKey(values.type_id(), key_type))
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Avocet Arrow key type differs from writer key type");
    ValidateFlat(values, context);
}

// A List slice retains the complete child. Check buffer bounds and list offsets
// before taking a zero-copy child slice for the expensive validation.
template <typename List>
void
ValidateListRows(const List& rows,
                 arrow::Type::type key_type,
                 bool positions,
                 milvus::OpContext* context) {
    CheckArrowInput(rows.Validate());
    ValidateNullCount(rows, context);
    ValidateOffsets(rows, context);
    const int64_t first = rows.length() ? rows.value_offset(0) : 0;
    const int64_t last = rows.length() ? rows.value_offset(rows.length()) : 0;
    const auto& child = rows.values();
    const auto values = first == 0 && last == child->length()
                            ? child
                            : child->Slice(first, last - first);
    if (!positions) {
        ValidateKeys(*values, key_type, context);
        return;
    }

    if (values->type_id() != arrow::Type::STRUCT)
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Avocet positions require a list of term/position structs");
    const auto& tokens = static_cast<const arrow::StructArray&>(*values);
    const auto& type = static_cast<const arrow::StructType&>(*tokens.type());
    if (type.num_fields() != 2 || type.field(0)->name() != "term" ||
        type.field(1)->name() != "position" ||
        !MatchesKey(type.field(0)->type()->id(), arrow::Type::STRING) ||
        type.field(1)->type()->id() != arrow::Type::UINT32)
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Avocet tokens require term: utf8 and position: uint32");

    ValidateNullCount(tokens, context);
    // StructArray::ValidateFull() recurses into unsliced fields. field() returns
    // the field for the selected range, including the struct's own offset.
    const auto& terms = *tokens.field(0);
    const auto& position_values = *tokens.field(1);
    ValidateFlat(terms, context);
    ValidateFlat(position_values, context);
    internal::CheckCancelled(context);
    if (!tokens.data()->MayHaveNulls() && !terms.data()->MayHaveNulls() &&
        !position_values.data()->MayHaveNulls())
        return;

    for (int64_t row = 0; row < rows.length(); ++row) {
        if ((row & 4095) == 0)
            internal::CheckCancelled(context);
        if (rows.IsNull(row))
            continue;
        const int64_t begin = rows.value_offset(row) - first;
        const int64_t end = rows.value_offset(row + 1) - first;
        for (auto i = begin; i < end; ++i) {
            if ((i & 4095) == 0)
                internal::CheckCancelled(context);
            if (tokens.IsNull(i) || terms.IsNull(i) ||
                position_values.IsNull(i))
                throw milvus::SegcoreError(
                    milvus::InvalidParameter,
                    "Avocet positioned tokens must not contain nulls");
        }
    }
}

}  // namespace

void
ValidateRows(const arrow::Array& rows,
             arrow::Type::type key_type,
             bool positions,
             milvus::OpContext* context) {
    CheckCpuBuffers(*rows.data());
    if (rows.type_id() == arrow::Type::LIST)
        ValidateListRows(static_cast<const arrow::ListArray&>(rows),
                         key_type,
                         positions,
                         context);
    else if (rows.type_id() == arrow::Type::LARGE_LIST)
        ValidateListRows(static_cast<const arrow::LargeListArray&>(rows),
                         key_type,
                         positions,
                         context);
    else if (positions)
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Avocet positions require a list of term/position structs");
    else
        ValidateKeys(rows, key_type, context);
}

}  // namespace avocet::inverted
