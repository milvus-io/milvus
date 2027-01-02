// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <arrow/type_traits.h>
#include <folly/CancellationToken.h>
#include <memory>
#include <span>
#include <string_view>

#include "avocet/key.h"

namespace milvus {
struct OpContext;
}

namespace avocet::internal {

// The validator also accepts large offsets for binary and UTF-8 keys.
template <ScalarKey Key>
constexpr arrow::Type::type
ArrowKeyType() noexcept {
    if constexpr (std::same_as<Key, Bytes>)
        return arrow::Type::BINARY;
    else if constexpr (std::same_as<Key, Utf8>)
        return arrow::Type::STRING;
    else
        return arrow::CTypeTraits<Key>::ArrowType::type_id;
}

// Check each node before validation reads offsets or validity bits. Callers
// select the supported nesting and visit children before accessing values.
void
CheckCpuBuffers(const arrow::ArrayData& data);

// Call after Arrow has checked the bounds of the validity bitmap.
void
ValidateNullCount(const arrow::Array& values, milvus::OpContext* context);

bool
MatchesArrowType(arrow::Type::type actual, arrow::Type::type expected);

// Validate UTF-8 in bounded chunks while checking cancellation.
[[nodiscard]] bool
IsValidUtf8(std::span<const std::string_view> terms,
            const milvus::OpContext* context,
            const folly::CancellationToken& token);

void
ValidateArrowValues(const arrow::Array& values,
                    arrow::Type::type expected,
                    milvus::OpContext* context);

// The selected child range starts at first in the original child array.
struct ArrowListSlice {
    std::shared_ptr<arrow::Array> values;
    int64_t first;
};

template <typename List>
    requires(std::same_as<List, arrow::ListArray> ||
             std::same_as<List, arrow::LargeListArray>)
ArrowListSlice
ValidateArrowList(const List& rows, milvus::OpContext* context);

}  // namespace avocet::internal
