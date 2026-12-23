// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <arrow/type_traits.h>

#include "avocet/query.h"

namespace milvus {
struct OpContext;
}

namespace avocet::inverted {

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

void
ValidateRows(const arrow::Array& rows,
             arrow::Type::type key_type,
             bool positions,
             milvus::OpContext* context);

}  // namespace avocet::inverted
