// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/key.h"
#include "avocet/extension/detail/builtin/base/key_encoding.h"

namespace avocet::detail {
struct KeyDocument {
    int64_t key;
    uint32_t document;
};
enum class NumericKeyType : uint8_t {
    Int64 = 1,
    Bool = 2,
    Int8 = 3,
    Int16 = 4,
    Int32 = 5,
    Float64 = 6,
    Float32 = 7
};

template <NumericKey Key>
constexpr NumericKeyType
KeyTypeFor() noexcept {
    if constexpr (std::same_as<Key, bool>)
        return NumericKeyType::Bool;
    else if constexpr (std::same_as<Key, int8_t>)
        return NumericKeyType::Int8;
    else if constexpr (std::same_as<Key, int16_t>)
        return NumericKeyType::Int16;
    else if constexpr (std::same_as<Key, int32_t>)
        return NumericKeyType::Int32;
    else if constexpr (std::same_as<Key, double>)
        return NumericKeyType::Float64;
    else if constexpr (std::same_as<Key, float>)
        return NumericKeyType::Float32;
    else
        return NumericKeyType::Int64;
}

constexpr bool
KnownKeyType(NumericKeyType type) noexcept {
    return type >= NumericKeyType::Int64 && type <= NumericKeyType::Float32;
}

constexpr bool
KeyInDomain(int64_t value, NumericKeyType type) noexcept {
    switch (type) {
        case NumericKeyType::Int64:
            return true;
        case NumericKeyType::Bool:
            return value >= 0 && value <= 1;
        case NumericKeyType::Int8:
            return value >= INT8_MIN && value <= INT8_MAX;
        case NumericKeyType::Int16:
            return value >= INT16_MIN && value <= INT16_MAX;
        case NumericKeyType::Int32:
            return value >= INT32_MIN && value <= INT32_MAX;
        case NumericKeyType::Float32:
            return IsFloat32OrderKey(value);
        case NumericKeyType::Float64:
            return value !=
                   -1;  // Canonical encoding never emits negative zero.
    }
    return false;
}

}  // namespace avocet::detail
