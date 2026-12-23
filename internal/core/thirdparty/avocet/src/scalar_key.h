// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "avocet/query.h"

// Keep explicit instantiations in the library and registration target in sync.
#define AVOCET_FOR_EACH_SCALAR_KEY(F) \
    F(bool);                          \
    F(int8_t);                        \
    F(int16_t);                       \
    F(int32_t);                       \
    F(int64_t);                       \
    F(float);                         \
    F(double);                        \
    F(Bytes);                         \
    F(Utf8)

namespace avocet::internal {

template <ScalarKey Key>
constexpr const char*
KeyName() {
    if constexpr (std::same_as<Key, Utf8>)
        return "utf8";
    else if constexpr (std::same_as<Key, Bytes>)
        return "bytes";
    else if constexpr (std::same_as<Key, bool>)
        return "bool";
    else if constexpr (std::same_as<Key, float>)
        return "float";
    else if constexpr (std::same_as<Key, double>)
        return "double";
    else if constexpr (std::same_as<Key, int8_t>)
        return "int8";
    else if constexpr (std::same_as<Key, int16_t>)
        return "int16";
    else if constexpr (std::same_as<Key, int32_t>)
        return "int32";
    else {
        static_assert(std::same_as<Key, int64_t>);
        return "int64";
    }
}

}  // namespace avocet::internal
