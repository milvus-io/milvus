// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/key.h"
#include <cstdint>

namespace avocet::detail {
enum class ByteKeyType : uint8_t { Bytes = 8, Utf8 = 9 };

template <ByteStringKey Key>
constexpr ByteKeyType
ByteKeyTypeFor() {
    if constexpr (std::same_as<Key, Utf8>)
        return ByteKeyType::Utf8;
    else
        return ByteKeyType::Bytes;
}
}  // namespace avocet::detail

namespace avocet::extension {
using detail::ByteKeyType;
}  // namespace avocet::extension
