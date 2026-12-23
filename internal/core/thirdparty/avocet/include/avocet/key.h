// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <concepts>
#include <cstdint>
#include <string_view>
#include <type_traits>

namespace avocet {

template <typename Key>
concept IntegerKey = std::same_as<Key, bool> || std::same_as<Key, int8_t> ||
                     std::same_as<Key, int16_t> || std::same_as<Key, int32_t> ||
                     std::same_as<Key, int64_t>;

template <typename Key>
concept NumericKey =
    IntegerKey<Key> || std::same_as<Key, float> || std::same_as<Key, double>;

// Binary key tag; input values borrow arbitrary bytes, including NUL.
struct Bytes {};

// UTF-8 scalar sequences, without normalization or case folding.
struct Utf8 {};

template <typename Key>
concept ByteStringKey = std::same_as<Key, Bytes> || std::same_as<Key, Utf8>;

template <typename Key>
concept ScalarKey = NumericKey<Key> || ByteStringKey<Key>;

template <typename Key>
using KeyValue = std::conditional_t<ByteStringKey<Key>, std::string_view, Key>;

}  // namespace avocet
