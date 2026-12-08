// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <vector>
#include <span>
#include <algorithm>
#include "avocet/extension/detail/builtin/base/byte_codec.h"
#include "avocet/extension/detail/error.h"
#include <array>
#include <optional>

namespace avocet::detail {
enum class DictionaryKind : uint8_t {
    Sorted = 1,
    BlockTree = 2,
    Inline = 3,
    InlineResident = 4,
    SortedResident = 5,
    Fst = 6
};

inline bool
IsSortedDictionary(DictionaryKind kind) noexcept {
    return kind == DictionaryKind::Sorted ||
           kind == DictionaryKind::SortedResident;
}

inline bool
IsInlineDictionary(DictionaryKind kind) noexcept {
    return kind == DictionaryKind::Inline ||
           kind == DictionaryKind::InlineResident;
}

inline constexpr size_t kDirectoryBaseHeaderBytes = 52;
inline constexpr std::array<uint8_t, 8> kDirectoryMagic{
    'A', 'V', 'O', 'C', 'E', 'T', 'I', 'X'};

// Key-type-specific readers validate their own logical tag and remaining layout.
// nullopt permits dispatch between known kinds; fixed readers still require their kind.
inline DictionaryKind
ValidateDirectoryHeader(
    std::span<const uint8_t> bytes,
    uint32_t max_format_version = 1,
    std::optional<DictionaryKind> kind = DictionaryKind::Sorted) {
    using namespace byte_codec;
    if (bytes.size() < kDirectoryBaseHeaderBytes ||
        !std::equal(
            kDirectoryMagic.begin(), kDirectoryMagic.end(), bytes.begin()))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet index directory header is invalid");

    const auto version = Read(bytes, 8, 4);
    const auto stored_kind = static_cast<DictionaryKind>(Read(bytes, 12, 1));
    if (version == 0 || version > max_format_version ||
        (!IsSortedDictionary(stored_kind) &&
         stored_kind != DictionaryKind::BlockTree &&
         stored_kind != DictionaryKind::Fst &&
         !IsInlineDictionary(stored_kind)) ||
        (kind && stored_kind != *kind) || Read(bytes, 14, 2) != 1)
        ThrowError(
            milvus::Unsupported,
            "Avocet index format, dictionary or key version is unsupported");

    return stored_kind;
}

template <class Directory>
void
AppendDirectoryPrefix(std::vector<uint8_t>& bytes,
                      const Directory& d,
                      uint8_t key_type,
                      uint32_t format_version,
                      DictionaryKind kind) {
    using byte_codec::Append;
    bytes.insert(bytes.end(), kDirectoryMagic.begin(), kDirectoryMagic.end());
    Append(bytes, format_version, 4);
    Append(bytes, static_cast<uint8_t>(kind), 1);
    Append(bytes, key_type, 1);
    Append(bytes, 1, 2);  // Comparison version.

    Append(bytes, d.document_count, 8);
    Append(bytes, d.term_count, 8);
    Append(bytes, d.dictionary_bytes, 8);
    Append(bytes, d.posting_bytes, 8);
}

template <class Directory>
void
AppendDirectoryHeader(std::vector<uint8_t>& bytes,
                      const Directory& d,
                      uint8_t key_type,
                      uint32_t format_version = 1) {
    AppendDirectoryPrefix(
        bytes, d, key_type, format_version, DictionaryKind::Sorted);
    byte_codec::Append(bytes, d.blocks.size(), 4);
}
}  // namespace avocet::detail
