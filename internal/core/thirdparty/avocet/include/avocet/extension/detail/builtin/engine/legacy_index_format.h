// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <array>
#include <string_view>

#include "avocet/inverted_types.h"
#include "avocet/extension/detail/builtin/dictionary/directory_header.h"

namespace avocet::detail {
// The old directory version identifies the dictionary and its descriptor layout.
struct LegacyDictionaryFormat {
    DictionaryKind kind;
    bool numeric;
    std::string_view id;
    uint32_t max_version;
};

inline constexpr std::array kLegacyDictionaryFormats{
    LegacyDictionaryFormat{
        DictionaryKind::Sorted, true, "avocet.numeric.sorted", 4},
    LegacyDictionaryFormat{
        DictionaryKind::SortedResident, true, "avocet.numeric.sorted", 4},
    LegacyDictionaryFormat{
        DictionaryKind::Inline, true, "avocet.numeric.inline", 1},
    LegacyDictionaryFormat{
        DictionaryKind::InlineResident, true, "avocet.numeric.inline", 1},
    LegacyDictionaryFormat{
        DictionaryKind::BlockTree, true, "avocet.numeric.blocktree", 3},
    LegacyDictionaryFormat{
        DictionaryKind::Sorted, false, "avocet.bytes.sorted", 8},
    LegacyDictionaryFormat{
        DictionaryKind::SortedResident, false, "avocet.bytes.sorted", 8},
    LegacyDictionaryFormat{
        DictionaryKind::Inline, false, "avocet.bytes.inline", 2},
    LegacyDictionaryFormat{
        DictionaryKind::InlineResident, false, "avocet.bytes.inline", 2},
    LegacyDictionaryFormat{
        DictionaryKind::BlockTree, false, "avocet.bytes.blocktree", 2},
    LegacyDictionaryFormat{DictionaryKind::Fst, false, "avocet.bytes.fst", 2}};

inline constexpr std::string_view kLegacyPostingFormat = "avocet.postings";
inline constexpr std::string_view kLegacyPositionedPostingFormat =
    "avocet.postings.positions";
inline constexpr std::string_view kLegacyPositionFormat = "avocet.positions";

// Loading policy is encoded in the old kind, independently of the codec ID.
constexpr ReadPolicy
LegacyMode(DictionaryKind kind) noexcept {
    return kind == DictionaryKind::Sorted || kind == DictionaryKind::Inline
               ? ReadPolicy::OnDemand
               : ReadPolicy::Pinned;
}

// Reject unknown components even when their loading mode matches this backend.
template <EngineKey Key, ReadPolicy Mode>
bool
SupportsLegacyFormats(const InvertedIndexInfo& info) noexcept {
    if (info.envelope_version != 0 || info.read_policy != Mode ||
        info.posting_format.version != 1)
        return false;
    const bool positioned = info.position_format.has_value();
    if (positioned && (!std::same_as<Key, Utf8> ||
                       info.position_format->id != kLegacyPositionFormat ||
                       info.position_format->version != 1))
        return false;
    if (info.posting_format.id !=
        (positioned ? kLegacyPositionedPostingFormat : kLegacyPostingFormat))
        return false;
    for (const auto& format : kLegacyDictionaryFormats) {
        if (format.numeric != NumericKey<Key> ||
            LegacyMode(format.kind) != Mode ||
            info.dictionary_format.id != format.id)
            continue;
        const auto version = info.dictionary_format.version;
        if (version == 0 || version > format.max_version)
            return false;
        if constexpr (NumericKey<Key>)
            return format.kind != DictionaryKind::BlockTree || version != 2;
        else
            return positioned == (version % 2 == 0);
    }
    return false;
}
}  // namespace avocet::detail
