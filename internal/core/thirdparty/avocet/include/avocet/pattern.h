// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string_view>

namespace avocet {
enum class PatternKind { Prefix, Suffix, Contains, Like, Regex };

/** @brief Borrow a pattern through Execute; no normalization.
 * Prefix/Suffix/Contains are literals. Like interprets %, _ and backslash escape.
 * Regex uses RE2 substring matching; dot includes newline, inline flags apply.
 * Available in Bytes/Utf8 queries. Utf8 requires a complete valid scalar sequence.
 * Empty literals/Regex match indexed keys; empty Like matches only empty keys.
 * No pattern matches keyless documents.
 */
struct Pattern {
    PatternKind kind;
    std::string_view value;
};

/** @brief Match a UTF-8 suffix after an exact binary prefix in a Bytes key.
 * Both inputs are borrowed through Execute. The prefix may contain arbitrary
 * bytes; pattern semantics are those of Utf8 Pattern. Only the selected prefix
 * range is visited (Prefix patterns narrow it further by their literal).
 * Invalid visited suffixes report DataFormatBroken; this does not validate keys
 * outside the selected range. Empty prefix selects the whole dictionary.
 */
struct PrefixedUtf8Pattern {
    std::string_view prefix;
    Pattern pattern;
};
}  // namespace avocet
