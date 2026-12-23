// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <variant>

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

template <typename Key>
struct RangeBound {
    KeyValue<Key> value;
    bool inclusive = true;
};

/** @brief Missing bounds are unbounded; reversed/open equal bounds in key order are empty.
 * Floating keys use term order, including NaN payloads; NumericRange instead
 * uses numeric comparison and excludes NaN keys. Matches indexed keys only. Empty/null documents do not become matches for an
 * unbounded range; validity and negation remain the host's responsibility.
 */
template <typename Key>
struct Range {
    std::optional<RangeBound<Key>> lower;
    std::optional<RangeBound<Key>> upper;
};

using NumericValue = std::variant<int64_t, uint64_t, double>;

/** @brief Compare numeric values exactly, retaining each bound's original type.
 * Missing bounds cover the numeric domain. NaN keys never match, and a NaN
 * bound matches nothing. Signed zeros are equal. This is not JSON's compatibility comparison after conversion to double.
 */
using NumericRange = Range<NumericValue>;

enum class PatternKind { Prefix, Suffix, Contains, Like, Regex };

/** @brief Borrow a pattern through Search; no normalization.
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
 * Both inputs are borrowed through Search. The prefix may contain arbitrary
 * bytes; pattern semantics are those of Utf8 Pattern. Only the selected prefix
 * range is visited (Prefix patterns narrow it further by their literal).
 * Invalid visited suffixes report DataFormatBroken; this does not validate keys
 * outside the selected range. Empty prefix selects the whole dictionary.
 */
struct PrefixedUtf8Pattern {
    std::string_view prefix;
    Pattern pattern;
};

template <typename Key>
struct In {
    std::span<const KeyValue<Key>> values;
};

/** @brief Match at least minimum_should_match already-analyzed query clauses.
 * Borrow terms through Search. Duplicates count as separate clauses; duplicate
 * indexed keys never increase a clause's contribution. Zero means one, an empty
 * list matches nothing, and a threshold greater than terms.size() matches nothing.
 */
struct Match {
    std::span<const std::string_view> terms;
    uint32_t minimum_should_match{1};
};

/** @brief OR already-analyzed Utf8 terms; no tokenization or normalization.
 * Borrow terms through Search. Full-term Unicode scalar edit distance is 0..2;
 * adjacent swaps cost one. Zero uses exact IN. An empty term list matches no documents;
 * a list containing an empty string can match indexed keys within the distance.
 */
struct Fuzzy {
    std::span<const std::string_view> terms;
    uint32_t max_edit_distance;
};

/** @brief Boolean phrase over already-analyzed Utf8 terms and their query offsets.
 * Borrow both spans through Search; their lengths must match. A match assigns
 * distinct increasing positions to repeated terms (ordered by query offset), with
 * adjusted position span <= slop. Different terms may occupy the same position.
 * Empty/single-term queries use IN without requiring stored positions. Multi-term
 * queries require BuildConfig.with_positions, even on an empty index/candidate set.
 * No tokenization, normalization, scoring or phrase-frequency computation.
 */
struct Phrase {
    std::span<const std::string_view> terms;
    std::span<const uint32_t> offsets;
    uint32_t slop{0};
};

/** @brief Inverted queries borrow inputs until Search or SearchAsync completes. */
template <ScalarKey Key>
using InvertedQuery = std::conditional_t<
    NumericKey<Key>,
    std::variant<In<Key>, Range<Key>, NumericRange>,
    std::conditional_t<
        std::same_as<Key, Utf8>,
        std::variant<In<Key>, Range<Key>, Pattern, Fuzzy, Match, Phrase>,
        std::variant<In<Key>, Range<Key>, Pattern, PrefixedUtf8Pattern>>>;

/** @brief Borrow a mutable output bit range; bit zero is the word's low bit.
 * The caller owns aligned uint64_t storage until query completion. The
 * index validates extent and count before use and preserves all outside bits.
 * A writer needs exclusive access to each touched word until completion.
 * Synchronize access even when disjoint bit ranges share a boundary word.
 * This is a native memory view, not a persisted byte format or an owning bitmap.
 */
struct BitmapView {
    std::span<uint64_t> words;
    size_t bit_count;
    size_t bit_offset{0};
};

/** @brief Replace matches, keep existing matching bits, or add matches to existing bits. */
enum class BitmapMode { Overwrite, Intersect, Union };

/** @brief Write matches directly into the caller's bit range.
 * The descriptor is copied. Its output storage must outlive the search.
 */
struct BitmapCollector {
    BitmapView output;
    BitmapMode mode = BitmapMode::Overwrite;
};

/** @brief Return the number of distinct matching rows as a uint64_t.
 * Each search starts from zero. Repeated terms and multiple matching values
 * in one row contribute a single hit. No caller-owned bitmap is required.
 */
struct CountCollector {};

}  // namespace avocet
