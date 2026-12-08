// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
#include <array>
#include "dictionary/matching/key_filter.h"
#include <string_view>
#include <vector>
#include <memory_resource>

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
// Check the full distance before narrowing, including queries with no terms.
uint8_t
CheckedFuzzyDistance(uint32_t distance, milvus::OpContext* context);

/** @brief Unicode scalar edit distance <= 0..2, adjacent swaps cost one (OSA).
 * Owns decoded query scalars and bounded compiled masks; borrows context and keys.
 * The borrowed memory resource must outlive the matcher.
 * Keys must already be valid Utf8. Matching uses stack scratch, allocates no
 * heap memory and can be called concurrently with an appropriate shared context.
 */
class FuzzyMatcher {
 public:
    FuzzyMatcher(
        std::string_view term,
        uint32_t max_edit_distance,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    FuzzyMatcher(const FuzzyMatcher&) = delete;
    FuzzyMatcher&
    operator=(const FuzzyMatcher&) = delete;
    FuzzyMatcher(FuzzyMatcher&&) noexcept = default;
    bool
    Matches(std::string_view key) const;

    // Rejected prefixes end at scalar boundaries and cannot match after any extension.
    KeyFilterResult
    Evaluate(std::string_view key) const;

    // Prefix of a valid UTF-8 key; it may end inside a scalar. False rules out all extensions.
    bool
    MayMatchPrefix(std::string_view prefix) const;

    /** @brief Query-local prefix states borrowing a stationary compiled matcher.
     * Owns length-bounded scratch through the matcher's memory resource. Only
     * short two-edit queries retain states; other queries use immutable evaluation.
     * Keys need not be ordered and are borrowed only during Evaluate. Independent
     * cursors may share a matcher if its resource supports their allocation concurrency.
     * One cursor is not thread-safe. Discard after
     * an exception. The matcher and its resource must outlive the cursor.
     */
    class Cursor {
     public:
        explicit Cursor(const FuzzyMatcher& matcher);
        Cursor(const Cursor&) = delete;
        Cursor&
        operator=(const Cursor&) = delete;
        Cursor(Cursor&&) noexcept = default;

        // Preserves Evaluate's result and scalar-boundary rejection endpoint.
        KeyFilterResult
        Evaluate(std::string_view key);
        bool
        MayMatchPrefix(std::string_view prefix);

     private:
        struct Frame {
            std::array<uint64_t, 3> states{};
            uint64_t mask = 0;
            size_t end = 0;
        };

        const FuzzyMatcher& matcher_;
        std::pmr::vector<Frame> frames_;
        std::pmr::vector<char> prefix_;
        size_t depth_ = 0;
    };

 private:
    // One bit per matching query position; zero positions denotes an empty slot.
    struct SymbolMask {
        uint64_t positions = 0;
        char32_t scalar = 0;
    };

    // Queries of 1..63 scalars use immutable masks and stack-only threshold rows.
    template <unsigned Edits>
    KeyFilterResult
    EvaluateBits(std::string_view key) const;
    milvus::OpContext* const context_;
    const uint8_t max_edits_;
    std::pmr::vector<char32_t> term_;
    std::pmr::vector<SymbolMask> masks_;
};
}  // namespace avocet::detail
