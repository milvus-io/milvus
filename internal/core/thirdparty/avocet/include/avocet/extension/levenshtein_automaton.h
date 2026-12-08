// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <string_view>
#include <vector>

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
/** @brief Immutable parametric DFA for Unicode OSA distance 0..2, consumed as UTF-8 bytes.
 * Owns query scalars through borrowed memory; retains no context. States are small
 * values, valid only with the automaton that produced them (or its moved-to owner).
 * Step/Accept/NextRanges perform bounded work, allocate nothing and are thread-safe.
 * The caller checks cancellation between steps. Invalid UTF-8 transitions are dead;
 * partial scalars can remain live but never accept. No normalization or scoring.
 */
class LevenshteinAutomaton {
 public:
    class State {
     public:
        bool
        Alive() const noexcept {
            return shape_ != 63;
        }

        bool
        operator==(const State&) const = default;

     private:
        friend class LevenshteinAutomaton;
        uint64_t position_ : 32 = 0, partial_ : 21 = 0, shape_ : 6 = 63,
                             remaining_ : 2 = 0, width_ : 3 = 0;
    };

    static_assert(sizeof(State) == sizeof(uint64_t));

    struct ByteRange {
        uint8_t min, max;
    };

    struct ByteRanges {
        // Up to five query scalars or the full domain, split at UTF-8 boundaries.
        std::array<ByteRange, 16> ranges{};
        uint8_t count = 0;
    };

    LevenshteinAutomaton(
        std::string_view query,
        uint32_t edits,
        milvus::OpContext* context = nullptr,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    LevenshteinAutomaton(const LevenshteinAutomaton&) = delete;
    LevenshteinAutomaton&
    operator=(const LevenshteinAutomaton&) = delete;
    LevenshteinAutomaton(LevenshteinAutomaton&&) noexcept = default;
    State
    Start() const noexcept;
    State
    Step(State state, uint8_t byte) const noexcept;

    struct AdvanceResult {
        State state;
        size_t consumed;
    };

    // Consume a suffix until dead or exhausted; partial UTF-8 states survive chunk boundaries.
    // Consumed bytes include the first rejected scalar/byte. No allocation; checks cancellation.
    AdvanceResult
    Advance(State state,
            std::string_view bytes,
            milvus::OpContext* context = nullptr) const;
    bool
    Accept(State state) const noexcept;

    // Necessary bounds for a complete UTF-8 key; never use this to prune a prefix.
    bool
    MayMatchByteLength(size_t bytes) const noexcept {
        const auto minimum = word_.size() > edits_ ? word_.size() - edits_ : 0;
        return bytes >= minimum &&
               bytes / 4 + (bytes % 4 != 0) <= word_.size() + edits_;
    }

    // Sorted disjoint maximal ranges of bytes for which Step returns a live state.
    ByteRanges
    NextRanges(State state) const noexcept;

 private:
    struct ScalarRange {
        uint32_t min, max;
    };

    struct ScalarRanges {
        std::array<ScalarRange, 5> ranges{};
        uint8_t count = 0;
    };

    State
    Transition(State state, unsigned vector) const noexcept;
    State
    ScalarStep(State state, char32_t scalar) const noexcept;
    bool
    CanComplete(State state) const noexcept;
    ScalarRanges
    NextScalars(State state) const noexcept;
    const uint8_t edits_;
    std::pmr::vector<char32_t> word_;
    std::array<uint64_t, 128> ascii_masks_{};
};
}  // namespace avocet::detail

namespace avocet::extension {
using detail::LevenshteinAutomaton;
}  // namespace avocet::extension
