// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
// Parametric DFA interpretation adapted from Apache Lucene; see ../NOTICE.
#include "dictionary/matching/levenshtein_automaton.h"
#include "dictionary/matching/levenshtein_tables.h"
#include "dictionary/matching/fuzzy_matcher.h"
#include "base/utf8.h"
#include "base/context.h"
#include <boost/locale/utf.hpp>
#include <algorithm>
#include <cassert>

namespace avocet::detail {
namespace {
constexpr unsigned
Unpack(std::span<const uint64_t> data, unsigned index, unsigned bits) noexcept {
    const auto bit = index * bits;
    const auto offset = bit % 64;
    auto value = data[bit / 64] >> offset;
    if (offset + bits > 64)
        value |= data[bit / 64 + 1] << (64 - offset);
    return static_cast<unsigned>(value & ((1u << bits) - 1));
}

struct TransitionValue {
    uint8_t shape, offset;
};

template <size_t Shapes, size_t N>
constexpr auto
Expand(const levenshtein_tables::Table (&tables)[N]) {
    std::array<std::array<TransitionValue, Shapes * (1u << (N - 1))>, N>
        result{};
    for (size_t remaining = 0; remaining < N; ++remaining) {
        const auto& table = tables[remaining];
        for (unsigned vector = 0; vector < (1u << remaining); ++vector)
            for (unsigned shape = 0; shape < Shapes; ++shape) {
                auto& value = result[remaining][vector * Shapes + shape];
                value = {static_cast<uint8_t>(shape), 0};
                if (shape >= table.state_count)
                    continue;
                const auto index = vector * table.state_count + shape;
                const auto target =
                    Unpack(table.states, index, table.state_bits);
                value = {
                    static_cast<uint8_t>(target ? target - 1 : 255),
                    static_cast<uint8_t>(
                        target ? Unpack(table.offsets, index, table.offset_bits)
                               : 0)};
            }
    }
    return result;
}

// Expand the small immutable tables at compile time, not once per consumed byte.
constexpr auto kTransitions1 =
    Expand<std::size(levenshtein_tables::min_errors1)>(
        levenshtein_tables::degree1);
constexpr auto kTransitions2 =
    Expand<std::size(levenshtein_tables::min_errors2)>(
        levenshtein_tables::degree2);
static_assert(std::size(levenshtein_tables::min_errors2) < 63);

constexpr bool
LiveOtherAdmitsEverySymbol(const auto& transitions, size_t shapes) {
    for (size_t remaining = 0; remaining < transitions.size(); ++remaining)
        for (size_t shape = 0; shape < shapes; ++shape) {
            if (transitions[remaining][shape].shape == 255)
                continue;
            for (size_t vector = 1; vector < (size_t{1} << remaining); ++vector)
                if (transitions[remaining][vector * shapes + shape].shape ==
                    255)
                    return false;
        }
    return true;
}

// Guard the universal-range shortcut against future parametric table changes.
static_assert(LiveOtherAdmitsEverySymbol(
    kTransitions1, std::size(levenshtein_tables::min_errors1)));
static_assert(LiveOtherAdmitsEverySymbol(
    kTransitions2, std::size(levenshtein_tables::min_errors2)));

struct Utf8Domain {
    uint32_t min, max;
    uint8_t shift, lead, width;
};

// Exclude surrogate scalars and overlong encodings before projecting byte ranges.
constexpr std::array<Utf8Domain, 5> kDomains{
    {{0, 0x7f, 0, 0, 1},
     {0x80, 0x7ff, 6, 0xc0, 2},
     {0x800, 0xd7ff, 12, 0xe0, 3},
     {0xe000, 0xffff, 12, 0xe0, 3},
     {0x10000, 0x10ffff, 18, 0xf0, 4}}};
}  // namespace

LevenshteinAutomaton::LevenshteinAutomaton(std::string_view query,
                                           uint32_t edits,
                                           milvus::OpContext* context,
                                           std::pmr::memory_resource* memory)
    : edits_(CheckedFuzzyDistance(edits, context)),
      word_(
          DecodeUtf8Scalars(query, milvus::UnexpectedError, context, memory)) {
    if (word_.size() > UINT32_MAX)
        throw milvus::SegcoreError(
            milvus::InsufficientResource,
            "Avocet fuzzy query exceeds state position range");
    if (edits_ && word_.size() <= 64)
        for (size_t i = 0; i < word_.size(); ++i)
            if (word_[i] < ascii_masks_.size())
                ascii_masks_[word_[i]] |= uint64_t{1} << (word_.size() - 1 - i);
}

LevenshteinAutomaton::State
LevenshteinAutomaton::Start() const noexcept {
    State state;
    state.shape_ = 0;
    return state;
}

bool
LevenshteinAutomaton::Accept(State state) const noexcept {
    if (!state.Alive() || state.remaining_)
        return false;
    if (!edits_)
        return state.position_ == word_.size();
    const auto error = edits_ == 1
                           ? levenshtein_tables::min_errors1[state.shape_]
                           : levenshtein_tables::min_errors2[state.shape_];
    return static_cast<int64_t>(word_.size() - state.position_) + error <=
           edits_;
}

inline LevenshteinAutomaton::State
LevenshteinAutomaton::Transition(State state, unsigned vector) const noexcept {
    const auto remaining =
        std::min(word_.size() - state.position_, size_t{2} * edits_ + 1);
    const auto value =
        edits_ == 1
            ? kTransitions1[remaining]
                           [vector *
                                std::size(levenshtein_tables::min_errors1) +
                            state.shape_]
            : kTransitions2[remaining]
                           [vector *
                                std::size(levenshtein_tables::min_errors2) +
                            state.shape_];
    if (value.shape == 255)
        return {};

    state.position_ += value.offset;
    state.shape_ = value.shape;
    assert(state.position_ <= word_.size());
    state.partial_ = 0;
    state.remaining_ = state.width_ = 0;
    return state;
}

inline LevenshteinAutomaton::State
LevenshteinAutomaton::ScalarStep(State state, char32_t scalar) const noexcept {
    if (!edits_) {
        if (state.position_ == word_.size() || word_[state.position_] != scalar)
            return {};
        ++state.position_;
        state.partial_ = 0;
        state.remaining_ = state.width_ = 0;
        return state;
    }
    const auto end = state.position_ + std::min(word_.size() - state.position_,
                                                size_t{2} * edits_ + 1);
    unsigned vector = 0;

    // Short words fit in one mask; its window has the same bit order as the parametric tables.
    if (word_.size() <= 64 && scalar < ascii_masks_.size())
        vector = (ascii_masks_[scalar] >> (word_.size() - end)) &
                 ((1u << (end - state.position_)) - 1);
    else
        for (size_t i = state.position_; i < end; ++i)
            vector = (vector << 1) | (word_[i] == scalar);
    return Transition(state, vector);
}

LevenshteinAutomaton::AdvanceResult
LevenshteinAutomaton::Advance(State state,
                              std::string_view bytes,
                              milvus::OpContext* context) const {
    CheckCancelled(context);
    size_t at = 0, checked = 0;
    while (at < bytes.size() && state.Alive()) {
        if (at - checked >= 256) {
            CheckCancelled(context);
            checked = at;
        }
        if (!state.remaining_) {
            auto cursor = bytes.data() + at;
            const auto scalar = boost::locale::utf::utf_traits<char>::decode(
                cursor, bytes.data() + bytes.size());
            if (scalar <= 0x10ffff) {
                state = ScalarStep(state, scalar);
                at = cursor - bytes.data();
                continue;
            }
        }
        state = Step(state, static_cast<uint8_t>(bytes[at++]));
    }

    CheckCancelled(context);
    return {state, at};
}

LevenshteinAutomaton::State
LevenshteinAutomaton::Step(State state, uint8_t byte) const noexcept {
    if (!state.Alive())
        return state;

    if (!state.remaining_) {
        if (byte < 0x80)
            return ScalarStep(state, byte);
        if (byte >= 0xc2 && byte <= 0xdf) {
            state.width_ = 2;
            state.partial_ = byte & 0x1f;
        } else if (byte >= 0xe0 && byte <= 0xef) {
            state.width_ = 3;
            state.partial_ = byte & 0xf;
        } else if (byte >= 0xf0 && byte <= 0xf4) {
            state.width_ = 4;
            state.partial_ = byte & 7;
        } else
            return {};
        state.remaining_ = state.width_ - 1;
    } else {
        if (byte < 0x80 || byte > 0xbf)
            return {};
        state.partial_ = (state.partial_ << 6) | (byte & 0x3f);
        if (--state.remaining_ == 0) {
            for (const auto& domain : kDomains)
                if (domain.width == state.width_ &&
                    state.partial_ >= domain.min &&
                    state.partial_ <= domain.max)
                    return ScalarStep(state, state.partial_);
            return {};
        }
    }
    return CanComplete(state) ? state : State{};
}

bool
LevenshteinAutomaton::CanComplete(State state) const noexcept {
    const auto first = static_cast<uint32_t>(state.partial_)
                       << (6 * state.remaining_);
    const auto last = first + ((1u << (6 * state.remaining_)) - 1);
    const auto count = std::min(word_.size() - state.position_,
                                edits_ ? size_t{2} * edits_ + 1 : size_t{1});
    const bool other = edits_ && Transition(state, 0).Alive();
    for (const auto& domain : kDomains) {
        if (domain.width != state.width_)
            continue;
        const auto lo = std::max(first, domain.min),
                   hi = std::min(last, domain.max);
        if (lo > hi)
            continue;

        // More completions than query symbols guarantees a usable non-query scalar.
        if (other && hi - lo >= count)
            return true;
        for (size_t i = state.position_; i < state.position_ + count; ++i)
            if (word_[i] >= lo && word_[i] <= hi &&
                ScalarStep(state, word_[i]).Alive())
                return true;
        if (other)
            for (uint32_t scalar = lo; scalar <= hi; ++scalar)
                if (ScalarStep(state, scalar).Alive())
                    return true;
    }
    return false;
}

LevenshteinAutomaton::ScalarRanges
LevenshteinAutomaton::NextScalars(State state) const noexcept {
    ScalarRanges ranges;
    if (!state.Alive())
        return ranges;
    if (!edits_) {
        if (state.position_ < word_.size())
            ranges.ranges[ranges.count++] = {word_[state.position_],
                                             word_[state.position_]};
        return ranges;
    }
    if (Transition(state, 0).Alive()) {
        ranges.ranges[ranges.count++] = {0, 0x10ffff};
        return ranges;
    }

    // If no unseen scalar keeps the state alive, only scalars in the local query window can match.
    std::array<char32_t, 5> alphabet;
    const auto count =
        std::min(word_.size() - state.position_, size_t{2} * edits_ + 1);
    if (count)
        std::copy_n(word_.begin() + state.position_, count, alphabet.begin());
    std::sort(alphabet.begin(), alphabet.begin() + count);
    const auto end = std::unique(alphabet.begin(), alphabet.begin() + count);

    for (auto it = alphabet.begin(); it != end; ++it) {
        if (ScalarStep(state, *it).Alive())
            ranges.ranges[ranges.count++] = {*it, *it};
    }
    return ranges;
}

LevenshteinAutomaton::ByteRanges
LevenshteinAutomaton::NextRanges(State state) const noexcept {
    ByteRanges output;
    const auto scalars = NextScalars(state);
    const auto emit = [&](uint8_t lo, uint8_t hi) {
        if (output.count &&
            lo <= unsigned(output.ranges[output.count - 1].max) + 1)
            output.ranges[output.count - 1].max =
                std::max(hi, output.ranges[output.count - 1].max);
        else {
            assert(output.count < output.ranges.size());
            output.ranges[output.count++] = {lo, hi};
        }
    };

    for (size_t i = 0; i < scalars.count; ++i)
        for (const auto& domain : kDomains) {
            auto lo = std::max(scalars.ranges[i].min, domain.min);
            auto hi = std::min(scalars.ranges[i].max, domain.max);
            if (state.remaining_) {
                if (domain.width != state.width_)
                    continue;
                const auto first = static_cast<uint32_t>(state.partial_)
                                   << (6 * state.remaining_);
                const auto last = first + ((1u << (6 * state.remaining_)) - 1);
                lo = std::max(lo, first);
                hi = std::min(hi, last);
                if (lo <= hi) {
                    const auto shift = 6 * (state.remaining_ - 1);
                    emit(0x80 | ((lo >> shift) & 0x3f),
                         0x80 | ((hi >> shift) & 0x3f));
                }
            } else if (lo <= hi)
                emit(domain.lead | (lo >> domain.shift),
                     domain.lead | (hi >> domain.shift));
        }
    return output;
}
}  // namespace avocet::detail
