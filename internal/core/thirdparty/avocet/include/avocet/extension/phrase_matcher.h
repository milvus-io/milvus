// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/context.h"
#include <folly/CPortability.h>
#include <algorithm>
#include <array>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>
#include <memory_resource>
#include <optional>
#include <type_traits>

namespace avocet::detail {
/** @brief Request-local boolean phrase plan, owning O(query terms) metadata/scratch.
 * Copies term identity relationships and offsets; borrows inputs only during
 * construction. Reuse sequentially across documents, including after failures.
 * Equal query terms must use distinct raw positions; different terms may share one.
 * The borrowed memory resource must outlive the plan and all cursor arrays using it.
 * Provides no scoring, tokenization, document intersection or index-capability check.
 */
class PhraseMatcher {
 public:
    PhraseMatcher(
        std::span<const std::string_view> terms,
        std::span<const uint32_t> offsets,
        uint32_t slop,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    PhraseMatcher(PhraseMatcher&&) noexcept = default;
    PhraseMatcher(const PhraseMatcher&) = delete;
    PhraseMatcher&
    operator=(const PhraseMatcher&) = delete;

    std::pmr::memory_resource*
    MemoryResource() const noexcept {
        return clauses_.get_allocator().resource();
    }

    // Input-clause order; empty when terms are unique. Borrow until this plan is moved/destroyed.
    std::span<const uint64_t>
    MinimumOccurrences() const noexcept {
        return minimum_occurrences_;
    }

    // For a common posting document, ask count(input-clause index) once per repeated
    // term. Unique terms need no lookup. The callback may load metadata or throw.
    template <class Count>
    bool
    HasRequiredOccurrences(Count&& count, milvus::OpContext* context) const {
        CheckCancelled(context);
        if (minimum_occurrences_.empty())
            return true;

        for (size_t i = 0; i < clauses_.size(); ++i) {
            if (i % 1024 == 1023)
                CheckCancelled(context);
            const auto& clause = clauses_[i];
            if (clause.predecessor != SIZE_MAX)
                continue;
            const auto required = minimum_occurrences_[clause.input];
            if (required > 1 && count(clause.input) < required)
                return false;
        }
        CheckCancelled(context);
        return true;
    }

    // Two equal terms whose admissible distinct-position gap starts at one.
    bool
    IsSingleCursorPair() const noexcept {
        return clauses_.size() == 2 && clauses_[1].predecessor != SIZE_MAX &&
               (slop_ != 0 || clauses_[0].shift != 0) &&
               uint64_t{clauses_[0].shift} <= uint64_t{slop_} + 1;
    }

    // Match an eligible repeated pair with one fresh cursor for its shared list.
    template <class Cursor, class ReadPosition = std::nullptr_t>
    bool
    MatchesSingleCursor(Cursor& cursor,
                        milvus::OpContext* context,
                        const ReadPosition& read_position = nullptr) {
        CheckCancelled(context);
        if (!IsSingleCursorPair())
            throw milvus::SegcoreError(
                milvus::UnexpectedError,
                "Avocet phrase cursor count differs from query");

        const auto first = SeekPosition(cursor, 0, read_position);
        CheckCancelled(context);
        return first &&
               MatchesAdjacentRepeat(cursor,
                                     *first,
                                     uint64_t{clauses_[0].shift} + slop_,
                                     context,
                                     read_position);
    }

    // Prime only initial seeks whose selected groups cannot change with the
    // preceding result. Cursors are fresh; the ordinary matcher still decides matches.
    template <class Cursor, size_t Extent, class ReadPosition = std::nullptr_t>
    FOLLY_NOINLINE void
    PrimePositions(std::span<Cursor, Extent> cursors,
                   milvus::OpContext* context,
                   const ReadPosition& read_position = nullptr) {
        CheckCancelled(context);
        if (cursors.size() != clauses_.size())
            throw milvus::SegcoreError(
                milvus::UnexpectedError,
                "Avocet phrase cursor count differs from query");
        if (clauses_.size() < 2 || IsSingleCursorPair())
            return;

        size_t lazy = 0;
        for (const auto& clause : clauses_) {
            CheckCancelled(context);
            if (!slop_ && clause.predecessor != SIZE_MAX &&
                clauses_[clause.predecessor].shift == clause.shift)
                return;
            lazy += cursors[clause.input].HasLazyGroups();
        }
        if (lazy < 2)
            return;

        uint64_t upper = 0;
        size_t prefix = 0, planned = 0;

        for (size_t i = 0; i < clauses_.size(); ++i) {
            CheckCancelled(context);
            const auto& clause = clauses_[i];
            uint64_t target;
            if (slop_) {
                target = upper > clause.shift ? upper - clause.shift : 0;
                if (clause.predecessor != SIZE_MAX)
                    target = std::max(
                        target, uint64_t{current_[clause.predecessor]} + 1);
            } else {
                if (i)
                    upper += clauses_[i - 1].shift - clause.shift;
                target = upper;
            }
            if (target > UINT32_MAX)
                break;

            // Later targets are bounded below by the first query gap minus slop.
            const auto delta = clauses_[0].shift - clause.shift;
            const auto lower = delta > slop_ ? delta - slop_ : 0;
            const auto bound = cursors[clause.input].SeekUpperBound(
                lower, static_cast<uint32_t>(target));
            if (!bound)
                break;
            if (slop_) {
                // The first matching round overwrites predecessor scratch before use.
                current_[i] = *bound;
                const auto adjusted = uint64_t{*bound} + clause.shift;
                if (adjusted > upper + slop_)
                    upper = adjusted - slop_;
            } else
                upper = *bound;
            ++prefix;
            planned += cursors[clause.input].HasLazyGroups();
        }

        if (planned < 2)
            return;

        std::pmr::vector<std::optional<uint32_t>> targets(MemoryResource()),
            results(MemoryResource());
        targets.resize(cursors.size());
        results.resize(cursors.size());
        for (size_t i = 0; i < prefix; ++i) {
            const auto delta = clauses_[0].shift - clauses_[i].shift;
            targets[clauses_[i].input] = delta > slop_ ? delta - slop_ : 0;
        }
        SeekPositions(cursors, targets, results, read_position);
        CheckCancelled(context);
    }

    /** @brief Match independent, fresh forward position cursors in input clause order.
     * Cursor::Seek(uint32_t) returns a nullable, dereferenceable uint32_t result,
     * current-or-next >= target. Borrowed results are copied before advancing.
     * Cursors for equal terms must represent the same list. They are consumed;
     * discard them after failure. Empty queries/lists return false. Context is
     * borrowed only for this call; cancellation and cursor errors propagate.
     * Optional read_position owns preparation after buffered misses. Without it,
     * cursors use ordinary Seek. Errors/cancellation from either operation propagate.
     */
    template <class Cursor, size_t Extent, class ReadPosition = std::nullptr_t>
    // Keep the position loop separate from query allocation and group preparation.
    FOLLY_NOINLINE bool
    Matches(std::span<Cursor, Extent> cursors,
            milvus::OpContext* context,
            const ReadPosition& read_position = nullptr) {
        CheckCancelled(context);
        if (cursors.size() != clauses_.size())
            throw milvus::SegcoreError(
                milvus::UnexpectedError,
                "Avocet phrase cursor count differs from query");
        if (clauses_.empty())
            return false;

        if (slop_ == 0) {
            if (clauses_.size() == 2)
                return MatchesExactPair(cursors, context, read_position);
            if (clauses_.size() == 3)
                return MatchesExactTriple(cursors, context, read_position);
            return MatchesExact(cursors, context, read_position);
        }
        if (clauses_.size() == 2)
            return MatchesSlopPair(cursors, context, read_position);

        // Adding each clause's shift puts positions in one coordinate system; slop bounds their spread.
        uint64_t lower = 0;
        bool first_round = true;

        while (true) {
            uint64_t low = UINT64_MAX, high = 0;
            for (size_t i = 0; i < clauses_.size(); ++i) {
                CheckCancelled(context);
                const auto& clause = clauses_[i];
                auto target = lower > clause.shift ? lower - clause.shift : 0;
                if (clause.predecessor != SIZE_MAX)
                    target = std::max(
                        target, uint64_t{current_[clause.predecessor]} + 1);
                if (target > UINT32_MAX)
                    return false;
                if (first_round || current_[i] < target) {
                    const auto raw = SeekPosition(cursors[clause.input],
                                                  static_cast<uint32_t>(target),
                                                  read_position);
                    CheckCancelled(context);
                    if (!raw)
                        return false;
                    current_[i] = *raw;
                }

                const auto adjusted = uint64_t{current_[i]} + clause.shift;
                low = std::min(low, adjusted);
                high = std::max(high, adjusted);
                if (adjusted > lower + slop_)
                    lower = adjusted - slop_;
            }

            if (high - low <= slop_)
                return true;

            // Earlier clauses may now be below the lower bound raised by later ones.
            first_round = false;
        }
    }

 private:
    // Byte-only cursors seek directly; cached cursors delegate only a buffered miss.
    template <class Cursor, class ReadPosition>
    static auto
    SeekPosition(Cursor& cursor,
                 uint32_t target,
                 const ReadPosition& read_position) {
        if constexpr (std::is_same_v<ReadPosition, std::nullptr_t>)
            return cursor.Seek(target);
        else {
            if (const auto* value = cursor.SeekBuffered(target))
                return std::optional<uint32_t>(*value);
            return read_position(cursor, target);
        }
    }

    // The same query operation handles independent batch targets and single misses.
    template <class Cursor, size_t Extent, class ReadPosition>
    void
    SeekPositions(std::span<Cursor, Extent> cursors,
                  std::span<const std::optional<uint32_t>> targets,
                  std::span<std::optional<uint32_t>> results,
                  const ReadPosition& read_position) {
        if constexpr (std::is_same_v<ReadPosition, std::nullptr_t>)
            Cursor::SeekBatch(cursors, targets, results, *MemoryResource());
        else
            read_position(cursors, targets, results, *MemoryResource());
    }

    struct Clause {
        size_t input, predecessor;
        uint32_t shift;
    };

    // With minimum gap one, a matching pair implies a matching adjacent distinct pair.
    // Keep this scan separate so the common matcher's cancellation checks stay inline.
    template <class Cursor, class ReadPosition>
    FOLLY_NOINLINE static bool
    MatchesAdjacentRepeat(Cursor& cursor,
                          uint32_t position,
                          uint64_t max_gap,
                          milvus::OpContext* context,
                          const ReadPosition& read_position) {
        while (position != UINT32_MAX) {
            CheckCancelled(context);
            const auto found =
                SeekPosition(cursor, position + 1, read_position);
            CheckCancelled(context);
            if (!found)
                return false;
            const uint32_t next = *found;
            if (uint64_t{next} - position <= max_gap)
                return true;
            position = next;
        }
        return false;
    }

    // Seek the right list into the left position's tolerance window, then catch up left.
    template <class Cursor, size_t Extent, class ReadPosition>
    bool
    MatchesSlopPair(std::span<Cursor, Extent> cursors,
                    milvus::OpContext* context,
                    const ReadPosition& read_position) {
        auto& left = cursors[clauses_[0].input];
        auto& right = cursors[clauses_[1].input];
        const auto delta = clauses_[0].shift;
        const bool repeated = clauses_[1].predecessor != SIZE_MAX;
        const auto initial = SeekPosition(left, 0, read_position);
        CheckCancelled(context);
        if (!initial)
            return false;
        if (repeated && uint64_t{delta} <= uint64_t{slop_} + 1)
            return MatchesAdjacentRepeat(left,
                                         *initial,
                                         uint64_t{delta} + slop_,
                                         context,
                                         read_position);

        uint64_t position = *initial;
        uint32_t right_position = 0;
        bool have_right = false;

        while (true) {
            CheckCancelled(context);
            const auto anchor = position + delta;
            auto target = anchor > slop_ ? anchor - slop_ : 0;
            if (repeated)
                target = std::max(target, position + 1);
            if (target > UINT32_MAX)
                return false;
            if (!have_right || right_position < target) {
                const auto found = SeekPosition(
                    right, static_cast<uint32_t>(target), read_position);
                CheckCancelled(context);
                if (!found)
                    return false;
                right_position = *found;
                have_right = true;
            }
            if (right_position <= anchor + slop_)
                return true;

            // right > position + delta + slop, so this target is bounded and advances.
            CheckCancelled(context);
            const auto advanced = SeekPosition(
                left,
                static_cast<uint32_t>(right_position - uint64_t{delta} - slop_),
                read_position);
            CheckCancelled(context);
            if (!advanced)
                return false;
            position = *advanced;
        }
    }

    // A pair has shifts {delta, 0}; intersect its two translated position lists.
    template <class Cursor, size_t Extent, class ReadPosition>
    bool
    MatchesExactPair(std::span<Cursor, Extent> cursors,
                     milvus::OpContext* context,
                     const ReadPosition& read_position) {
        const auto first =
            SeekPosition(cursors[clauses_[0].input], 0, read_position);
        CheckCancelled(context);
        if (!first)
            return false;

        uint64_t anchor = uint64_t{*first} + clauses_[0].shift;
        const auto delta = clauses_[0].shift;
        const auto& second = clauses_[1];
        if (second.predecessor != SIZE_MAX && delta == 0) {
            CheckCancelled(context);
            return false;
        }
        auto& left = cursors[clauses_[0].input];
        auto& right = cursors[second.input];
        if (second.predecessor != SIZE_MAX && delta == 1)
            return MatchesAdjacentRepeat(
                left, *first, 1, context, read_position);

        while (true) {
            CheckCancelled(context);
            if (anchor > UINT32_MAX)
                return false;
            const auto found = SeekPosition(
                right, static_cast<uint32_t>(anchor), read_position);
            CheckCancelled(context);
            if (!found)
                return false;
            const uint32_t position = *found;
            if (position == anchor)
                return true;

            // position > anchor >= delta, so subtraction cannot underflow.
            CheckCancelled(context);
            const auto advanced =
                SeekPosition(left, position - delta, read_position);
            CheckCancelled(context);
            if (!advanced)
                return false;
            anchor = uint64_t{*advanced} + delta;
            if (anchor == position)
                return true;
        }
    }

    // Return the next retained-group bound; batch only when both clauses must advance.
    template <size_t Begin, class Cursor, size_t Extent, class ReadPosition>
    FOLLY_NOINLINE uint64_t
    PrimeExactContinuation(std::span<Cursor, Extent> cursors,
                           uint64_t anchor,
                           bool advance_both,
                           const ReadPosition& read_position) {
        auto& first = cursors[clauses_[Begin].input];
        auto& second = cursors[clauses_[Begin + 1].input];
        const auto first_target =
            static_cast<uint32_t>(anchor - clauses_[Begin].shift);
        const auto bound = first.SeekUpperBound(first_target, first_target);
        if (!bound)
            return UINT64_MAX;
        const auto through = uint64_t{*bound} + clauses_[Begin].shift;
        if (!advance_both || anchor > UINT32_MAX)
            return through;

        const auto second_target =
            static_cast<uint32_t>(anchor - clauses_[Begin + 1].shift);
        if (!second.NeedsGroup(second_target))
            return through;
        const auto maximum = through - clauses_[Begin + 1].shift;
        if (maximum > UINT32_MAX ||
            !second.SeekUpperBound(second_target,
                                   static_cast<uint32_t>(maximum)))
            return through;

        // The first clause cannot push the second outside this group, so both reads are independent.
        std::array<std::optional<uint32_t>, 3> targets{}, results{};
        targets[clauses_[Begin].input] = first_target;
        targets[clauses_[Begin + 1].input] = second_target;
        SeekPositions(cursors, targets, results, read_position);
        return through;
    }

    template <class Cursor, size_t Extent, class ReadPosition>
    // Keep retained seeks inline here without changing pair/slop cursor callers.
    [[gnu::flatten]] FOLLY_NOINLINE bool
    MatchesExactTriple(std::span<Cursor, Extent> cursors,
                       milvus::OpContext* context,
                       const ReadPosition& read_position) {
        auto& first = cursors[clauses_[0].input];
        auto& second = cursors[clauses_[1].input];
        auto& third = cursors[clauses_[2].input];
        const auto a = clauses_[0].shift, b = clauses_[1].shift;
        const auto initial = SeekPosition(first, 0, read_position);
        CheckCancelled(context);
        if (!initial)
            return false;

        uint64_t left = uint64_t{*initial} + a;
        for (size_t i = 1; i < 3; ++i) {
            const auto& clause = clauses_[i];
            if (clause.predecessor != SIZE_MAX &&
                clauses_[clause.predecessor].shift == clause.shift)
                return false;
        }
        CheckCancelled(context);

        const auto initial_target = left - b;
        if (initial_target > UINT32_MAX)
            return false;
        const auto initial_middle = SeekPosition(
            second, static_cast<uint32_t>(initial_target), read_position);
        CheckCancelled(context);
        if (!initial_middle)
            return false;

        uint64_t middle = uint64_t{*initial_middle} + b;
        uint64_t ready_through = UINT64_MAX, middle_ready_through = UINT64_MAX;
        if constexpr (requires { first.NeedsGroup(uint32_t{}); }) {
            if (first.HasLazyGroups())
                if (const auto bound = first.SeekUpperBound(*initial, *initial))
                    ready_through = uint64_t{*bound} + a;
            if (second.HasLazyGroups())
                if (const auto bound =
                        second.SeekUpperBound(*initial_middle, *initial_middle))
                    middle_ready_through = uint64_t{*bound} + b;
        }

        while (true) {
            CheckCancelled(context);
            if (middle > UINT32_MAX)
                return false;
            const auto found = SeekPosition(
                third, static_cast<uint32_t>(middle), read_position);
            CheckCancelled(context);
            if (!found)
                return false;
            const uint32_t right = *found;

            // left <= middle <= right; visit all three before advancing left again.
            if (left == right)
                return true;
            CheckCancelled(context);
            if constexpr (requires { first.NeedsGroup(uint32_t{}); }) {
                // Only crossing the immutable retained-group bound needs planning.
                if (right > ready_through)
                    ready_through = PrimeExactContinuation<0>(
                        cursors, right, right > middle, read_position);
            }
            const auto advanced = SeekPosition(
                first, static_cast<uint32_t>(right - a), read_position);
            CheckCancelled(context);
            if (!advanced)
                return false;
            left = uint64_t{*advanced} + a;

            // middle <= right <= left; equality aligns all three positions.
            if (left == middle)
                return true;
            CheckCancelled(context);
            const auto target = left - b;
            if (target > UINT32_MAX)
                return false;
            if constexpr (requires { second.NeedsGroup(uint32_t{}); }) {
                // Equality could finish before visiting the third clause.
                if (left > middle_ready_through)
                    middle_ready_through = PrimeExactContinuation<1>(
                        cursors, left, left > right, read_position);
            }
            const auto next = SeekPosition(
                second, static_cast<uint32_t>(target), read_position);
            CheckCancelled(context);
            if (!next)
                return false;
            middle = uint64_t{*next} + b;

            // right <= left <= middle; otherwise the third cursor must advance.
            if (middle == right)
                return true;
        }
    }

    // Continue cyclically after an overshoot so a disjoint prefix cannot starve
    // later clauses. The initialized prefix belongs only to this document.
    template <class Cursor, size_t Extent, class ReadPosition>
    bool
    MatchesExact(std::span<Cursor, Extent> cursors,
                 milvus::OpContext* context,
                 const ReadPosition& read_position) {
        const auto first =
            SeekPosition(cursors[clauses_[0].input], 0, read_position);
        CheckCancelled(context);
        if (!first)
            return false;

        current_[0] = *first;

        uint64_t anchor = uint64_t{*first} + clauses_[0].shift;
        size_t initialized = 1, matched = 1, i = 1;
        while (matched < clauses_.size()) {
            CheckCancelled(context);
            const auto& clause = clauses_[i];
            if (clause.predecessor != SIZE_MAX &&
                clauses_[clause.predecessor].shift == clause.shift)
                return false;
            const auto target = anchor - clause.shift;
            if (target > UINT32_MAX)
                return false;
            if (i >= initialized || current_[i] < target) {
                const auto raw = SeekPosition(cursors[clause.input],
                                              static_cast<uint32_t>(target),
                                              read_position);
                CheckCancelled(context);
                if (!raw)
                    return false;
                current_[i] = *raw;
                initialized = std::max(initialized, i + 1);
            }

            if (current_[i] > target) {
                anchor = uint64_t{current_[i]} + clause.shift;
                matched = 1;
            } else {
                ++matched;
            }
            if (++i == clauses_.size())
                i = 0;
        }
        return true;
    }

    const uint32_t slop_;
    std::pmr::vector<Clause> clauses_;
    std::pmr::vector<uint32_t> current_;
    std::pmr::vector<uint64_t> minimum_occurrences_;
};
}  // namespace avocet::detail

namespace avocet::extension {
using detail::PhraseMatcher;
}  // namespace avocet::extension
