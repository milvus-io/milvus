// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <optional>

#include "avocet/search_config.h"
#include "avocet/searcher.h"
#include "avocet/validity.h"

namespace avocet {

/** @brief Query families available on a particular open index.
 * Positions are only necessary for phrases with more than one term.
 */
struct SearchCapabilities {
    bool in = false;
    bool range = false;
    bool numeric_range = false;
    bool pattern = false;
    bool prefixed_utf8_pattern = false;
    bool fuzzy = false;
    bool match = false;
    bool phrase = false;
    bool positions = false;
};

/** @brief Immutable search interface. Builders and persistence belong to
 * individual index families. Row IDs always refer to the caller's row domain.
 */
template <ScalarKey Key>
class Index {
 public:
    virtual ~Index() = default;

    [[nodiscard]] virtual int64_t
    Count() const noexcept = 0;

    [[nodiscard]] virtual SearchCapabilities
    Caps() const noexcept = 0;

    // For planning only. Search still validates inputs and resource limits.
    [[nodiscard]] bool
    Supports(const Query<Key>& query) const noexcept {
        const auto caps = Caps();
        return std::visit(
            [&]<typename Q>(const Q& q) {
                if constexpr (std::same_as<Q, In<Key>>)
                    return caps.in;
                else if constexpr (std::same_as<Q, Range<Key>>)
                    return caps.range;
                else if constexpr (std::same_as<Q, NumericRange>)
                    return caps.numeric_range;
                else if constexpr (std::same_as<Q, Pattern>)
                    return caps.pattern;
                else if constexpr (std::same_as<Q, PrefixedUtf8Pattern>)
                    return caps.prefixed_utf8_pattern;
                else if constexpr (std::same_as<Q, Fuzzy>)
                    return caps.fuzzy;
                else if constexpr (std::same_as<Q, Match>)
                    return caps.match;
                else {
                    static_assert(std::same_as<Q, Phrase>);
                    return caps.phrase &&
                           (q.terms.size() <= 1 || caps.positions);
                }
            },
            query);
    }

    // Absent when omitted at build or open. The returned view borrows this index.
    [[nodiscard]] virtual std::optional<ValidityView>
    Validity() const noexcept = 0;

    [[nodiscard]] virtual Result<Searcher<Key>>
    CreateSearcher(milvus::OpContext* context,
                   const SearchConfig& config = {}) const noexcept = 0;
};

}  // namespace avocet
