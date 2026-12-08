// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <span>
#include <type_traits>
#include <vector>
#include <variant>

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
/** @brief Request-local saturated clause counts, for thresholds >= 2.
 * Add requires a validated document coordinate and returns true only when the
 * threshold is first reached. Weight is query-clause multiplicity, not term
 * frequency in a document. Separate counters are independent; one is serial.
 * A threshold of two uses two bits per document; larger thresholds use the
 * smallest byte-addressable integer that can hold the saturated count.
 */
class MatchCounter {
 public:
    MatchCounter(
        size_t documents,
        uint32_t minimum,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    MatchCounter(MatchCounter&&) noexcept = default;
    MatchCounter(const MatchCounter&) = delete;
    MatchCounter&
    operator=(const MatchCounter&) = delete;

    /** @brief OR newly reached thresholds into the query's result bitmap.
     * Documents are validated, strictly increasing docIDs from one posting
     * batch; bitmap covers the counter's document domain. Does not allocate.
     */
    void
    Collect(std::span<const uint32_t> documents,
            uint32_t weight,
            std::span<uint64_t> bitmap) noexcept;

    bool
    Add(uint32_t document, uint32_t weight) noexcept {
        return std::visit(
            [&](auto& counts) {
                using Count =
                    typename std::remove_cvref_t<decltype(counts)>::value_type;
                if constexpr (std::is_same_v<Count, uint64_t>) {
                    const auto offset = (document / 64) * 2;
                    auto* const word = counts.data() + offset;
                    auto& seen = word[0];
                    auto& reached = word[1];
                    const auto mask = uint64_t{1} << (document % 64);
                    if (!weight || (reached & mask))
                        return false;

                    const bool matched = weight >= 2 || (seen & mask);
                    seen |= mask;
                    if (matched)
                        reached |= mask;
                    return matched;
                } else {
                    auto& count = counts[document];
                    if (count == minimum_)
                        return false;
                    if (weight >= minimum_ - count) {
                        count = minimum_;
                        return true;
                    }
                    count += weight;
                    return false;
                }
            },
            counts_);
    }

 private:
    const uint32_t minimum_;

    // The uint64 alternative stores adjacent seen/reached words per 64 rows.
    // Scalar elements let vector::resize use bulk zeroing for this packed state.
    std::variant<std::pmr::vector<uint8_t>,
                 std::pmr::vector<uint16_t>,
                 std::pmr::vector<uint32_t>,
                 std::pmr::vector<uint64_t>>
        counts_;
};
}  // namespace avocet::detail

namespace avocet::extension {
using detail::MatchCounter;
}  // namespace avocet::extension
