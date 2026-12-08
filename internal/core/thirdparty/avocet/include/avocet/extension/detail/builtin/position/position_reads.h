// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/builtin/position/cached_positions.h"
#include <cstdint>
#include <memory_resource>
#include <optional>
#include <span>
#include <vector>

namespace avocet::detail {
/** @brief Query-owned reads for forward position cursors; owns no resources.
 * Borrows each cursor's storage/context/budget for the call. Single reads follow
 * a buffered miss. Batch targets/results follow cursor order and have equal size;
 * null targets skip without advancing. Cursors share storage/context/budget.
 * Each cursor retains independent pins; discard cursors/results after an error.
 */
struct PositionReads {
    // Prepare only the selected group header, retaining its independent pins.
    static void
    Prepare(CachedPositionReader& reader, uint64_t ordinal, Region group);

    // Requests follow reader order. Readers share storage/context/budget/memory.
    // Deduplicate header windows and split by budget, including prefix-extension rounds.
    static void
    PrepareBatch(std::span<CachedPositionReader> readers,
                 std::span<const CachedPositionReader::GroupRequest> requests);

    // Prepare headers/bodies and append cursors in clause order to empty output.
    // Cursors retain independent leases/decoded values. Discard partial state on error.
    static void
    OpenBatch(std::span<CachedPositionReader> readers,
              std::span<const CachedPositionReader::GroupRequest> requests,
              std::pmr::vector<CachedPositionCursor>& output);

    // ordinal is a posting rank; group is its term-relative range. Returned cursor owns its pins.
    static CachedPositionCursor
    Open(CachedPositionReader& reader, uint64_t ordinal, Region group);

    // Reject from validated header counts before preparing any body bytes.
    static std::optional<CachedPositionCursor>
    OpenIfAtLeast(CachedPositionReader& reader,
                  uint64_t ordinal,
                  Region group,
                  uint64_t minimum);
    std::optional<uint32_t>
    operator()(CachedPositionCursor& cursor, uint32_t target) const;
    void
    operator()(std::span<CachedPositionCursor> cursors,
               std::span<const std::optional<uint32_t>> targets,
               std::span<std::optional<uint32_t>> results,
               std::pmr::memory_resource& memory) const;

 private:
    // Replace the current header lease; the caller has reset its decoded views.
    static void
    ReadHeaderWindow(CachedPositionReader& reader, ByteRange window);

    // Header already validated; prepare any missing body and consume its lease.
    static CachedPositionCursor
    LoadDocument(CachedPositionReader& reader, uint64_t ordinal);
};
}  // namespace avocet::detail
