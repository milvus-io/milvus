// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "position/position_reads.h"
#include <array>

namespace avocet::test {
// Destroy the reader before returning, exercising independent cursor ownership.
inline detail::CachedPositionCursor
OpenPositionCursor(detail::CachedStorage& storage,
                   uint64_t position_bytes,
                   const detail::ByteTermDescriptor& term,
                   uint64_t ordinal,
                   detail::Region group,
                   uint64_t budget,
                   milvus::OpContext* context) {
    detail::CachedPositionReader reader(
        storage, position_bytes, term, budget, context);
    return detail::PositionReads::Open(reader, ordinal, group);
}

// Test-side query driver. Storage, budget and context must match the factory.
inline std::optional<uint32_t>
ReadNext(detail::CachedStorage& storage,
         detail::CachedPositionCursor& cursor,
         uint64_t budget,
         milvus::OpContext* context) {
    while (true) {
        if (const auto value = cursor.NextBuffered())
            return value;

        const auto plan = cursor.PlanNext();
        if (!plan)
            return std::nullopt;
        cursor.DecodeGroup(
            plan->group,
            storage.Prepare(std::array{plan->range}, budget, context));
    }
}

// Factory-expression cursors remain alive for the complete read.
inline std::optional<uint32_t>
ReadNext(detail::CachedStorage& storage,
         detail::CachedPositionCursor&& cursor,
         uint64_t budget,
         milvus::OpContext* context) {
    return ReadNext(storage, cursor, budget, context);
}

// Copy the borrowed position before a later advance can replace decoder scratch.
inline std::optional<uint32_t>
ReadSeek(detail::CachedStorage& storage,
         detail::CachedPositionCursor& cursor,
         uint32_t target,
         uint64_t budget,
         milvus::OpContext* context) {
    if (const auto* value = cursor.SeekBuffered(target))
        return *value;

    const auto plan = cursor.PlanSeek(target);
    if (!plan)
        return std::nullopt;

    cursor.DecodeGroup(
        plan->group, storage.Prepare(std::array{plan->range}, budget, context));
    const auto* value = cursor.SeekBuffered(target);
    return value ? std::optional(*value) : std::nullopt;
}
}  // namespace avocet::test
