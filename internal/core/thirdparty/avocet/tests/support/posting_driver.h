// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "posting/posting_reads.h"
#include "storage/query_batch.h"
#include <array>

namespace avocet::test {
// Test-side query driver: supply storage, budget and context explicitly; the
// production cursor only plans and decodes. Storage/context must match its factory.
inline std::optional<uint32_t>
ReadNext(detail::CachedStorage& storage,
         detail::CachedPostingCursor& cursor,
         uint64_t budget = 2 * detail::kSliceBytes,
         milvus::OpContext* context = nullptr) {
    while (true) {
        if (const auto document = cursor.NextBuffered())
            return document;

        const auto plan = cursor.PlanNext();
        if (!plan)
            return std::nullopt;
        cursor.DecodeGroup(
            plan->group,
            storage.Prepare(std::array{plan->range}, budget, context));
    }
}

inline std::optional<uint32_t>
ReadSeek(detail::CachedStorage& storage,
         detail::CachedPostingCursor& cursor,
         uint32_t target,
         uint64_t budget = 2 * detail::kSliceBytes,
         milvus::OpContext* context = nullptr) {
    if (const auto document = cursor.SeekBuffered(target))
        return document;

    const auto plan = cursor.PlanSeek(target);
    if (!plan)
        return std::nullopt;

    cursor.DecodeGroup(
        plan->group, storage.Prepare(std::array{plan->range}, budget, context));
    return cursor.SeekBuffered(target);
}
}  // namespace avocet::test
