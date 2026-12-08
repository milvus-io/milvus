// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <algorithm>
#include <memory_resource>
#include <vector>
#include "avocet/extension/detail/context.h"
#include "avocet/extension/detail/builtin/dictionary/inline/inline_numeric_terms.h"
#include "avocet/range.h"

namespace avocet::detail {
// Consume borrowed descriptors synchronously; the visitor chooses posting access.
template <class Predicate, class Visitor>
void
VisitInlineTerms(const InlineNumericTermsView& terms,
                 Predicate selected,
                 Visitor&& visit,
                 milvus::OpContext* context) {
    auto cursor = terms.Iterate();
    while (const auto term = cursor.Next()) {
        CheckCancelled(context);
        if (selected(term->key))
            visit(*term);
    }
}

// Query-key sorting uses the caller's scratch budget and lives only for this visit.
template <NumericKey Key, class Visitor>
void
VisitInlineMatches(const InlineNumericTermsView& terms,
                   std::span<const Key> keys,
                   Visitor&& visit,
                   milvus::OpContext* context,
                   std::pmr::memory_resource* memory) {
    if (keys.empty())
        return;
    if constexpr (std::same_as<Key, bool>) {
        uint8_t mask = 0;
        for (const auto value : keys) {
            CheckCancelled(context);
            mask |= 1u << value;
        }
        VisitInlineTerms(
            terms,
            [&](int64_t key) { return mask & (1u << key); },
            visit,
            context);
    } else {
        std::pmr::vector<int64_t> selected(memory);
        selected.reserve(keys.size());
        for (const auto value : keys) {
            CheckCancelled(context);
            selected.push_back(ToOrderKey(value));
        }
        size_t comparisons = 0;
        std::sort(selected.begin(), selected.end(), [&](int64_t a, int64_t b) {
            if (++comparisons % 4096 == 0)
                CheckCancelled(context);
            return a < b;
        });
        VisitInlineTerms(
            terms,
            [&](int64_t key) {
                return std::binary_search(
                    selected.begin(), selected.end(), key);
            },
            visit,
            context);
    }
}

template <class Visitor>
void
VisitInlineMatches(const InlineNumericTermsView& terms,
                   const avocet::Range<int64_t>& range,
                   Visitor&& visit,
                   milvus::OpContext* context,
                   std::pmr::memory_resource*) {
    VisitInlineTerms(
        terms,
        [&](int64_t key) {
            return (!range.lower || key > range.lower->value ||
                    (range.lower->inclusive && key == range.lower->value)) &&
                   (!range.upper || key < range.upper->value ||
                    (range.upper->inclusive && key == range.upper->value));
        },
        visit,
        context);
}
}  // namespace avocet::detail
