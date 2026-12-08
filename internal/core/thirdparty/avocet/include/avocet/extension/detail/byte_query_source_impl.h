// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/byte_query_source.h"
#include "common/EasyAssert.h"

namespace avocet::detail {
template <class Reader>
ByteQuerySource
ByteQuerySource::Bind(const Reader& reader) {
    static constexpr Operations operations{
        [](const void* value,
           std::span<const std::string_view> keys,
           std::span<uint64_t> bitmap,
           milvus::OpContext* context,
           std::pmr::memory_resource* memory) {
            const auto& index = *static_cast<const Reader*>(value);
            index.Union(keys, bitmap, context, memory);
        },
        [](const void* value,
           std::span<const std::string_view> keys,
           std::span<uint64_t> bitmap,
           milvus::OpContext* context,
           std::pmr::memory_resource* memory) {
            const auto& index = *static_cast<const Reader*>(value);
            index.All(keys, bitmap, context, memory);
        },
        [](const void* value,
           std::span<const std::string_view> keys,
           std::span<uint64_t> bitmap,
           MatchCounter& counts,
           milvus::OpContext* context,
           std::pmr::memory_resource* memory) {
            const auto& index = *static_cast<const Reader*>(value);
            index.Match(keys, bitmap, counts, context, memory);
        },
        [](const void* value,
           const avocet::Range<std::string_view>& range,
           std::span<uint64_t> bitmap,
           milvus::OpContext* context,
           const KeyFilter& filter,
           PrefixFilter prefix_filter,
           std::pmr::memory_resource* memory) {
            const auto& index = *static_cast<const Reader*>(value);
            if constexpr (requires {
                              index.UnionRange(range,
                                               bitmap,
                                               context,
                                               filter,
                                               prefix_filter,
                                               memory);
                          })
                index.UnionRange(
                    range, bitmap, context, filter, prefix_filter, memory);
            else
                index.UnionRange(range, bitmap, context, filter, memory);
        },
        [](const void* value,
           std::span<const std::string_view> keys,
           PhraseMatcher& matcher,
           std::span<uint64_t> bitmap,
           std::optional<BitmapView> candidates,
           milvus::OpContext* context) {
            const auto& index = *static_cast<const Reader*>(value);
            index.Phrase(keys, matcher, bitmap, candidates, context);
        },
        [](const void* value,
           std::span<const LevenshteinAutomaton> automata,
           std::span<uint64_t> bitmap,
           milvus::OpContext* context,
           std::pmr::memory_resource* memory) {
            const auto& index = *static_cast<const Reader*>(value);
            if constexpr (requires {
                              index.Intersect(
                                  automata, bitmap, context, memory);
                          }) {
                index.Intersect(automata, bitmap, context, memory);
            } else {
                throw milvus::SegcoreError(
                    milvus::Unsupported,
                    "Avocet byte reader does not support "
                    "automaton intersection");
            }
        },
    };
    const bool supports_intersection = [&] {
        if constexpr (requires { reader.SupportsIntersection(); })
            return reader.SupportsIntersection();
        else
            return false;
    }();
    return {&reader,
            reader.DocumentCount(),
            reader.KeyType(),
            reader.HasPositions(),
            supports_intersection,
            operations};
}
}  // namespace avocet::detail
