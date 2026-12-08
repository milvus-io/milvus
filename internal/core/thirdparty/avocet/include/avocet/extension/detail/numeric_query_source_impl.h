// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/numeric_query_source.h"

namespace avocet::detail {
template <class Reader>
NumericQuerySource
NumericQuerySource::Bind(const Reader& reader) {
    constexpr auto in = []<NumericKey Key>() -> InFunction<Key> {
        return [](const void* value,
                  std::span<const Key> keys,
                  std::span<uint64_t> bitmap,
                  milvus::OpContext* context,
                  std::pmr::memory_resource* memory) {
            const auto& index = *static_cast<const Reader*>(value);
            if constexpr (requires {
                              index.template Union<Key>(
                                  keys, bitmap, context, memory);
                          }) {
                index.template Union<Key>(keys, bitmap, context, memory);
            } else {
                index.template Union<Key>(keys, bitmap, context);
            }
        };
    };
    static constexpr Operations operations{
        {in.template operator()<bool>(),
         in.template operator()<int8_t>(),
         in.template operator()<int16_t>(),
         in.template operator()<int32_t>(),
         in.template operator()<int64_t>(),
         in.template operator()<float>(),
         in.template operator()<double>()},
        [](const void* value,
           const avocet::Range<int64_t>& range,
           std::span<uint64_t> bitmap,
           milvus::OpContext* context,
           std::pmr::memory_resource* memory) {
            const auto& index = *static_cast<const Reader*>(value);
            index.UnionRange(range, bitmap, context, memory);
        }};
    return {&reader, reader.DocumentCount(), operations};
}
}  // namespace avocet::detail
