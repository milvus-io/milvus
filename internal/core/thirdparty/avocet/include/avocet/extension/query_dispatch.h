// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/inverted_types.h"
#include "avocet/extension/numeric_order.h"
#include "avocet/extension/numeric_query.h"
#include "avocet/extension/byte_query.h"
#include "common/EasyAssert.h"

namespace avocet::detail {
template <EngineKey Key>
using InvertedQueryExecutor =
    std::conditional_t<NumericKey<Key>, Int64QueryExecutor, ByteQueryExecutor>;

// Preserve public query semantics for built and opened component combinations.
template <EngineKey Key>
void
ExecuteInvertedQuery(InvertedQueryExecutor<Key>& executor,
                     const Query<Key>& query,
                     BitmapView output,
                     ResultMode mode) {
    std::visit(
        [&](const auto& value) {
            if constexpr (std::same_as<std::remove_cvref_t<decltype(value)>,
                                       In<Key>>) {
                if constexpr (NumericKey<Key>)
                    executor.template In<Key>(value.values, output, mode);
                else
                    executor.In(value.values, output, mode);
            } else if constexpr (std::same_as<
                                     std::remove_cvref_t<decltype(value)>,
                                     Pattern>) {
                if (value.kind == PatternKind::Prefix)
                    executor.Prefix(value.value, output, mode);
                else if (value.kind == PatternKind::Suffix ||
                         value.kind == PatternKind::Contains ||
                         value.kind == PatternKind::Like ||
                         value.kind == PatternKind::Regex)
                    executor.Filter(value, output, mode);
                else
                    throw milvus::SegcoreError(
                        milvus::UnexpectedError,
                        "Avocet pattern kind is invalid");
            } else if constexpr (std::same_as<
                                     std::remove_cvref_t<decltype(value)>,
                                     PrefixedUtf8Pattern>) {
                executor.Filter(value, output, mode);
            } else if constexpr (std::same_as<
                                     std::remove_cvref_t<decltype(value)>,
                                     Match>) {
                executor.Match(
                    value.terms, value.minimum_should_match, output, mode);
            } else if constexpr (std::same_as<
                                     std::remove_cvref_t<decltype(value)>,
                                     Fuzzy>) {
                executor.Fuzzy(
                    value.terms, value.max_edit_distance, output, mode);
            } else if constexpr (std::same_as<
                                     std::remove_cvref_t<decltype(value)>,
                                     Phrase>) {
                executor.Phrase(
                    value.terms, value.offsets, value.slop, output, mode);
            } else if constexpr (std::same_as<
                                     std::remove_cvref_t<decltype(value)>,
                                     NumericRange>) {
                if constexpr (std::floating_point<Key>)
                    executor.Range(
                        detail::ToFloat64KeyRange(value), output, mode);
                else
                    executor.Range(detail::ToInt64Range(value), output, mode);
            } else {
                using StoredKey = std::
                    conditional_t<NumericKey<Key>, int64_t, std::string_view>;
                Range<StoredKey> range;
                const auto encode = [](const auto& key) {
                    if constexpr (NumericKey<Key>)
                        return detail::ToOrderKey(key);
                    else
                        return key;
                };

                if (value.lower)
                    range.lower = RangeBound<StoredKey>{
                        encode(value.lower->value), value.lower->inclusive};
                if (value.upper)
                    range.upper = RangeBound<StoredKey>{
                        encode(value.upper->value), value.upper->inclusive};

                executor.Range(range, output, mode);
            }
        },
        query);
}
}  // namespace avocet::detail

namespace avocet::extension {
using detail::InvertedQueryExecutor;
using detail::ExecuteInvertedQuery;
}  // namespace avocet::extension
