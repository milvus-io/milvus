// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/inverted_index.h"

#include <utility>
#include <variant>

#include "arrow_input.h"
#include "avocet/cancellation.h"
#include "capture.h"
#include "common/EasyAssert.h"
#include "inverted/index_impl.h"
#include "scalar_key.h"
#include "search.h"

namespace avocet {
namespace {

void
CheckPatternKind(PatternKind kind) {
    switch (kind) {
        case PatternKind::Prefix:
        case PatternKind::Suffix:
        case PatternKind::Contains:
        case PatternKind::Like:
        case PatternKind::Regex:
            return;
        default:
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Invalid Avocet pattern kind");
    }
}

template <ScalarKey Key>
void
ValidateQuery(const InvertedIndex<Key>& index,
              const InvertedQuery<Key>& query,
              const milvus::OpContext* context,
              const folly::CancellationToken& token = {}) {
    const auto check_terms = [&](std::span<const std::string_view> terms) {
        if (!internal::IsValidUtf8(terms, context, token))
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Invalid UTF-8 in Avocet query");
    };
    const auto check_string = [&](std::string_view text) {
        check_terms({&text, 1});
    };
    std::visit(
        [&]<typename Q>(const Q& q) {
            if constexpr (std::same_as<Q, In<Key>>) {
                if constexpr (std::same_as<Key, Utf8>)
                    check_terms(q.values);
            } else if constexpr (std::same_as<Q, Range<Key>>) {
                if constexpr (std::same_as<Key, Utf8>) {
                    if (q.lower)
                        check_string(q.lower->value);
                    if (q.upper)
                        check_string(q.upper->value);
                }
            } else if constexpr (std::same_as<Q, NumericRange>) {
                return;
            } else if constexpr (std::same_as<Q, Pattern>) {
                CheckPatternKind(q.kind);
                if constexpr (std::same_as<Key, Utf8>)
                    check_string(q.value);
            } else if constexpr (std::same_as<Q, PrefixedUtf8Pattern>) {
                CheckPatternKind(q.pattern.kind);
                check_string(q.pattern.value);
            } else if constexpr (std::same_as<Q, Fuzzy>) {
                if (q.max_edit_distance > 2)
                    throw milvus::SegcoreError(
                        milvus::InvalidParameter,
                        "Avocet fuzzy edit distance must be at most 2");
                check_terms(q.terms);
            } else if constexpr (std::same_as<Q, Match>) {
                check_terms(q.terms);
            } else {
                static_assert(std::same_as<Q, Phrase>);
                if (q.terms.size() != q.offsets.size())
                    throw milvus::SegcoreError(
                        milvus::InvalidParameter,
                        "Avocet phrase terms and offsets must have equal length");
                check_terms(q.terms);
            }
        },
        query);
    if (!index.Supports(query))
        throw milvus::SegcoreError(milvus::Unsupported,
                                   "Avocet index does not support this query");
}

}  // namespace

template <ScalarKey Key>
InvertedSearcher<Key>::InvertedSearcher(std::unique_ptr<Impl> impl) noexcept
    : impl_(std::move(impl)) {
}

template <ScalarKey Key>
InvertedSearcher<Key>::~InvertedSearcher() = default;

template <ScalarKey Key>
Result<void>
InvertedSearcher<Key>::Search(const InvertedQuery<Key>& query,
                              BitmapCollector collector) noexcept {
    return internal::Capture([&] {
        internal::CheckCancelled(impl_->context);
        internal::CheckBitmapOutput(collector, impl_->rows);
        ValidateQuery(*impl_->index, query, impl_->context);
        internal::CheckCancelled(impl_->context);
        impl_->backend->DoSearch(query, collector);
        internal::CheckCancelled(impl_->context);
    });
}

template <ScalarKey Key>
Result<uint64_t>
InvertedSearcher<Key>::Search(const InvertedQuery<Key>& query,
                              std::same_as<CountCollector> auto) noexcept {
    return internal::Capture([&] {
        internal::CheckCancelled(impl_->context);
        ValidateQuery(*impl_->index, query, impl_->context);
        internal::CheckCancelled(impl_->context);
        const auto count = impl_->backend->DoCount(query);
        internal::CheckCancelled(impl_->context);
        return internal::CheckedHitCount(count, impl_->rows);
    });
}

template <ScalarKey Key>
folly::coro::Task<Result<void>>
InvertedSearcher<Key>::SearchAsync(InvertedQuery<Key> query,
                                   BitmapCollector collector) & {
    try {
        const auto token = co_await folly::coro::co_current_cancellation_token;
        internal::CheckCancelled(impl_->context, token);
        internal::CheckBitmapOutput(collector, impl_->rows);
        ValidateQuery(*impl_->index, query, impl_->context, token);
        internal::CheckCancelled(impl_->context, token);
        co_await impl_->backend->DoSearchAsync(query, collector);
        internal::CheckCancelled(impl_->context, token);
        co_return folly::unit;
    } catch (...) {
        co_return internal::CurrentFailure();
    }
}

template <ScalarKey Key>
folly::coro::Task<Result<uint64_t>>
InvertedSearcher<Key>::SearchAsync(InvertedQuery<Key> query,
                                   std::same_as<CountCollector> auto) & {
    try {
        const auto token = co_await folly::coro::co_current_cancellation_token;
        internal::CheckCancelled(impl_->context, token);
        ValidateQuery(*impl_->index, query, impl_->context, token);
        internal::CheckCancelled(impl_->context, token);
        const auto count = co_await impl_->backend->DoCountAsync(query);
        internal::CheckCancelled(impl_->context, token);
        co_return internal::CheckedHitCount(count, impl_->rows);
    } catch (...) {
        co_return internal::CurrentFailure();
    }
}

#define AVOCET_INSTANTIATE_SEARCHER(Key)                     \
    template class InvertedSearcher<Key>;                    \
    template Result<uint64_t> InvertedSearcher<Key>::Search( \
        const InvertedQuery<Key>&, CountCollector) noexcept; \
    template folly::coro::Task<Result<uint64_t>>             \
    InvertedSearcher<Key>::SearchAsync(InvertedQuery<Key>, CountCollector)&

AVOCET_FOR_EACH_SCALAR_KEY(AVOCET_INSTANTIATE_SEARCHER);

#undef AVOCET_INSTANTIATE_SEARCHER

}  // namespace avocet
