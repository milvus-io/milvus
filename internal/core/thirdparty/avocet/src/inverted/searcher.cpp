// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/inverted_index.h"

#include "capture.h"
#include "search.h"

namespace avocet {

template <ScalarKey Key>
Result<void>
InvertedSearcher<Key>::Search(const InvertedQuery<Key>& query,
                              BitmapCollector collector) noexcept {
    return internal::Capture([&] {
        internal::CheckCancelled(context_);
        internal::CheckBitmapOutput(collector, rows_);
        DoSearch(query, collector);
    });
}

template <ScalarKey Key>
Result<uint64_t>
InvertedSearcher<Key>::Search(const InvertedQuery<Key>& query,
                              std::same_as<CountCollector> auto) noexcept {
    return internal::Capture([&] {
        internal::CheckCancelled(context_);
        return internal::CheckedHitCount(DoCount(query), rows_);
    });
}

template <ScalarKey Key>
uint64_t
InvertedSearcher<Key>::DoCount(const InvertedQuery<Key>&) {
    throw milvus::SegcoreError(milvus::Unsupported,
                               "Avocet searcher does not support counting");
}

template <ScalarKey Key>
folly::coro::Task<Result<void>>
InvertedSearcher<Key>::SearchAsync(InvertedQuery<Key> query,
                                   BitmapCollector collector) & {
    try {
        const auto token = co_await folly::coro::co_current_cancellation_token;
        internal::CheckSearchCancellation(context_, token);
        internal::CheckBitmapOutput(collector, rows_);
        co_await DoSearchAsync(query, collector);
        internal::CheckSearchCancellation(context_, token);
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
        internal::CheckSearchCancellation(context_, token);
        const auto count = co_await DoCountAsync(query);
        internal::CheckSearchCancellation(context_, token);
        co_return internal::CheckedHitCount(count, rows_);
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

AVOCET_INSTANTIATE_SEARCHER(bool);
AVOCET_INSTANTIATE_SEARCHER(int8_t);
AVOCET_INSTANTIATE_SEARCHER(int16_t);
AVOCET_INSTANTIATE_SEARCHER(int32_t);
AVOCET_INSTANTIATE_SEARCHER(int64_t);
AVOCET_INSTANTIATE_SEARCHER(float);
AVOCET_INSTANTIATE_SEARCHER(double);
AVOCET_INSTANTIATE_SEARCHER(Bytes);
AVOCET_INSTANTIATE_SEARCHER(Utf8);

#undef AVOCET_INSTANTIATE_SEARCHER

}  // namespace avocet
