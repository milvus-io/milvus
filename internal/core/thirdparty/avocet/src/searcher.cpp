// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/index.h"

#include "capture.h"
#include "avocet/cancellation.h"

namespace avocet {

template <ScalarKey Key>
Result<void>
Searcher<Key>::Search(const Query<Key>& query,
                      BitmapCollector collector) noexcept {
    return avocet::detail::Capture([&] {
        avocet::CheckCancelled(context_);
        DoSearch(query, collector);
    });
}

template <ScalarKey Key>
Result<uint64_t>
Searcher<Key>::Search(const Query<Key>& query,
                      std::same_as<CountCollector> auto) noexcept {
    return avocet::detail::Capture([&] {
        avocet::CheckCancelled(context_);
        return DoCount(query);
    });
}

template <ScalarKey Key>
uint64_t
Searcher<Key>::DoCount(const Query<Key>&) {
    throw milvus::SegcoreError(milvus::Unsupported,
                               "Avocet searcher does not support counting");
}

namespace {
void
CheckRequest(const milvus::OpContext* context,
             const folly::CancellationToken& token) {
    avocet::CheckCancelled(context);
    if (token.isCancellationRequested())
        detail::ThrowCancelled();
}
}  // namespace

template <ScalarKey Key>
folly::coro::Task<Result<void>>
Searcher<Key>::SearchAsync(Query<Key> query, BitmapCollector collector) & {
    try {
        const auto token = co_await folly::coro::co_current_cancellation_token;
        CheckRequest(context_, token);
        co_await DoSearchAsync(query, collector);
        CheckRequest(context_, token);
        co_return folly::unit;
    } catch (...) {
        co_return avocet::detail::CurrentFailure();
    }
}

template <ScalarKey Key>
folly::coro::Task<Result<uint64_t>>
Searcher<Key>::SearchAsync(Query<Key> query,
                           std::same_as<CountCollector> auto) & {
    try {
        const auto token = co_await folly::coro::co_current_cancellation_token;
        CheckRequest(context_, token);
        const auto count = co_await DoCountAsync(query);
        CheckRequest(context_, token);
        co_return count;
    } catch (...) {
        co_return avocet::detail::CurrentFailure();
    }
}

#define AVOCET_INSTANTIATE_SEARCHER(Key)                                      \
    template class Searcher<Key>;                                             \
    template Result<uint64_t> Searcher<Key>::Search(const Query<Key>&,        \
                                                    CountCollector) noexcept; \
    template folly::coro::Task<Result<uint64_t>> Searcher<Key>::SearchAsync(  \
        Query<Key>, CountCollector)&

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
