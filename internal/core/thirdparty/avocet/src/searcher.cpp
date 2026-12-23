// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/index.h"

#include "capture.h"
#include "avocet/cancellation.h"

namespace avocet {
namespace {

void
CheckOutput(const BitmapCollector& collector, int64_t rows) {
    const auto& output = collector.output;
    if (rows < 0)
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet index returned a negative row count");
    if (!std::cmp_equal(output.bit_count, rows) ||
        output.bit_count > SIZE_MAX - output.bit_offset)
        throw milvus::SegcoreError(milvus::InvalidParameter,
                                   "Invalid Avocet output bitmap extent");
    const auto end = output.bit_offset + output.bit_count;
    if (end / 64 + (end % 64 != 0) > output.words.size())
        throw milvus::SegcoreError(milvus::InvalidParameter,
                                   "Avocet output bitmap is too short");
}

}  // namespace

template <ScalarKey Key>
Result<void>
Searcher<Key>::Search(const InvertedQuery<Key>& query,
                      BitmapCollector collector) noexcept {
    return avocet::internal::Capture([&] {
        internal::CheckCancelled(context_);
        CheckOutput(collector, rows_);
        DoSearch(query, collector);
    });
}

template <ScalarKey Key>
Result<uint64_t>
Searcher<Key>::Search(const InvertedQuery<Key>& query,
                      std::same_as<CountCollector> auto) noexcept {
    return avocet::internal::Capture([&] {
        internal::CheckCancelled(context_);
        return DoCount(query);
    });
}

template <ScalarKey Key>
uint64_t
Searcher<Key>::DoCount(const InvertedQuery<Key>&) {
    throw milvus::SegcoreError(milvus::Unsupported,
                               "Avocet searcher does not support counting");
}

namespace {
void
CheckRequest(const milvus::OpContext* context,
             const folly::CancellationToken& token) {
    internal::CheckCancelled(context);
    if (token.isCancellationRequested())
        internal::ThrowCancelled();
}
}  // namespace

template <ScalarKey Key>
folly::coro::Task<Result<void>>
Searcher<Key>::SearchAsync(InvertedQuery<Key> query,
                           BitmapCollector collector) & {
    try {
        const auto token = co_await folly::coro::co_current_cancellation_token;
        CheckRequest(context_, token);
        CheckOutput(collector, rows_);
        co_await DoSearchAsync(query, collector);
        CheckRequest(context_, token);
        co_return folly::unit;
    } catch (...) {
        co_return avocet::internal::CurrentFailure();
    }
}

template <ScalarKey Key>
folly::coro::Task<Result<uint64_t>>
Searcher<Key>::SearchAsync(InvertedQuery<Key> query,
                           std::same_as<CountCollector> auto) & {
    try {
        const auto token = co_await folly::coro::co_current_cancellation_token;
        CheckRequest(context_, token);
        const auto count = co_await DoCountAsync(query);
        CheckRequest(context_, token);
        co_return count;
    } catch (...) {
        co_return avocet::internal::CurrentFailure();
    }
}

#define AVOCET_INSTANTIATE_SEARCHER(Key)                                       \
    template class Searcher<Key>;                                              \
    template Result<uint64_t> Searcher<Key>::Search(const InvertedQuery<Key>&, \
                                                    CountCollector) noexcept;  \
    template folly::coro::Task<Result<uint64_t>> Searcher<Key>::SearchAsync(   \
        InvertedQuery<Key>, CountCollector)&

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
