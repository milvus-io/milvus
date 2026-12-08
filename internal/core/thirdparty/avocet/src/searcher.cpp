// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/searcher.h"

#include <utility>
#include "capture.h"
#include "avocet/cancellation.h"
#include "common/EasyAssert.h"

namespace avocet {

template <ScalarKey Key>
Searcher<Key>::Searcher(std::shared_ptr<const void> owner,
                        std::unique_ptr<SearcherImpl<Key>> impl,
                        const milvus::OpContext* context)
    : owner_(std::move(owner)), impl_(std::move(impl)), context_(context) {
    if (!impl_)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet backend returned a null searcher");
}

template <ScalarKey Key>
Searcher<Key>::~Searcher() = default;

template <ScalarKey Key>
Searcher<Key>::Searcher(Searcher&&) noexcept = default;

template <ScalarKey Key>
Searcher<Key>&
Searcher<Key>::operator=(Searcher&& other) noexcept {
    if (this != &other) {
        impl_.reset();
        owner_ = std::move(other.owner_);
        impl_ = std::move(other.impl_);
        context_ = std::exchange(other.context_, nullptr);
    }
    return *this;
}

template <ScalarKey Key>
Result<void>
Searcher<Key>::Search(const Query<Key>& query,
                      BitmapCollector collector) noexcept {
    return avocet::detail::Capture([&] {
        if (!impl_)
            throw milvus::SegcoreError(milvus::UnexpectedError,
                                       "Avocet searcher has been moved from");
        avocet::CheckCancelled(context_);
        impl_->Search(query, collector);
    });
}

template <ScalarKey Key>
folly::coro::Task<Result<void>>
Searcher<Key>::SearchAsync(Query<Key> query, BitmapCollector collector) & {
    try {
        if (!impl_)
            throw milvus::SegcoreError(milvus::UnexpectedError,
                                       "Avocet searcher has been moved from");
        const auto token = co_await folly::coro::co_current_cancellation_token;
        avocet::CheckCancelled(context_);
        if (token.isCancellationRequested())
            detail::ThrowCancelled();
        co_await impl_->SearchAsync(query, collector);
        avocet::CheckCancelled(context_);
        if (token.isCancellationRequested())
            detail::ThrowCancelled();
        co_return folly::unit;
    } catch (...) {
        co_return avocet::detail::CurrentFailure();
    }
}

template class Searcher<bool>;
template class Searcher<int8_t>;
template class Searcher<int16_t>;
template class Searcher<int32_t>;
template class Searcher<int64_t>;
template class Searcher<float>;
template class Searcher<double>;
template class Searcher<Bytes>;
template class Searcher<Utf8>;

}  // namespace avocet
