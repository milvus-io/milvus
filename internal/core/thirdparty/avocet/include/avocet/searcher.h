// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>

#include "avocet/result.h"
#include "folly/coro/Task.h"
#include "avocet/collectors/bitmap.h"
#include "avocet/query.h"

namespace milvus {
struct OpContext;
}

namespace avocet {

/** @brief Backend state for one request. Dispatch once per search. */
template <ScalarKey Key>
class SearcherImpl {
 public:
    virtual ~SearcherImpl() = default;

    virtual void
    Search(const Query<Key>& query, BitmapCollector collector) = 0;

    // In-memory implementations can finish inline. I/O backends can suspend.
    virtual folly::coro::Task<void>
    SearchAsync(const Query<Key>& query, BitmapCollector collector) {
        Search(query, collector);
        co_return;
    }
};

/** @brief Move-only request state. Run one search at a time.
 * The searcher pins its index resources. The context must outlive the searcher.
 */
template <ScalarKey Key>
class Searcher final {
 public:
    // Index implementations supply the owner of any resources borrowed by impl.
    Searcher(std::shared_ptr<const void> owner,
             std::unique_ptr<SearcherImpl<Key>> impl,
             const milvus::OpContext* context);
    ~Searcher();
    Searcher(Searcher&&) noexcept;
    Searcher&
    operator=(Searcher&&) noexcept;
    Searcher(const Searcher&) = delete;
    Searcher&
    operator=(const Searcher&) = delete;

    /** @brief Borrow the query and bitmap until return.
     * Discard partial output after cancellation or failure.
     */
    [[nodiscard]] Result<void>
    Search(const Query<Key>& query, BitmapCollector collector) noexcept;

    /** @brief The lazy task owns both descriptors. Keep this searcher stationary
     * and exclusively borrowed, and all referenced buffers live until completion.
     */
    [[nodiscard]] folly::coro::Task<Result<void>>
    SearchAsync(Query<Key> query, BitmapCollector collector) &;

 private:
    // Release request state before its backing resources, including on assignment.
    std::shared_ptr<const void> owner_;
    std::unique_ptr<SearcherImpl<Key>> impl_;
    const milvus::OpContext* context_;
};

}  // namespace avocet
