// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <type_traits>
#include <variant>

#include "avocet/index.h"
#include "avocet/query.h"

namespace avocet {

namespace internal {
class RowValidity;
}  // namespace internal

namespace inverted {
template <ScalarKey Key>
class Writer;
}  // namespace inverted

template <ScalarKey Key>
class InvertedIndex;
template <ScalarKey Key>
class InvertedIndexWriter;

/** @brief Inverted queries borrow inputs until Search or SearchAsync completes. */
template <ScalarKey Key>
using InvertedQuery = std::conditional_t<
    NumericKey<Key>,
    std::variant<In<Key>, Range<Key>, NumericRange>,
    std::conditional_t<
        std::same_as<Key, Utf8>,
        std::variant<In<Key>, Range<Key>, Pattern, Fuzzy, Match, Phrase>,
        std::variant<In<Key>, Range<Key>, Pattern, PrefixedUtf8Pattern>>>;

/** @brief Execute one query at a time with a borrowed request context.
 * Pins its index until destruction. Keep the searcher alive through completion.
 * Backends implement DoSearch and may add DoCount and asynchronous hooks.
 */
template <ScalarKey Key>
class InvertedSearcher {
 public:
    virtual ~InvertedSearcher() = default;
    InvertedSearcher(const InvertedSearcher&) = delete;
    InvertedSearcher&
    operator=(const InvertedSearcher&) = delete;

    /** @brief Borrow the query and bitmap until return.
     * Discard partial output after cancellation or failure.
     */
    [[nodiscard]] Result<void>
    Search(const InvertedQuery<Key>& query, BitmapCollector collector) noexcept;

    /** @brief Count distinct hits. The result is available only on success. */
    [[nodiscard]] Result<uint64_t>
    Search(const InvertedQuery<Key>& query,
           std::same_as<CountCollector> auto) noexcept;

    /** @brief The lazy task owns both descriptors. Keep the searcher and
     * referenced buffers alive and exclusively borrowed until completion.
     */
    [[nodiscard]] folly::coro::Task<Result<void>>
    SearchAsync(InvertedQuery<Key> query, BitmapCollector collector) &;

    /** @brief Borrow the query buffers until the count completes. */
    [[nodiscard]] folly::coro::Task<Result<uint64_t>>
    SearchAsync(InvertedQuery<Key> query, std::same_as<CountCollector> auto) &;

 protected:
    InvertedSearcher(const InvertedIndex<Key>& index,
                     milvus::OpContext* context)
        : index_(index.shared_from_this()),
          context_(context),
          rows_(index.Count()) {
    }

    virtual void
    DoSearch(const InvertedQuery<Key>& query, BitmapCollector collector) = 0;

    // A backend that can suspend overrides this hook.
    virtual folly::coro::Task<void>
    DoSearchAsync(const InvertedQuery<Key>& query, BitmapCollector collector) {
        DoSearch(query, collector);
        co_return;
    }

    // Backends without a count implementation report Unsupported.
    virtual uint64_t
    DoCount(const InvertedQuery<Key>& query);

    virtual folly::coro::Task<uint64_t>
    DoCountAsync(const InvertedQuery<Key>& query) {
        co_return DoCount(query);
    }

 private:
    std::shared_ptr<const InvertedIndex<Key>> index_;
    const milvus::OpContext* context_;
    const int64_t rows_;
};

/** @brief Query families available on a particular open index.
 * Positions are only necessary for phrases with more than one term.
 */
struct InvertedCapabilities {
    bool in = false;
    bool range = false;
    bool numeric_range = false;
    bool pattern = false;
    bool prefixed_utf8_pattern = false;
    bool fuzzy = false;
    bool match = false;
    bool phrase = false;
    bool positions = false;
};

/** @brief Immutable inverted index. Backends implement the index directly. */
template <ScalarKey Key>
class InvertedIndex : public Index,
                      public std::enable_shared_from_this<InvertedIndex<Key>> {
 public:
    using Writer = InvertedIndexWriter<Key>;
    using Searcher = InvertedSearcher<Key>;
    using Query = InvertedQuery<Key>;
    using Source = IndexFile;

    /** @brief Estimate one load from saved metadata without I/O or reservations. */
    [[nodiscard]] static Result<LoadingResourceUsage>
    EstimateResources(const Properties& metadata,
                      const LoadConfig& config) noexcept;

    /** @brief Validate the directory and open the selected backend.
     * Use the same build and configuration as EstimateResources.
     */
    [[nodiscard]] static Result<std::shared_ptr<InvertedIndex>>
    Open(Source source,
         const LoadConfig& config,
         milvus::OpContext* context) noexcept;
    /** @brief The task owns its inputs and borrows context until completion. */
    [[nodiscard]] static folly::coro::Task<
        Result<std::shared_ptr<InvertedIndex>>>
    OpenAsync(Source source, LoadConfig config, milvus::OpContext* context);

    ~InvertedIndex() override;

    /** @brief Number of input rows, including rows with no indexed keys. */
    [[nodiscard]] virtual int64_t
    Count() const noexcept = 0;

    /** @brief Operations available on this open index. */
    [[nodiscard]] virtual InvertedCapabilities
    Caps() const noexcept = 0;

    /** @brief Check capabilities for planning. Search still validates inputs
     * and resource limits. Multi-term phrases also require stored positions.
     */
    [[nodiscard]] bool
    Supports(const Query& query) const noexcept;

    /** @brief Number of distinct terms in the dictionary. */
    [[nodiscard]] virtual uint64_t
    TermCount() const noexcept = 0;

    /** @brief Borrow row validity until the index is destroyed.
     * Absent when validity was omitted at build or open.
     */
    [[nodiscard]] std::optional<ValidityView>
    Validity() const noexcept;

    /** @brief Bind a request to this index and borrow context until destruction.
     * Use separate searchers for concurrent queries.
     */
    [[nodiscard]] Result<std::unique_ptr<Searcher>>
    CreateSearcher(milvus::OpContext* context,
                   const SearchConfig& config = {}) const noexcept;

 protected:
    InvertedIndex();

    virtual std::unique_ptr<Searcher>
    DoCreateSearcher(milvus::OpContext* context,
                     const SearchConfig& config) const = 0;

 private:
    friend class inverted::Writer<Key>;

    static std::shared_ptr<InvertedIndex>
    CheckAndAttachValidity(std::shared_ptr<InvertedIndex> index,
                           uint64_t expected_rows,
                           std::unique_ptr<internal::RowValidity> validity);

    std::unique_ptr<internal::RowValidity> validity_;
};

/** @brief Build an inverted index from consecutive Arrow batches.
 * Only Utf8 supports positions. Create borrows config for the call.
 *
 * Numeric keys require the matching Arrow primitive type. Bytes accepts
 * Binary/LargeBinary and Utf8 accepts String/LargeString. List/LargeList
 * wraps multiple keys per row. With positions, Utf8 requires
 * List/LargeList<Struct<term: String/LargeString, position: UInt32>>.
 * Null scalar rows, null lists and empty lists occupy a row without keys.
 * Null scalar list elements are skipped. Positioned tokens and their fields
 * must be non-null within valid rows. Preserve analyzer positions, including
 * gaps and duplicates. Avocet does not tokenize or normalize input.
 * Sliced arrays are accepted. Successful calls append consecutive row IDs.
 * All buffers, including nested fields, must be CPU-accessible. The backend
 * must retain or copy data it needs after this synchronous call.
 * Preflight failures leave the writer usable. If backend append fails,
 * discard the writer and replay all batches with a new one.
 */
template <ScalarKey Key>
class InvertedIndexWriter : public IndexWriter<InvertedIndex<Key>> {
 public:
    using Config = InvertedBuildConfig;

    [[nodiscard]] static Result<std::unique_ptr<InvertedIndexWriter>>
    Create(const Config& config) noexcept;
};

}  // namespace avocet
