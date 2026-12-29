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

template <ScalarKey Key>
class InvertedIndex;
template <ScalarKey Key>
class InvertedIndexWriter;

/** @brief Inverted index requirements and host execution resources.
 * A backend must honor the requested semantics or reject them. Dictionary
 * formats, block sizes, spill strategies, concurrency and backend-specific
 * budgets belong in options. The writer forwards them unchanged.
 */
struct InvertedBuildConfig {
    // The inverted family accepts 0 through 2^32 rows (uint32_t row IDs).
    uint64_t row_count;
    // Require token positions even for an empty index.
    bool with_positions = false;
    std::shared_ptr<folly::Executor> build_executor;
    // Retain top-level Arrow validity independently of indexed keys.
    bool store_validity = false;
    Properties options;
};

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
 */
template <ScalarKey Key>
class InvertedSearcher final {
 public:
    // Opaque implementation defined only inside the library.
    struct Impl;

    ~InvertedSearcher();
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

 private:
    explicit InvertedSearcher(std::unique_ptr<Impl> impl) noexcept;

    std::unique_ptr<Impl> impl_;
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
    // The index stores positions, even if it has no rows.
    bool positions = false;
};

/** @brief Immutable inverted index shared across concurrent requests. */
template <ScalarKey Key>
class InvertedIndex final
    : public Index,
      public std::enable_shared_from_this<InvertedIndex<Key>> {
 public:
    // Opaque implementation defined only inside the library.
    struct Impl;

    using Writer = InvertedIndexWriter<Key>;
    using Searcher = InvertedSearcher<Key>;
    using Query = InvertedQuery<Key>;
    using Source = IndexFile;
    using DirectorySource = std::shared_ptr<const ReadDirectory>;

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

    /** @brief Resolve named streams from one immutable publication. The
     * asynchronous task owns the directory until open completes.
     */
    [[nodiscard]] static Result<std::shared_ptr<InvertedIndex>>
    Open(DirectorySource source,
         const LoadConfig& config,
         milvus::OpContext* context) noexcept;

    [[nodiscard]] static folly::coro::Task<
        Result<std::shared_ptr<InvertedIndex>>>
    OpenAsync(DirectorySource source,
              LoadConfig config,
              milvus::OpContext* context);

    ~InvertedIndex() override;

    /** @brief Number of input rows, including rows with no indexed keys. */
    [[nodiscard]] uint64_t
    Count() const noexcept;

    /** @brief Operations available on this open index. */
    [[nodiscard]] InvertedCapabilities
    Caps() const noexcept;

    /** @brief Check capabilities for planning. Search still validates inputs
     * and resource limits. Multi-term phrases also require stored positions.
     */
    [[nodiscard]] bool
    Supports(const Query& query) const noexcept;

    /** @brief Number of distinct terms in the dictionary. */
    [[nodiscard]] uint64_t
    TermCount() const noexcept;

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

 private:
    explicit InvertedIndex(std::unique_ptr<Impl> impl) noexcept;

    std::unique_ptr<Impl> impl_;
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
class InvertedIndexWriter final : public IndexWriter {
 public:
    using Config = InvertedBuildConfig;
    struct Impl;

    ~InvertedIndexWriter() override;
    InvertedIndexWriter(const InvertedIndexWriter&) = delete;
    InvertedIndexWriter&
    operator=(const InvertedIndexWriter&) = delete;

    [[nodiscard]] static Result<std::unique_ptr<InvertedIndexWriter>>
    Create(const Config& config) noexcept;

    [[nodiscard]] bool
    IsUsable() const noexcept override;
    [[nodiscard]] Result<void>
    AddRows(const arrow::Array& rows,
            milvus::OpContext* context) noexcept override;
    [[nodiscard]] Result<void>
    Finish(milvus::OpContext* context) & noexcept override;
    [[nodiscard]] size_t
    FinishedBytes() const noexcept override;
    [[nodiscard]] Result<WrittenIndex>
    WriteTo(milvus::OutputStream& output,
            milvus::OpContext* context,
            const FileKey* key = nullptr) const noexcept override;
    [[nodiscard]] Result<WrittenDirectory>
    WriteTo(WriteDirectory& directory,
            milvus::OpContext* context) const noexcept override;

    /** @brief Transfer the finished build for immediate search.
     * Cancellation before dispatch preserves the build. Dispatch consumes it
     * even if opening the index fails.
     */
    [[nodiscard]] Result<std::shared_ptr<InvertedIndex<Key>>>
    IntoIndex(milvus::OpContext* context) && noexcept;

 private:
    explicit InvertedIndexWriter(std::unique_ptr<Impl> impl) noexcept;

    std::unique_ptr<Impl> impl_;
};

}  // namespace avocet
