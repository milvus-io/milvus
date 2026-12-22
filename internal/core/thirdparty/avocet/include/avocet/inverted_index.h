// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>

#include "avocet/index.h"

namespace avocet {

namespace internal {
class RowValidity;
}  // namespace internal

namespace inverted {
template <ScalarKey Key>
class BuildResult;
}  // namespace inverted

template <ScalarKey Key>
class InvertedIndex;
template <ScalarKey Key>
class InvertedIndexBuilder;

/** @brief Request state that pins its inverted index through destruction.
 * Backends implement DoSearch for bitmaps and may add DoCount for counts.
 * Override the corresponding async hooks for reads that suspend.
 */
template <ScalarKey Key>
class InvertedSearcher : public Searcher<Key> {
 protected:
    InvertedSearcher(const InvertedIndex<Key>& index,
                     milvus::OpContext* context)
        : Searcher<Key>(context, index.Count()),
          index_(index.shared_from_this()) {
    }

 private:
    std::shared_ptr<const InvertedIndex<Key>> index_;
};

/** @brief Immutable inverted index. Backends implement the index directly. */
template <ScalarKey Key>
class InvertedIndex : public Index<Key>,
                      public std::enable_shared_from_this<InvertedIndex<Key>> {
 public:
    using Builder = InvertedIndexBuilder<Key>;
    using BuildResult = avocet::BuildResult<Key>;
    using Searcher = InvertedSearcher<Key>;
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
    InvertedIndex(const InvertedIndex&) = delete;
    InvertedIndex&
    operator=(const InvertedIndex&) = delete;

    /** @brief Number of distinct terms in the dictionary. */
    [[nodiscard]] virtual uint64_t
    TermCount() const noexcept = 0;

    [[nodiscard]] std::optional<ValidityView>
    Validity() const noexcept final;

    [[nodiscard]] Result<std::unique_ptr<avocet::Searcher<Key>>>
    CreateSearcher(milvus::OpContext* context,
                   const SearchConfig& config = {}) const noexcept final;

 protected:
    InvertedIndex();

    virtual std::unique_ptr<Searcher>
    DoCreateSearcher(milvus::OpContext* context,
                     const SearchConfig& config) const = 0;

 private:
    friend class inverted::BuildResult<Key>;

    static std::shared_ptr<InvertedIndex>
    AttachValidity(std::shared_ptr<InvertedIndex> index,
                   std::unique_ptr<internal::RowValidity> validity);

    std::unique_ptr<internal::RowValidity> validity_;
};

/** @brief Sequential row ingestion with shared validation and recovery rules. */
template <ScalarKey Key>
class InvertedIndexBuilder : public IndexBuilder<Key> {
 public:
    /** @brief Borrow config during creation. Only Utf8 supports positions. */
    [[nodiscard]] static Result<std::unique_ptr<InvertedIndexBuilder>>
    Create(const BuildConfig& config) noexcept;
    ~InvertedIndexBuilder() override;

    [[nodiscard]] bool
    IsUsable() const noexcept final {
        return usable_;
    }

    /** @brief Append Arrow rows without changing their coordinates.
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
     * Preflight failures leave the builder usable. If backend append fails,
     * discard the builder and replay all batches with a new one.
     */
    [[nodiscard]] Result<void>
    AddRows(const arrow::Array& rows,
            milvus::OpContext* context) noexcept final;

    [[nodiscard]] Result<std::unique_ptr<BuildResult<Key>>>
    Finish(milvus::OpContext* context) && noexcept final;

 protected:
    // Forward the requested row count and position mode. Create verifies
    // the row domain before dispatch and attaches optional validity.
    InvertedIndexBuilder(uint64_t row_count, bool with_positions);
    // A throw from either hook invalidates the builder.
    virtual void
    DoAddRows(const arrow::Array& rows, milvus::OpContext* context) = 0;
    virtual std::unique_ptr<inverted::BuildResult<Key>>
    DoFinish(milvus::OpContext* context) && = 0;

 private:
    std::unique_ptr<internal::RowValidity> validity_;
    uint64_t remaining_rows_;
    bool with_positions_;
    bool usable_ = true;
};

}  // namespace avocet
