// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>

#include "avocet/build_config.h"
#include "avocet/index_builder.h"
#include "avocet/open_index.h"
#include "avocet/inverted/components.h"
#include "avocet/inverted/types.h"
#include "avocet/load_config.h"
#include "avocet/properties.h"
#include "folly/coro/Task.h"

namespace arrow {
class Array;
}

namespace milvus {
struct OpContext;
}

namespace avocet {

namespace inverted::detail {
class RowValidity;
}  // namespace inverted::detail

template <ScalarKey Key>
class InvertedIndex;
template <ScalarKey Key>
class InvertedIndexBuilder;
namespace inverted {
template <ScalarKey Key>
class BuildResultImpl;
template <ScalarKey Key>
class BuilderImpl;
template <ScalarKey Key>
class IndexImpl;
}  // namespace inverted

/** @brief Inspect persisted count and component formats before resource admission.
 * Reads a bounded directory prefix, checks
 * source bounds and declared component lengths, before opening component readers.
 * The host's stream may read larger encrypted slices. Sources/context are borrowed
 * for this call. This does not validate whole-component CRCs or backend metadata/payload contents;
 * OpenInvertedIndex must still validate the index before it can serve queries.
 */
[[nodiscard]] Result<inverted::InvertedIndexInfo>
InspectInvertedIndex(const inverted::IndexSource& source,
                     milvus::OpContext* context) noexcept;

/** @brief Await the same bounded inspection without synchronous source reads.
 * Owns the sources until completion; context is borrowed until the task finishes.
 * Explicit and inherited cancellation drain issued I/O before releasing buffers.
 * Host cipher callbacks and header validation still execute synchronously.
 * This does not validate full component CRCs or open the index.
 */
[[nodiscard]] folly::coro::Task<Result<inverted::InvertedIndexInfo>>
InspectInvertedIndexAsync(inverted::IndexSource source,
                          milvus::OpContext* context);

/** @brief Validate registered backend constraints against inspected component formats.
 * Performs no I/O or cache admission and freezes registration for Key. Unknown IDs
 * fail with Unsupported; a registered selection incompatible with the file fails
 * with ConfigInvalid. This does not validate component contents or checksums.
 */
template <ScalarKey Key>
[[nodiscard]] Result<void>
ValidateInvertedIndexBackend(const inverted::InvertedIndexInfo& info,
                             const Properties& options) noexcept;

/** @brief Open an index using its persisted layout and optional backend constraints.
 * Source and configuration are owned by the asynchronous operation. Context is
 * borrowed until it completes. An unavailable layout fails without fallback.
 */
template <ScalarKey Key>
[[nodiscard]] folly::coro::Task<Result<std::shared_ptr<InvertedIndex<Key>>>>
OpenInvertedIndexAsync(inverted::IndexSource source,
                       LoadConfig config,
                       milvus::OpContext* context);

template <ScalarKey Key>
[[nodiscard]] Result<std::shared_ptr<InvertedIndex<Key>>>
OpenInvertedIndex(inverted::IndexSource source,
                  const LoadConfig& config,
                  milvus::OpContext* context) noexcept;

/** @brief Immutable index resource shared by request-local searchers. */
template <ScalarKey Key>
class InvertedIndex final : public Index<Key> {
 public:
    ~InvertedIndex() override;
    InvertedIndex(const InvertedIndex&) = delete;
    InvertedIndex&
    operator=(const InvertedIndex&) = delete;

    /** @brief Total rows, including rows with no indexed keys. */
    [[nodiscard]] int64_t
    Count() const noexcept override;
    [[nodiscard]] SearchCapabilities
    Caps() const noexcept override;
    [[nodiscard]] uint64_t
    TermCount() const noexcept;

    // Absent when not stored or not supplied at open. Borrows this index.
    [[nodiscard]] std::optional<ValidityView>
    Validity() const noexcept override;

    [[nodiscard]] Result<Searcher<Key>>
    CreateSearcher(milvus::OpContext* context,
                   const SearchConfig& config = {}) const noexcept override;

 private:
    friend class inverted::BuildResultImpl<Key>;
    friend struct inverted::detail::InvertedLoader;

    InvertedIndex(std::shared_ptr<inverted::IndexImpl<Key>> impl,
                  std::unique_ptr<StoredValidity> validity);

    std::shared_ptr<inverted::IndexImpl<Key>> impl_;
    std::unique_ptr<StoredValidity> validity_;
};

/** @brief Sequential row ingestion. The builder borrows config during construction. */
template <ScalarKey Key>
class InvertedIndexBuilder final : public IndexBuilder<Key> {
 public:
    [[nodiscard]] static Result<InvertedIndexBuilder>
    Create(const BuildConfig& config) noexcept;
    ~InvertedIndexBuilder() override;

    [[nodiscard]] bool
    IsUsable() const noexcept override {
        return impl_ != nullptr;
    }

    InvertedIndexBuilder(InvertedIndexBuilder&&) noexcept;
    InvertedIndexBuilder&
    operator=(InvertedIndexBuilder&&) noexcept;
    InvertedIndexBuilder(const InvertedIndexBuilder&) = delete;
    InvertedIndexBuilder&
    operator=(const InvertedIndexBuilder&) = delete;

    /** @brief Append Arrow rows without changing their coordinates.
     * Numeric keys require the matching Arrow primitive type; Bytes accepts
     * Binary/LargeBinary and Utf8 accepts String/LargeString. List/LargeList
     * wraps multiple keys per row. With positions, Utf8 requires
     * List/LargeList<Struct<term: String/LargeString, position: UInt32>>.
     * Null scalar rows, null lists and empty lists occupy a row without keys;
     * null scalar list elements are skipped. Positioned tokens and their fields
     * must be non-null within valid rows. Preserve analyzer positions, including
     * gaps and duplicates; Avocet does not tokenize or normalize input.
     * Sliced arrays are accepted. Successful calls append consecutive row IDs.
     * All buffers, including nested fields, must be CPU-accessible. The backend
     * must retain or copy data it needs after this synchronous call.
     * Preflight failures leave the builder usable. If backend append fails,
     * discard the builder and replay all batches with a new one.
     */
    [[nodiscard]] Result<void>
    AddRows(const arrow::Array& rows,
            milvus::OpContext* context) noexcept override;

    // Cancellation and row count checks precede ownership transfer.
    // Once dispatched, Finish consumes the builder even if the backend throws.
    [[nodiscard]] Result<BuildResult<Key>>
    Finish(milvus::OpContext* context) && noexcept override;

 private:
    explicit InvertedIndexBuilder(const BuildConfig& config);

    std::unique_ptr<inverted::BuilderImpl<Key>> impl_;
    std::unique_ptr<inverted::detail::RowValidity> validity_;
    uint64_t expected_rows_;
    uint64_t appended_rows_ = 0;
    bool with_positions_;
};

}  // namespace avocet
