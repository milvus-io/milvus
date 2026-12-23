// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <variant>

#include "avocet/config.h"
#include "avocet/index_file.h"
#include "avocet/query.h"
#include "avocet/result.h"
#include "folly/coro/Task.h"

namespace arrow {
class Array;
}

namespace milvus {
struct OpContext;
}

namespace avocet {

/** @brief Borrow one validity bit per input row. Empty lists are valid.
 * Nested element validity and the interpretation of nulls belong to the host.
 */
class ValidityView {
 public:
    /** @brief Borrow a bitmap covering at least one bit per row. */
    [[nodiscard]] static Result<ValidityView>
    Create(std::span<const uint8_t> bitmap, uint64_t rows) noexcept;

    [[nodiscard]] uint64_t
    RowCount() const noexcept {
        return rows_;
    }

    [[nodiscard]] Result<bool>
    IsValid(uint64_t row) const noexcept;

    // Arrow bit order, low bit first. The bytes borrow the index.
    [[nodiscard]] std::span<const uint8_t>
    DenseBitmap() const noexcept {
        return bitmap_;
    }

 private:
    ValidityView(std::span<const uint8_t> bitmap, uint64_t rows) noexcept
        : bitmap_(bitmap), rows_(rows) {
    }

    std::span<const uint8_t> bitmap_;
    uint64_t rows_;
};

/** @brief Execute one query at a time with a borrowed request context.
 * Keep the searcher alive until the search completes. Moving its owning
 * unique_ptr does not move the searcher or invalidate a pending task.
 */
template <ScalarKey Key>
class Searcher {
 public:
    virtual ~Searcher() = default;
    Searcher(const Searcher&) = delete;
    Searcher&
    operator=(const Searcher&) = delete;

    /** @brief Borrow the query and bitmap until return.
     * Discard partial output after cancellation or failure.
     */
    [[nodiscard]] Result<void>
    Search(const Query<Key>& query, BitmapCollector collector) noexcept;

    /** @brief Count distinct hits. The result is available only on success. */
    [[nodiscard]] Result<uint64_t>
    Search(const Query<Key>& query, std::same_as<CountCollector> auto) noexcept;

    /** @brief The lazy task owns both descriptors. Keep the searcher and
     * referenced buffers alive and exclusively borrowed until completion.
     */
    [[nodiscard]] folly::coro::Task<Result<void>>
    SearchAsync(Query<Key> query, BitmapCollector collector) &;

    /** @brief Borrow the query buffers until the count completes. */
    [[nodiscard]] folly::coro::Task<Result<uint64_t>>
    SearchAsync(Query<Key> query, std::same_as<CountCollector> auto) &;

 protected:
    Searcher(const milvus::OpContext* context, int64_t rows)
        : context_(context), rows_(rows) {
    }

    virtual void
    DoSearch(const Query<Key>& query, BitmapCollector collector) = 0;

    // A backend that can suspend overrides this hook.
    virtual folly::coro::Task<void>
    DoSearchAsync(const Query<Key>& query, BitmapCollector collector) {
        DoSearch(query, collector);
        co_return;
    }

    // Backends without a count implementation report Unsupported.
    virtual uint64_t
    DoCount(const Query<Key>& query);

    virtual folly::coro::Task<uint64_t>
    DoCountAsync(const Query<Key>& query) {
        co_return DoCount(query);
    }

 private:
    const milvus::OpContext* context_;
    const int64_t rows_;
};

/** @brief Query families available on a particular open index.
 * Positions are only necessary for phrases with more than one term.
 */
struct SearchCapabilities {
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

/** @brief Immutable search interface. Writers and persistence belong to
 * individual index families. Row IDs always refer to the caller's row domain.
 */
template <ScalarKey Key>
class Index {
 public:
    virtual ~Index() = default;

    /** @brief Number of input rows, including rows with no indexed keys. */
    [[nodiscard]] virtual int64_t
    Count() const noexcept = 0;

    /** @brief Operations available on this open index. */
    [[nodiscard]] virtual SearchCapabilities
    Caps() const noexcept = 0;

    /** @brief Check capabilities for planning. Search still validates inputs
     * and resource limits. Multi-term phrases also require stored positions.
     */
    [[nodiscard]] bool
    Supports(const Query<Key>& query) const noexcept {
        const auto caps = Caps();
        return std::visit(
            [&]<typename Q>(const Q& q) {
                if constexpr (std::same_as<Q, In<Key>>)
                    return caps.in;
                else if constexpr (std::same_as<Q, Range<Key>>)
                    return caps.range;
                else if constexpr (std::same_as<Q, NumericRange>)
                    return caps.numeric_range;
                else if constexpr (std::same_as<Q, Pattern>)
                    return caps.pattern;
                else if constexpr (std::same_as<Q, PrefixedUtf8Pattern>)
                    return caps.prefixed_utf8_pattern;
                else if constexpr (std::same_as<Q, Fuzzy>)
                    return caps.fuzzy;
                else if constexpr (std::same_as<Q, Match>)
                    return caps.match;
                else {
                    static_assert(std::same_as<Q, Phrase>);
                    return caps.phrase &&
                           (q.terms.size() <= 1 || caps.positions);
                }
            },
            query);
    }

    /** @brief Borrow top-level row validity for the lifetime of this index.
     * Absence means validity was omitted at build or open.
     */
    [[nodiscard]] virtual std::optional<ValidityView>
    Validity() const noexcept = 0;

    /** @brief Create a searcher owned by one request.
     * The searcher retains its index resources and borrows context until
     * destruction. Use separate searchers for concurrent queries.
     */
    [[nodiscard]] virtual Result<std::unique_ptr<Searcher<Key>>>
    CreateSearcher(milvus::OpContext* context,
                   const SearchConfig& config = {}) const noexcept = 0;
};

/** @brief Own a batch build from the first row through serialization.
 * Use one operation at a time. After Finish, storage code can borrow the
 * writer without knowing its key type or index family.
 */
class IndexWriterBase {
 public:
    virtual ~IndexWriterBase() = default;

    /** @brief True while accepting rows or holding a finished build.
     * Check after failure to decide whether the operation can be retried.
     */
    [[nodiscard]] virtual bool
    IsUsable() const noexcept = 0;

    /** @brief Borrow one batch in row order. Validation failures permit retry.
     * A failed backend append requires replaying all rows on a new writer.
     */
    [[nodiscard]] virtual Result<void>
    AddRows(const arrow::Array& rows, milvus::OpContext* context) noexcept = 0;

    /** @brief Finalize exactly BuildConfig::row_count rows once.
     * Missing rows or cancellation before dispatch leave the writer open.
     * A backend failure invalidates it. Success enables WriteTo and IntoIndex.
     */
    [[nodiscard]] virtual Result<void>
    Finish(milvus::OpContext* context) & noexcept = 0;

    /** @brief Bytes in the finished build, including stored validity.
     * Returns zero before Finish and after consumption.
     */
    [[nodiscard]] virtual size_t
    MemoryUsage() const noexcept = 0;

    /** @brief Stream the finished build without consuming it.
     * Pass the file key for encrypted output. The stream and key are borrowed.
     * On failure discard the output and retry on a fresh stream.
     */
    [[nodiscard]] virtual Result<WrittenIndex>
    WriteTo(milvus::OutputStream& output,
            milvus::OpContext* context,
            const FileKey* key = nullptr) const noexcept = 0;
};

/** @brief A writer that can transfer a finished build to an immutable index. */
template <ScalarKey Key>
class IndexWriter : public IndexWriterBase {
 public:
    /** @brief Transfer the finished build for immediate search.
     * Cancellation before dispatch preserves the build. Dispatch consumes it
     * even if opening the index fails.
     */
    [[nodiscard]] virtual Result<std::shared_ptr<Index<Key>>>
    IntoIndex(milvus::OpContext* context) && noexcept = 0;
};

/** @brief Public types and factory of a scalar index family.
 * Check once per supported key after the family is complete. A family may
 * have several concrete implementations of each associated type.
 */
template <class I, class Key>
concept IndexContract =
    ScalarKey<Key> && std::derived_from<I, Index<Key>> &&
    std::derived_from<typename I::Writer, IndexWriter<Key>> &&
    std::derived_from<typename I::Searcher, Searcher<Key>> &&
    requires(const BuildConfig& config) {
        typename I::Source;
        {
            I::Writer::Create(config)
        } noexcept
            -> std::same_as<Result<std::unique_ptr<typename I::Writer>>>;
    };

/** @brief Estimate without I/O and support both synchronous and asynchronous
 * open from a family-specific source. Both return the same index type.
 */
template <class I>
concept LoadableIndex = requires(typename I::Source source,
                                 const Properties& metadata,
                                 const LoadConfig& config,
                                 milvus::OpContext* context) {
    {
        I::EstimateResources(metadata, config)
    } noexcept -> std::same_as<Result<LoadingResourceUsage>>;
    {
        I::Open(std::move(source), config, context)
    } noexcept -> std::same_as<Result<std::shared_ptr<I>>>;
    {
        I::OpenAsync(std::move(source), config, context)
    } -> std::same_as<folly::coro::Task<Result<std::shared_ptr<I>>>>;
};

}  // namespace avocet
