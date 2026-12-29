// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <utility>

#include "avocet/config.h"
#include "avocet/directory.h"
#include "avocet/collector.h"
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

/** @brief Common ownership for immutable indexes of different families.
 * Keep the family type when opening or building an index for queries.
 */
class Index {
 public:
    virtual ~Index() = default;
    Index(const Index&) = delete;
    Index&
    operator=(const Index&) = delete;

 protected:
    Index() = default;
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

    /** @brief Finalize the declared number of rows once.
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

    /** @brief Write logical files from the same finished build. Retry with
     * a fresh directory. Families without directory support return Unsupported.
     */
    [[nodiscard]] virtual Result<WrittenDirectory>
    WriteTo(WriteDirectory& directory,
            milvus::OpContext* context) const noexcept;
};

/** @brief A writer that can transfer a finished build to an immutable index. */
template <class I>
class IndexWriter : public IndexWriterBase {
 public:
    /** @brief Transfer the finished build for immediate search.
     * Cancellation before dispatch preserves the build. Dispatch consumes it
     * even if opening the index fails.
     */
    [[nodiscard]] virtual Result<std::shared_ptr<I>>
    IntoIndex(milvus::OpContext* context) && noexcept = 0;
};

/** @brief Check the writer and request interface of one complete family.
 * Each family chooses its writer configuration and query type. Loading is checked separately.
 */
template <class I>
concept IndexContract =
    std::derived_from<I, Index> &&
    std::derived_from<typename I::Writer, IndexWriter<I>> &&
    requires(const I& index,
             const typename I::Writer::Config& build,
             const SearchConfig& search,
             milvus::OpContext* context,
             typename I::Searcher& request,
             const typename I::Query& query,
             BitmapCollector bitmap) {
        {
            I::Writer::Create(build)
        } noexcept -> std::same_as<Result<std::unique_ptr<typename I::Writer>>>;
        {
            index.CreateSearcher(context, search)
        } noexcept
            -> std::same_as<Result<std::unique_ptr<typename I::Searcher>>>;
        {
            request.Search(query, bitmap)
        } noexcept -> std::same_as<Result<void>>;
        {
            request.Search(query, CountCollector{})
        } noexcept -> std::same_as<Result<uint64_t>>;
        {
            request.SearchAsync(query, bitmap)
        } -> std::same_as<folly::coro::Task<Result<void>>>;
        {
            request.SearchAsync(query, CountCollector{})
        } -> std::same_as<folly::coro::Task<Result<uint64_t>>>;
    } &&
    (!requires(typename I::Searcher&& temporary,
               const typename I::Query& query,
               BitmapCollector bitmap) {
        std::move(temporary).SearchAsync(query, bitmap);
    }) &&
    (!requires(typename I::Searcher&& temporary,
               const typename I::Query& query) {
        std::move(temporary).SearchAsync(query, CountCollector{});
    });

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
