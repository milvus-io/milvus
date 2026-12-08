// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>

#include "avocet/bitmap.h"
#include "avocet/inverted/components.h"
#include "avocet/inverted/query.h"
#include "avocet/inverted/types.h"
#include "avocet/properties.h"
#include "folly/coro/Task.h"

namespace arrow {
class Array;
}

namespace milvus {
struct OpContext;
}

namespace avocet {

template <inverted::InvertedKey Key>
class InvertedIndexView;
template <inverted::InvertedKey Key>
class InvertedIndex;
template <inverted::InvertedKey Key>
class InvertedIndexBuilder;
template <inverted::InvertedKey Key>
class InvertedIndexBuildResult;
namespace inverted {

template <inverted::InvertedKey Key>
class BuildResultImpl;
template <inverted::InvertedKey Key>
class BuilderImpl;
template <inverted::InvertedKey Key>
class IndexImpl;
template <inverted::InvertedKey Key>
class ViewImpl;
}  // namespace inverted

/** @brief Inspect persisted count and component formats before resource admission.
 * Reads a bounded directory prefix, checks
 * source bounds and declared component lengths, before opening component readers.
 * The host's stream may read larger encrypted slices. Sources/context are borrowed
 * for this call. This does not validate whole-component CRCs or backend metadata/payload contents;
 * OpenInvertedIndex must still validate the index before it can serve queries.
 */
[[nodiscard]] inverted::InvertedIndexInfo
InspectInvertedIndex(const inverted::ComponentSource& source,
                     milvus::OpContext* context);

/** @brief Await the same bounded inspection without synchronous source reads.
 * Owns the sources until completion; context is borrowed until the task finishes.
 * Explicit and inherited cancellation drain issued I/O before releasing buffers.
 * Host cipher callbacks and header validation still execute synchronously.
 * This does not validate full component CRCs or open the index.
 */
folly::coro::Task<inverted::InvertedIndexInfo>
InspectInvertedIndexAsync(inverted::ComponentSource source,
                          milvus::OpContext* context);

/** @brief Validate registered backend constraints against inspected component formats.
 * Performs no I/O or cache admission and freezes registration for Key. Unknown IDs
 * fail with Unsupported; a registered selection incompatible with the file fails
 * with ConfigInvalid. This does not validate component contents or checksums.
 */
template <inverted::InvertedKey Key>
void
ValidateInvertedIndexBackend(const inverted::InvertedIndexInfo& info,
                             const Properties& options);

/** @brief Open an index using its persisted layout and optional backend constraints.
 * Source and configuration are owned by the asynchronous operation. Context is
 * borrowed until it completes. An unavailable layout fails without fallback.
 */
template <inverted::InvertedKey Key>
folly::coro::Task<std::shared_ptr<InvertedIndex<Key>>>
OpenInvertedIndexAsync(inverted::ComponentSource source,
                       inverted::LoadConfig config,
                       milvus::OpContext* context);

template <inverted::InvertedKey Key>
[[nodiscard]] std::shared_ptr<InvertedIndex<Key>>
OpenInvertedIndex(inverted::ComponentSource source,
                  const inverted::LoadConfig& config,
                  milvus::OpContext* context);

/** @brief One request's query state and pins; execute serially on this View.
 * The context supplied to CreateView remains borrowed until destruction.
 */
template <inverted::InvertedKey Key>
class InvertedIndexView final {
 public:
    ~InvertedIndexView();
    InvertedIndexView(InvertedIndexView&&) noexcept;
    InvertedIndexView&
    operator=(InvertedIndexView&&) noexcept;
    InvertedIndexView(const InvertedIndexView&) = delete;
    InvertedIndexView&
    operator=(const InvertedIndexView&) = delete;

    /** @brief Execute a query. A moved-from view reports UnexpectedError. */
    void
    Execute(const inverted::Query<Key>& query,
            BitmapView output,
            ResultMode mode = ResultMode::Overwrite);

 private:
    friend class InvertedIndex<Key>;
    InvertedIndexView(std::shared_ptr<inverted::IndexImpl<Key>> owner,
                      std::unique_ptr<inverted::ViewImpl<Key>> view,
                      const milvus::OpContext* context);
    // Destroy the backend view before releasing its backing index.
    std::shared_ptr<inverted::IndexImpl<Key>> owner_;
    std::unique_ptr<inverted::ViewImpl<Key>> view_;
    const milvus::OpContext* context_;
};

/** @brief Immutable index resource shared by request-local Views. */
template <inverted::InvertedKey Key>
class InvertedIndex final {
 public:
    ~InvertedIndex();
    InvertedIndex(const InvertedIndex&) = delete;
    InvertedIndex&
    operator=(const InvertedIndex&) = delete;

    /** @brief Total rows, including rows with no indexed keys. */
    [[nodiscard]] int64_t
    Count() const noexcept;
    [[nodiscard]] uint64_t
    TermCount() const noexcept;
    [[nodiscard]] InvertedIndexView<Key>
    CreateView(milvus::OpContext* context,
               const Properties& search_options = {},
               const inverted::QueryConfig& config = {}) const;

 private:
    friend class InvertedIndexBuildResult<Key>;
    friend folly::coro::Task<std::shared_ptr<InvertedIndex<Key>>>
    OpenInvertedIndexAsync<Key>(inverted::ComponentSource,
                                inverted::LoadConfig,
                                milvus::OpContext*);
    friend std::shared_ptr<InvertedIndex<Key>>
    OpenInvertedIndex<Key>(inverted::ComponentSource,
                           const inverted::LoadConfig&,
                           milvus::OpContext*);
    explicit InvertedIndex(std::shared_ptr<inverted::IndexImpl<Key>> impl);
    std::shared_ptr<inverted::IndexImpl<Key>> impl_;
};

/** @brief Completed build result for hosts that only need to write components. */
class InvertedIndexBuildResultBase {
 public:
    virtual ~InvertedIndexBuildResultBase() = default;

    [[nodiscard]] virtual size_t
    MemoryUsage() const noexcept = 0;
    virtual void
    WriteComponents(const inverted::ComponentWriter& writer,
                    milvus::OpContext* context) const = 0;
};

/** @brief Completed build; write repeatedly or consume once into an Index. */
template <inverted::InvertedKey Key>
class InvertedIndexBuildResult final : public InvertedIndexBuildResultBase {
 public:
    ~InvertedIndexBuildResult() override;
    InvertedIndexBuildResult(InvertedIndexBuildResult&&) noexcept;
    InvertedIndexBuildResult&
    operator=(InvertedIndexBuildResult&&) noexcept;
    InvertedIndexBuildResult(const InvertedIndexBuildResult&) = delete;
    InvertedIndexBuildResult&
    operator=(const InvertedIndexBuildResult&) = delete;

    [[nodiscard]] size_t
    MemoryUsage() const noexcept override;
    void
    WriteComponents(const inverted::ComponentWriter& writer,
                    milvus::OpContext* context) const override;
    // After cancellation checks, consumed even if the backend throws.
    [[nodiscard]] std::shared_ptr<InvertedIndex<Key>>
    IntoIndex(milvus::OpContext* context) &&;

 private:
    friend class InvertedIndexBuilder<Key>;
    explicit InvertedIndexBuildResult(
        std::unique_ptr<inverted::BuildResultImpl<Key>> impl);
    std::unique_ptr<inverted::BuildResultImpl<Key>> impl_;
};

/** @brief Sequential row ingestion; backend-specific build options are KV. */
template <inverted::InvertedKey Key>
class InvertedIndexBuilder final {
 public:
    InvertedIndexBuilder(const inverted::BuildSpec& spec,
                         const Properties& build_options);
    ~InvertedIndexBuilder();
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
     * Arrays and buffers are borrowed through this synchronous call; a backend
     * must own any data it retains. See docs/api.md for validation and IPC use.
     */
    void
    AddRows(const arrow::Array& rows, milvus::OpContext* context);
    // After cancellation checks, consumed even if the backend throws.
    [[nodiscard]] InvertedIndexBuildResult<Key>
    Finish(milvus::OpContext* context) &&;

 private:
    std::unique_ptr<inverted::BuilderImpl<Key>> impl_;
    bool with_positions_;
};

}  // namespace avocet
