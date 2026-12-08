// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>
#include <string>

#include "avocet/inverted_types.h"

namespace avocet {

template <EngineKey Key>
class InvertedIndexView;
template <EngineKey Key>
class InvertedIndex;
template <EngineKey Key>
class InvertedIndexBuilder;
class IndexBuildResult;
namespace extension {
template <EngineKey Key>
class BuiltIndex;
}

/** @brief Validate registered backend constraints against inspected component formats.
 * Performs no I/O or cache admission and freezes registration for Key. Unknown IDs
 * fail with Unsupported; a registered selection incompatible with the file fails
 * with DataFormatBroken. This does not validate component contents or checksums.
 */
template <EngineKey Key>
void
ValidateInvertedIndexBackend(const InvertedIndexInfo& info,
                             const Properties& options);

/** @brief Open an index using its persisted layout and optional backend constraints.
 * Source and configuration are owned by the asynchronous operation. Context is
 * borrowed until it completes. An unavailable layout fails without fallback.
 */
template <EngineKey Key>
folly::coro::Task<std::shared_ptr<InvertedIndex<Key>>>
OpenInvertedIndexAsync(ComponentSource source,
                       LoadConfig config,
                       milvus::OpContext* context);

template <EngineKey Key>
std::shared_ptr<InvertedIndex<Key>>
OpenInvertedIndex(ComponentSource source,
                  const LoadConfig& config,
                  milvus::OpContext* context);

/** @brief One request's query state and pins; execute serially on this View. */
template <EngineKey Key>
class InvertedIndexView final {
 public:
    ~InvertedIndexView();
    InvertedIndexView(InvertedIndexView&&) noexcept;
    InvertedIndexView&
    operator=(InvertedIndexView&&) noexcept;
    InvertedIndexView(const InvertedIndexView&) = delete;
    InvertedIndexView&
    operator=(const InvertedIndexView&) = delete;

    void
    Execute(const Query<Key>& query,
            BitmapView output,
            ResultMode mode = ResultMode::Overwrite);

 private:
    friend class InvertedIndex<Key>;
    struct Impl;
    explicit InvertedIndexView(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

/** @brief Immutable index resource shared by request-local Views. */
template <EngineKey Key>
class InvertedIndex final {
 public:
    ~InvertedIndex();
    InvertedIndex(const InvertedIndex&) = delete;
    InvertedIndex&
    operator=(const InvertedIndex&) = delete;

    int64_t
    Count() const noexcept;
    uint64_t
    TermCount() const noexcept;
    std::unique_ptr<InvertedIndexView<Key>>
    CreateView(milvus::OpContext* context,
               const Properties& search_options = {},
               const QueryConfig& config = {}) const;

 private:
    friend class IndexBuildResult;
    friend folly::coro::Task<std::shared_ptr<InvertedIndex<Key>>>
    OpenInvertedIndexAsync<Key>(ComponentSource,
                                LoadConfig,
                                milvus::OpContext*);
    friend std::shared_ptr<InvertedIndex<Key>>
    OpenInvertedIndex<Key>(ComponentSource,
                           const LoadConfig&,
                           milvus::OpContext*);
    struct Impl;
    explicit InvertedIndex(std::shared_ptr<Impl> impl);
    std::shared_ptr<Impl> impl_;
};

/** @brief Completed build; write repeatedly or consume once into an Index. */
class IndexBuildResult final {
 public:
    ~IndexBuildResult();
    IndexBuildResult(IndexBuildResult&&) noexcept;
    IndexBuildResult&
    operator=(IndexBuildResult&&) noexcept;
    IndexBuildResult(const IndexBuildResult&) = delete;
    IndexBuildResult&
    operator=(const IndexBuildResult&) = delete;

    size_t
    MemoryUsage() const noexcept;
    void
    WriteComponents(ComponentSink& sink, milvus::OpContext* context) const;
    void
    WriteComponents(const ComponentWriter& writer,
                    milvus::OpContext* context) const;
    template <EngineKey Key>
    std::shared_ptr<InvertedIndex<Key>>
    IntoIndex(milvus::OpContext* context) &&;

 private:
    template <EngineKey Key>
    friend class InvertedIndexBuilder;
    struct Impl;
    template <EngineKey Key>
    explicit IndexBuildResult(
        std::unique_ptr<extension::BuiltIndex<Key>> value);
    std::unique_ptr<Impl> impl_;
};

/** @brief Sequential document ingestion; backend-specific build options are KV. */
template <EngineKey Key>
class InvertedIndexBuilder final {
 public:
    InvertedIndexBuilder(const BuildSpec& spec,
                         const Properties& build_options);
    ~InvertedIndexBuilder();
    InvertedIndexBuilder(InvertedIndexBuilder&&) noexcept;
    InvertedIndexBuilder&
    operator=(InvertedIndexBuilder&&) noexcept;
    InvertedIndexBuilder(const InvertedIndexBuilder&) = delete;
    InvertedIndexBuilder&
    operator=(const InvertedIndexBuilder&) = delete;

    void
    AddDocuments(const DocumentBatch<Key>& batch, milvus::OpContext* context);
    IndexBuildResult
    Finish(milvus::OpContext* context) &&;

 private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace avocet
