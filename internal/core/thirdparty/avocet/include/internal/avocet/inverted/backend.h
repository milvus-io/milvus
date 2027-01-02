// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "avocet/inverted/component.h"
#include "avocet/inverted_index.h"

namespace avocet::inverted {

/** @brief Backend per-request search state pinned by InvertedSearcher.
 * Backends implement DoSearch and may add DoCount and asynchronous hooks.
 */
template <ScalarKey Key>
class Searcher {
 public:
    virtual ~Searcher() = default;
    Searcher(const Searcher&) = delete;
    Searcher&
    operator=(const Searcher&) = delete;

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

 protected:
    Searcher() = default;
};

/** @brief Backend immutable index state owned by InvertedIndex. */
template <ScalarKey Key>
class BackendIndex {
 public:
    virtual ~BackendIndex() = default;
    BackendIndex(const BackendIndex&) = delete;
    BackendIndex&
    operator=(const BackendIndex&) = delete;

    [[nodiscard]] virtual uint64_t
    Count() const noexcept = 0;

    [[nodiscard]] virtual InvertedCapabilities
    Caps() const noexcept = 0;

    [[nodiscard]] virtual uint64_t
    TermCount() const noexcept = 0;

    [[nodiscard]] virtual std::unique_ptr<Searcher<Key>>
    CreateSearcher(milvus::OpContext* context,
                   const SearchConfig& config) const = 0;

 protected:
    BackendIndex() = default;
};

/** @brief Encoded components owned by a finished writer. */
template <ScalarKey Key>
class BuildResult {
 public:
    virtual ~BuildResult() = default;
    virtual size_t
    PayloadBytes() const noexcept = 0;
    virtual ComponentStats
    Describe() const;
    virtual void
    WritePayload(const ComponentSink&, milvus::OpContext*) const = 0;
    virtual std::shared_ptr<BackendIndex<Key>>
    OpenBuilt(milvus::OpContext*) && = 0;
};

/** @brief Backend row encoder. The writer releases it at finalization. */
template <ScalarKey Key>
class Builder {
 public:
    virtual ~Builder() = default;
    virtual void
    AddRows(const arrow::Array& rows, milvus::OpContext* context) = 0;
    virtual std::unique_ptr<BuildResult<Key>>
    Finish(milvus::OpContext* context) && = 0;

    const uint64_t row_count;
    const bool with_positions;

 protected:
    Builder(uint64_t rows, bool positions)
        : row_count(rows), with_positions(positions) {
    }
};

/** @brief An inverted-index component composition and its execution workflow.
 * Owns component compatibility, KV validation and build/open/query orchestration.
 * Return a fresh object from each factory. The family attaches row validity
 * before publication. Implementations may share immutable component readers.
 * Hooks can throw. Use SegcoreError to retain a specific native error code.
 */
template <ScalarKey Key>
class Backend {
 public:
    virtual ~Backend() = default;

    [[nodiscard]] virtual std::unique_ptr<Builder<Key>>
    CreateBuilder(const InvertedBuildConfig& config) const = 0;

    [[nodiscard]] virtual bool
    Supports(const IndexInfo& info) const noexcept = 0;

    /** @brief Estimate one load without I/O or reservations. Report full
     * demand before group policies. Exclude separately admitted cache cells.
     * Backends without a reliable estimate report Unsupported.
     */
    [[nodiscard]] virtual LoadingResourceUsage
    EstimateResources(const ComponentStats&, const LoadConfig&) const;

    [[nodiscard]] virtual std::shared_ptr<BackendIndex<Key>>
    Open(Components source,
         const LoadConfig& config,
         milvus::OpContext* context) const = 0;

    virtual folly::coro::Task<std::shared_ptr<BackendIndex<Key>>>
    OpenAsync(Components source,
              LoadConfig config,
              milvus::OpContext* context) const = 0;
};

// In-tree backends register before the first build, estimate or open for Key.
template <ScalarKey Key>
[[nodiscard]] Result<void>
RegisterBackend(std::string id,
                std::shared_ptr<const Backend<Key>> backend) noexcept;

}  // namespace avocet::inverted
