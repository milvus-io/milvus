// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

#include "avocet/build_config.h"
#include "avocet/build_result.h"
#include "avocet/inverted/components.h"
#include "avocet/inverted/types.h"
#include "avocet/load_config.h"
#include "folly/coro/Task.h"

namespace arrow {
class Array;
}

namespace milvus {
struct OpContext;
}

namespace avocet::inverted {

/** @brief Backend-owned immutable index; each searcher may be used by one request. */
template <ScalarKey Key>
class IndexImpl {
 public:
    virtual ~IndexImpl() = default;

    [[nodiscard]] virtual int64_t
    Count() const noexcept = 0;
    [[nodiscard]] virtual SearchCapabilities
    Caps() const noexcept = 0;
    [[nodiscard]] virtual uint64_t
    TermCount() const noexcept = 0;

    [[nodiscard]] virtual std::unique_ptr<SearcherImpl<Key>>
    CreateSearcher(milvus::OpContext* context,
                   const SearchConfig& config) const = 0;
};

/** @brief Backend-owned result; the facade consumes it before calling IntoIndex. */
template <ScalarKey Key>
class BuildResultImpl : public BuildResult<Key>::Impl {
 public:
    [[nodiscard]] virtual std::shared_ptr<IndexImpl<Key>>
    IntoIndex(milvus::OpContext* context) && = 0;

 private:
    std::shared_ptr<Index<Key>>
        Open(std::unique_ptr<StoredValidity> validity,
             milvus::OpContext* context) &&
        final;
};

/** @brief Backend-owned sequential input and one-shot finish.
 * The facade checks row counts, Arrow types, buffers and position shape.
 * Backends enforce format constraints and resource limits,
 * and check cancellation during their work. If AddRows throws, the facade
 * discards the builder. Finish is not retried after dispatch.
 */
template <ScalarKey Key>
class BuilderImpl {
 public:
    virtual ~BuilderImpl() = default;

    virtual void
    AddRows(const arrow::Array& rows, milvus::OpContext* context) = 0;

    [[nodiscard]] virtual std::unique_ptr<BuildResultImpl<Key>>
    Finish(milvus::OpContext* context) && = 0;
};

/** @brief An inverted-index component composition and its execution workflow.
 * Owns component compatibility, KV validation and build/open/query orchestration.
 * Facades share input and lifetime contracts, not a fixed internal pipeline.
 * This extension is specific to InvertedIndex, not a requirement for other indexes.
 */
template <ScalarKey Key>
class InvertedBackend {
 public:
    virtual ~InvertedBackend() = default;

    [[nodiscard]] virtual std::unique_ptr<BuilderImpl<Key>>
    CreateBuilder(const BuildConfig& config) const = 0;

    [[nodiscard]] virtual bool
    Supports(const InvertedIndexInfo& info) const noexcept = 0;

    [[nodiscard]] virtual std::shared_ptr<IndexImpl<Key>>
    Open(IndexSource source,
         const LoadConfig& config,
         milvus::OpContext* context) const = 0;

    virtual folly::coro::Task<std::shared_ptr<IndexImpl<Key>>>
    OpenAsync(IndexSource source,
              LoadConfig config,
              milvus::OpContext* context) const = 0;
};

/** @brief Register before the first build/open for this Key; no unregister. */
template <ScalarKey Key>
[[nodiscard]] Result<void>
RegisterInvertedBackend(
    std::string id,
    std::shared_ptr<const InvertedBackend<Key>> backend) noexcept;

}  // namespace avocet::inverted
