// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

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

namespace avocet::inverted {

/** @brief Backend-owned request state; the facade retains its IndexImpl owner. */
template <InvertedKey Key>
class ViewImpl {
 public:
    virtual ~ViewImpl() = default;
    virtual void
    Execute(const Query<Key>& query, BitmapView output, ResultMode mode) = 0;
};

/** @brief Backend-owned immutable index; each View may be used by one request. */
template <InvertedKey Key>
class IndexImpl {
 public:
    virtual ~IndexImpl() = default;
    [[nodiscard]] virtual int64_t
    Count() const noexcept = 0;
    [[nodiscard]] virtual uint64_t
    TermCount() const noexcept = 0;
    [[nodiscard]] virtual std::unique_ptr<ViewImpl<Key>>
    CreateView(milvus::OpContext* context,
               const Properties& search_options,
               const QueryConfig& config) const = 0;
};

/** @brief Backend-owned result; the facade consumes it before calling IntoIndex. */
template <InvertedKey Key>
class BuildResultImpl {
 public:
    virtual ~BuildResultImpl() = default;
    [[nodiscard]] virtual size_t
    MemoryUsage() const noexcept = 0;
    virtual void
    WriteComponents(const ComponentWriter& writer,
                    milvus::OpContext* context) const = 0;
    [[nodiscard]] virtual std::shared_ptr<IndexImpl<Key>>
    IntoIndex(milvus::OpContext* context) && = 0;
};

/** @brief Backend-owned sequential input and one-shot finish.
 * The facade validates Arrow types, buffers and position shape before AddRows.
 * Backends enforce total document counts, format constraints and resource limits,
 * and check cancellation during their work. Finish is not retried after dispatch.
 */
template <InvertedKey Key>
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
template <InvertedKey Key>
class InvertedBackend {
 public:
    virtual ~InvertedBackend() = default;
    [[nodiscard]] virtual std::unique_ptr<BuilderImpl<Key>>
    CreateBuilder(const BuildSpec& spec,
                  const Properties& build_options) const = 0;
    [[nodiscard]] virtual bool
    Supports(const InvertedIndexInfo& info) const noexcept = 0;
    [[nodiscard]] virtual std::shared_ptr<IndexImpl<Key>>
    Open(ComponentSource source,
         const LoadConfig& config,
         milvus::OpContext* context) const = 0;
    virtual folly::coro::Task<std::shared_ptr<IndexImpl<Key>>>
    OpenAsync(ComponentSource source,
              LoadConfig config,
              milvus::OpContext* context) const = 0;
};

/** @brief Register before the first build/open for this Key; no unregister. */
template <InvertedKey Key>
void
RegisterInvertedBackend(std::string id,
                        std::shared_ptr<const InvertedBackend<Key>> backend);

}  // namespace avocet::inverted
