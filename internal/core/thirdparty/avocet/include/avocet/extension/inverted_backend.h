// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>
#include <string>

#include "avocet/inverted_index.h"

namespace avocet::extension {

/** @brief Backend-owned request state; the facade retains its Index owner. */
template <EngineKey Key>
class IndexView {
 public:
    virtual ~IndexView() = default;
    virtual void
    Execute(const Query<Key>& query, BitmapView output, ResultMode mode) = 0;
};

/** @brief Backend-owned immutable index; each View may be used by one request. */
template <EngineKey Key>
class Index {
 public:
    virtual ~Index() = default;
    virtual int64_t
    Count() const noexcept = 0;
    virtual uint64_t
    TermCount() const noexcept = 0;
    virtual std::unique_ptr<IndexView<Key>>
    CreateView(milvus::OpContext* context,
               const Properties& search_options,
               const QueryConfig& config) const = 0;
};

/** @brief Backend-owned result; IntoIndex may consume it after validation. */
template <EngineKey Key>
class BuiltIndex {
 public:
    virtual ~BuiltIndex() = default;
    virtual size_t
    MemoryUsage() const noexcept = 0;
    virtual void
    WriteComponents(ComponentSink& sink, milvus::OpContext* context) const = 0;
    virtual void
    WriteComponents(const ComponentWriter& writer,
                    milvus::OpContext* context) const = 0;
    virtual std::shared_ptr<Index<Key>>
    IntoIndex(milvus::OpContext* context) && = 0;
};

/** @brief Backend-owned sequential input and one-shot finish. */
template <EngineKey Key>
class Builder {
 public:
    virtual ~Builder() = default;
    virtual void
    AddDocuments(const DocumentBatch<Key>& batch,
                 milvus::OpContext* context) = 0;
    virtual std::unique_ptr<BuiltIndex<Key>>
    Finish(milvus::OpContext* context) && = 0;
};

/** @brief One compatible L3/L2/L1 composition, selected once per index. */
template <EngineKey Key>
class InvertedBackend {
 public:
    virtual ~InvertedBackend() = default;
    virtual std::unique_ptr<Builder<Key>>
    CreateBuilder(const BuildSpec& spec,
                  const Properties& build_options) const = 0;
    virtual bool
    Supports(const InvertedIndexInfo& info) const noexcept = 0;
    virtual std::shared_ptr<Index<Key>>
    Open(ComponentSource source,
         const LoadConfig& config,
         milvus::OpContext* context) const = 0;
    virtual folly::coro::Task<std::shared_ptr<Index<Key>>>
    OpenAsync(ComponentSource source,
              LoadConfig config,
              milvus::OpContext* context) const = 0;
};

/** @brief Register before the first build/open for this Key; no unregister. */
template <EngineKey Key>
void
RegisterInvertedBackend(std::string id,
                        std::shared_ptr<const InvertedBackend<Key>> backend);

}  // namespace avocet::extension
