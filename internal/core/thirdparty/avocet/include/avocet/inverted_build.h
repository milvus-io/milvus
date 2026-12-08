// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "avocet/inverted_types.h"

namespace avocet {
namespace detail {
struct BuildResultAccess;
class Int64Dictionary;
class NumericBlockTreeDictionary;
class ByteDictionary;
}  // namespace detail

template <typename Key>
requires EngineKey<Key>
class InvertedEngine;
template <typename Key>
requires EngineKey<Key>
class InvertedEngineBuilder;

/** @brief Own the completed dictionary until consumed into an Engine.
 * Moving transfers ownership. A consumed result cannot be used again.
 */
class BuildResult {
 public:
    ~BuildResult();
    BuildResult(BuildResult&&) noexcept;
    BuildResult&
    operator=(BuildResult&&) noexcept;
    BuildResult(const BuildResult&) = delete;
    BuildResult&
    operator=(const BuildResult&) = delete;

    /** @brief Retained dictionary bytes transferred by IntoEngine, including capacity.
     * Counts the dictionary object, heap buffers and all file mapping pages, not this result, the
     * future Engine/control block, allocator overhead or temporary build scratch.
     * Constant time; returns zero after move/consumption. No cache cells or I/O.
     */
    size_t
    MemoryUsage() const noexcept;

    /** @brief Write components without consuming the result or closing outputs.
     * Serialize calls on one result. A failed write leaves the result reusable;
     * discard all failed outputs before retry. Writing never publishes an index.
     */
    void
    WriteComponents(ComponentSink& sink, milvus::OpContext* context) const;
    void
    WriteComponents(const ComponentWriter& writer,
                    milvus::OpContext* context) const;

    /** @brief Consume directly without serialization or I/O.
     * Pre-cancellation and a mismatched Key leave the result intact. Once conversion starts, failure
     * may consume it; callers must not assume retry is possible.
     */
    template <typename Key>
    requires EngineKey<Key> std::shared_ptr<InvertedEngine<Key>>
    IntoEngine(milvus::OpContext* context) &&;

 private:
    template <typename Key>
    requires EngineKey<Key>
    friend class InvertedEngineBuilder;
    friend struct detail::BuildResultAccess;
    explicit BuildResult(std::unique_ptr<detail::Int64Dictionary> dictionary);
    explicit BuildResult(
        std::unique_ptr<detail::NumericBlockTreeDictionary> dictionary);
    explicit BuildResult(std::unique_ptr<detail::ByteDictionary> dictionary);
    std::variant<std::unique_ptr<detail::Int64Dictionary>,
                 std::unique_ptr<detail::NumericBlockTreeDictionary>,
                 std::unique_ptr<detail::ByteDictionary>>
        dictionary_;
};

/** @brief Build a sealed dictionary from sequential document batches. */
template <typename Key>
requires EngineKey<Key>
class InvertedEngineBuilder {
 public:
    explicit InvertedEngineBuilder(const BuildSpec& spec);
    ~InvertedEngineBuilder();
    InvertedEngineBuilder(InvertedEngineBuilder&&) noexcept;
    InvertedEngineBuilder&
    operator=(InvertedEngineBuilder&&) noexcept;
    InvertedEngineBuilder(const InvertedEngineBuilder&) = delete;
    InvertedEngineBuilder&
    operator=(const InvertedEngineBuilder&) = delete;

    /** @brief Copy borrowed keys/positions; a failed batch leaves prior batches intact. */
    void
    AddDocuments(const DocumentBatch<Key>& batch, milvus::OpContext* context);

    /** @brief Consume after validating the complete document count.
     * Missing-document and pre-cancel errors leave the builder usable. Once
     * dictionary construction starts, any failure consumes the builder.
     */
    BuildResult
    Finish(milvus::OpContext* context) &&;

 private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace avocet
