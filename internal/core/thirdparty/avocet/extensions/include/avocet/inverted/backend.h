// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include "avocet/inverted/multi_file.h"

namespace avocet::inverted {

/** @brief The ranges available to an inverted backend. */
struct Components {
    FileRange index_directory;
    FileRange dictionary;
    FileRange postings;

    // Required exactly when the directory declares positions, even if empty.
    std::optional<FileRange> positions;
    // The inverted family handles validity before backend dispatch.
    std::optional<FileRange> validity = std::nullopt;
};

/** @brief Owned component format identifier. Versions start at one. */
struct ComponentFormat {
    std::string id;
    uint32_t version = 0;

    bool
    operator==(const ComponentFormat&) const = default;
};

struct InvertedIndexInfo {
    uint64_t row_count;
    ComponentFormat dictionary_format;
    ComponentFormat posting_format;
    // Absence means no positions, including for empty indexes.
    std::optional<ComponentFormat> position_format;
    // Zero indicates a built-in directory. Envelopes have positive versions.
    uint32_t envelope_version = 0;
};

/** @brief Facts about the serialized components, in plaintext bytes.
 * An absent position format requires zero position bytes. The inverted
 * family accounts for the validity bitmap separately.
 */
struct ComponentStats {
    InvertedIndexInfo info;
    uint64_t directory_bytes;
    uint64_t dictionary_bytes;
    uint64_t posting_bytes;
    uint64_t position_bytes = 0;
};

/** @brief An inverted-index component composition and its execution workflow.
 * Owns component compatibility, KV validation and build/open/query orchestration.
 * Return a fresh object from each factory. The family attaches row validity
 * before publication. Implementations may share immutable component readers.
 * Hooks can throw. Use SegcoreError to retain a specific native error code.
 */
template <ScalarKey Key>
class InvertedBackend {
 public:
    virtual ~InvertedBackend() = default;

    [[nodiscard]] virtual std::unique_ptr<InvertedIndexBuilder<Key>>
    CreateBuilder(const BuildConfig& config) const = 0;

    [[nodiscard]] virtual bool
    Supports(const InvertedIndexInfo& info) const noexcept = 0;

    /** @brief Estimate one load without I/O or reservations. Report full
     * demand before group policies. Exclude separately admitted cache cells.
     * Backends without a reliable estimate report Unsupported.
     */
    [[nodiscard]] virtual LoadingResourceUsage
    EstimateResources(const ComponentStats&, const LoadConfig&) const;

    [[nodiscard]] virtual std::shared_ptr<InvertedIndex<Key>>
    Open(Components source,
         const LoadConfig& config,
         milvus::OpContext* context) const = 0;

    virtual folly::coro::Task<std::shared_ptr<InvertedIndex<Key>>>
    OpenAsync(Components source,
              LoadConfig config,
              milvus::OpContext* context) const = 0;
};

/** @brief Register before the first build, estimate or open for this Key. */
template <ScalarKey Key>
[[nodiscard]] Result<void>
RegisterInvertedBackend(
    std::string id,
    std::shared_ptr<const InvertedBackend<Key>> backend) noexcept;

}  // namespace avocet::inverted

namespace avocet {

/** @brief Completed inverted build with optional row validity.
 * Backends supply component bytes, statistics and the in-memory index.
 */
template <ScalarKey Key>
class InvertedIndexBuildResult : public BuildResult<Key> {
 public:
    ~InvertedIndexBuildResult() override;
    [[nodiscard]] bool
    IsUsable() const noexcept final {
        return usable_;
    }
    [[nodiscard]] size_t
    MemoryUsage() const noexcept final;
    [[nodiscard]] Result<WrittenIndex>
    WriteTo(milvus::OutputStream& output,
            milvus::OpContext* context,
            const FileKey* key = nullptr) const noexcept final;
    [[nodiscard]] Result<std::shared_ptr<Index<Key>>>
    IntoIndex(milvus::OpContext* context) && noexcept final;

 protected:
    InvertedIndexBuildResult();
    InvertedIndexBuildResult(InvertedIndexBuildResult&&) noexcept;

    // Payload hooks exclude the row bitmap, which the family handles.
    virtual size_t
    PayloadBytes() const noexcept = 0;
    // Override to support metadata-based admission.
    virtual inverted::ComponentStats
    Describe() const;
    virtual void
    WritePayload(const inverted::FileWriter&, milvus::OpContext*) const = 0;
    // Transfer ownership to a fresh index. Dispatch consumes the result.
    virtual std::shared_ptr<InvertedIndex<Key>>
    OpenBuilt(milvus::OpContext*) && = 0;

 private:
    friend class InvertedIndexBuilder<Key>;
    friend Result<void>
    inverted::WriteFiles<Key>(const BuildResult<Key>&,
                              const inverted::FileWriter&,
                              milvus::OpContext*) noexcept;
    friend Result<Properties>
    inverted::GetFileMetadata<Key>(const BuildResult<Key>&) noexcept;

    Properties
    Metadata() const;
    void
    CheckUsable() const;
    auto
    BeginWrite(milvus::OpContext* context) const;
    void
    WriteAll(const inverted::FileWriter& writer,
             milvus::OpContext* context) const;

    std::unique_ptr<inverted::detail::RowValidity> validity_;
    bool usable_ = true;
    mutable std::atomic_flag writing_{};
};

}  // namespace avocet
