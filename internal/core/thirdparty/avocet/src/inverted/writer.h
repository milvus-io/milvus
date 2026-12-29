// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <memory>

#include "avocet/inverted/backend.h"

namespace avocet::internal {
class RowValidity;
}  // namespace avocet::internal

namespace avocet::inverted {

template <ScalarKey Key>
constexpr bool
AcceptsPositions(bool positioned) noexcept {
    return !positioned || std::same_as<Key, Utf8>;
}

template <ScalarKey Key>
class BuildSerializer;

template <ScalarKey Key>
class Writer final : public InvertedIndexWriter<Key> {
 public:
    Writer(const InvertedBuildConfig& config,
           std::unique_ptr<Builder<Key>> builder);
    ~Writer() override;

    bool
    IsUsable() const noexcept override {
        return builder_ || built_;
    }
    Result<void>
    AddRows(const arrow::Array& rows,
            milvus::OpContext* context) noexcept override;
    Result<void>
    Finish(milvus::OpContext* context) & noexcept override;
    size_t
    MemoryUsage() const noexcept override;
    Result<WrittenIndex>
    WriteTo(milvus::OutputStream& output,
            milvus::OpContext* context,
            const FileKey* key = nullptr) const noexcept override;
    Result<WrittenDirectory>
    WriteTo(WriteDirectory& directory,
            milvus::OpContext* context) const noexcept override;
    Result<std::shared_ptr<InvertedIndex<Key>>>
    IntoIndex(milvus::OpContext* context) && noexcept override;

 private:
    friend class BuildSerializer<Key>;

    void
    CheckFinished() const;

    // Finish replaces the encoder with its payload. If both are null, a
    // backend operation failed or IntoIndex consumed the finished build.
    std::unique_ptr<Builder<Key>> builder_;
    std::unique_ptr<BuildResult<Key>> built_;
    std::unique_ptr<internal::RowValidity> validity_;
    const uint64_t expected_rows_;
    uint64_t remaining_rows_;
    const bool with_positions_;
    mutable std::atomic_flag writing_{};
};

}  // namespace avocet::inverted
