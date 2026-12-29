// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <memory>
#include <span>
#include <utility>

#include <folly/ScopeGuard.h>

#include "avocet/cancellation.h"
#include "avocet/inverted/backend.h"
#include "capture.h"
#include "row_validity.h"

namespace avocet::inverted {

template <ScalarKey Key>
constexpr bool
AcceptsPositions(bool positioned) noexcept {
    return !positioned || std::same_as<Key, Utf8>;
}

}  // namespace avocet::inverted

namespace avocet {

template <ScalarKey Key>
struct InvertedIndexWriter<Key>::Impl {
    Impl(const Config& config, std::unique_ptr<inverted::Builder<Key>> builder);

    [[nodiscard]] static std::unique_ptr<InvertedIndexWriter>
    Wrap(const Config& config,
         std::unique_ptr<inverted::Builder<Key>> builder) {
        return std::unique_ptr<InvertedIndexWriter>(new InvertedIndexWriter(
            std::make_unique<Impl>(config, std::move(builder))));
    }

    static const Impl&
    Get(const InvertedIndexWriter& writer) noexcept {
        return *writer.impl_;
    }

    void
    CheckFinished() const;

    // Hold the guard through metadata collection, including callbacks that can
    // re-enter WriteTo or IntoIndex. Only the successful acquisition clears it.
    [[nodiscard]] auto
    BeginWrite(milvus::OpContext* context) const {
        CheckFinished();
        internal::CheckCancelled(context);
        if (writing.test_and_set())
            internal::InvalidState(
                "Avocet serialization is already in progress");
        return folly::makeGuard([this]() noexcept { writing.clear(); });
    }

    void
    WriteComponents(const inverted::ComponentSink& sink,
                    milvus::OpContext* context) const;
    Properties
    MakeMetadata(bool encrypted) const;
    Properties
    MakeMetadata(std::span<const WrittenFile> files) const;

    // Finish replaces the encoder with its payload. Both are null after
    // a backend failure or transfer to IntoIndex.
    std::unique_ptr<inverted::Builder<Key>> builder;
    std::unique_ptr<inverted::BuildResult<Key>> built;
    std::unique_ptr<internal::RowValidity> validity;
    const uint64_t expected_rows;
    uint64_t remaining_rows;
    const bool with_positions;
    mutable std::atomic_flag writing{};
};

}  // namespace avocet
