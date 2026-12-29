// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <memory>
#include <utility>

#include "avocet/inverted/backend.h"
#include "capture.h"
#include "row_validity.h"

namespace avocet {

template <ScalarKey Key>
struct InvertedSearcher<Key>::Impl {
    // Keep index alive until after backend searcher destruction completes.
    std::shared_ptr<const InvertedIndex<Key>> index;
    std::unique_ptr<inverted::Searcher<Key>> backend;
    const milvus::OpContext* context;
    const int64_t rows;

    [[nodiscard]] static std::unique_ptr<InvertedSearcher<Key>>
    FromBackend(std::shared_ptr<const InvertedIndex<Key>> index,
                std::unique_ptr<inverted::Searcher<Key>> backend,
                milvus::OpContext* context) {
        if (!backend)
            internal::InvalidState("Avocet backend returned a null searcher");
        const auto rows = index->Count();
        auto impl = std::make_unique<Impl>(
            Impl{std::move(index), std::move(backend), context, rows});
        return std::unique_ptr<InvertedSearcher<Key>>(
            new InvertedSearcher<Key>(std::move(impl)));
    }
};

template <ScalarKey Key>
struct InvertedIndex<Key>::Impl {
    std::shared_ptr<inverted::BackendIndex<Key>> backend;
    std::unique_ptr<internal::RowValidity> validity;

    [[nodiscard]] static std::shared_ptr<InvertedIndex<Key>>
    FromBackend(std::shared_ptr<inverted::BackendIndex<Key>> backend,
                uint64_t expected_rows,
                bool expected_positions,
                std::unique_ptr<internal::RowValidity> validity) {
        if (!backend)
            internal::InvalidState("Avocet backend returned a null index");
        if (!std::cmp_equal(expected_rows, backend->Count()))
            internal::InvalidState(
                "Avocet backend count disagrees with the declared row count");
        if (backend->Caps().positions != expected_positions)
            internal::InvalidState(
                "Avocet backend disagrees with the declared positions");
        if (validity && validity->View().RowCount() != expected_rows)
            internal::InvalidState("Avocet validity has the wrong row count");
        auto impl =
            std::make_unique<Impl>(Impl{std::move(backend), std::move(validity)});
        return std::shared_ptr<InvertedIndex<Key>>(
            new InvertedIndex<Key>(std::move(impl)));
    }
};

}  // namespace avocet
