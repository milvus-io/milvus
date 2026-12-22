// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <vector>

#include "avocet/inverted_index.h"
#include "folly/coro/Task.h"
#include "avocet/inverted/component.h"

namespace arrow {
class Array;
}
namespace milvus {
struct OpContext;
}

namespace avocet::inverted::detail {
// The inverted family tracks row validity independently of the encoded keys.
class RowValidity final {
 public:
    template <ScalarKey Key>
    static std::shared_ptr<InvertedIndex<Key>>
    Attach(std::shared_ptr<InvertedIndex<Key>> index,
           std::unique_ptr<RowValidity> validity);

    static size_t
    EncodedSize(uint64_t rows) noexcept;

    explicit RowValidity(uint64_t rows);

    void
    Append(const arrow::Array& rows, uint64_t remaining_rows);

    ValidityView
    View() const noexcept;

    size_t
    MemoryUsage() const noexcept {
        return sizeof(*this) + bytes_.capacity();
    }

    void
    Write(const avocet::inverted::ComponentWriter& writer,
          milvus::OpContext* context) const;

 private:
    uint64_t rows_;
    std::vector<uint8_t> bytes_;
};
}  // namespace avocet::inverted::detail
