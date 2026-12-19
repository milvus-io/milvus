// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <vector>

#include "avocet/build_result.h"
#include "folly/coro/Task.h"
#include "avocet/inverted/components.h"

namespace arrow {
class Array;
}
namespace milvus {
struct OpContext;
}

namespace avocet::inverted::detail {
// Owned by the facade. A backend only needs the non-null keys of each row.
class RowValidity final : public StoredValidity {
 public:
    explicit RowValidity(uint64_t rows);

    void
    Append(const arrow::Array& rows, uint64_t offset);

    ValidityView
    View() const noexcept override;

    size_t
    MemoryUsage() const noexcept override {
        return sizeof(*this) + bytes_.capacity();
    }

    void
    Write(const inverted::ComponentWriter& writer,
          milvus::OpContext* context) const override;

 private:
    uint64_t rows_;
    std::vector<uint8_t> bytes_;
};
}  // namespace avocet::inverted::detail
