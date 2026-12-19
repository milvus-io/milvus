// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "avocet/build_result.h"

namespace arrow {
class Array;
}

namespace avocet {

/** @brief Append batches in row order, then finish once.
 * Each top-level Arrow element occupies one row, including null and empty rows.
 */
template <ScalarKey Key>
class IndexBuilder {
 public:
    virtual ~IndexBuilder() = default;

    // After a failure, retry only if the builder still owns its state.
    [[nodiscard]] virtual bool
    IsUsable() const noexcept = 0;

    /** @brief Borrow the array for this call. A rejected batch leaves the
     * builder usable. If backend append fails, replay all batches on a new builder.
     */
    [[nodiscard]] virtual Result<void>
    AddRows(const arrow::Array& rows, milvus::OpContext* context) noexcept = 0;

    /** @brief Return the completed build by value.
     * Missing rows or preflight cancellation allow a retry. Once dispatched,
     * the call consumes the builder even if the backend fails.
     */
    [[nodiscard]] virtual Result<BuildResult<Key>>
    Finish(milvus::OpContext* context) && noexcept = 0;
};

}  // namespace avocet
