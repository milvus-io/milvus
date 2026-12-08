// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
/** @brief Stream validated posting batches into a borrowed, initially zero bitmap.
 * Each clause is nonempty and arrives contiguously in increasing docID order;
 * clause identifiers need not be ordered. Stores only one pending bitmap word.
 * One-shot: Finish flushes the final word and clears absent ranges. Calls can throw on
 * cancellation; discard partial output/state after failure. Owns no allocation.
 */
class ConjunctionBitmap {
 public:
    ConjunctionBitmap(std::span<uint64_t> output, milvus::OpContext* context)
        : output_(output), context_(context) {
    }

    void
    Collect(size_t clause, std::span<const uint32_t> documents);
    void
    Finish();

 private:
    void
    FlushWord();
    void
    FinishClause();
    void
    Clear(size_t begin, size_t end);
    std::span<uint64_t> output_;
    milvus::OpContext* context_;
    std::optional<size_t> clause_;
    bool first_ = true;
    size_t word_ = SIZE_MAX, written_ = 0;
    uint64_t mask_ = 0;
};
}  // namespace avocet::detail

namespace avocet::extension {
using detail::ConjunctionBitmap;
}  // namespace avocet::extension
