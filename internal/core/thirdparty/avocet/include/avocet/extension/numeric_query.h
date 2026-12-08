// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <span>
#include <vector>
#include <memory_resource>

#include "avocet/bitmap.h"
#include "avocet/key.h"
#include "avocet/range.h"
#include "avocet/extension/numeric_query_source.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
class Int64Dictionary;
class OpenedInt64Index;
class ResidentSortedIndex;
class ResidentInlineIndex;
class NumericBlockTreeView;

/** @brief Request-local exact IN/range executor over immutable dictionary data.
 * Borrows dictionary/context for its lifetime; each input/output only until execution
 * returns. The memory resource outlives the executor. Separate executors can run concurrently; one executor is serial.
 */
class Int64QueryExecutor {
 public:
    Int64QueryExecutor(
        NumericQuerySource source,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    Int64QueryExecutor(
        const Int64Dictionary& dictionary,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    Int64QueryExecutor(
        const OpenedInt64Index& index,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    Int64QueryExecutor(
        const ResidentSortedIndex& index,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    Int64QueryExecutor(
        const ResidentInlineIndex& index,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    Int64QueryExecutor(
        const NumericBlockTreeView& index,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());

    Int64QueryExecutor(Int64QueryExecutor&&) noexcept = default;
    Int64QueryExecutor(const Int64QueryExecutor&) = delete;
    Int64QueryExecutor&
    operator=(const Int64QueryExecutor&) = delete;

    /** @brief Write, intersect or union IN matches with the output.
     * output.bit_count must equal DocumentCount. Errors invalidate output.
     * IN borrows word-aligned output when safe; other paths retain
     * ceil(DocumentCount/64) scratch words for reuse.
     */
    void
    In(std::span<const int64_t> keys, BitmapView output, ResultMode mode) {
        In<int64_t>(keys, output, mode);
    }

    template <NumericKey Key>
    void
    In(std::span<const Key> keys, BitmapView output, ResultMode mode);
    void
    Range(const avocet::Range<int64_t>& range,
          BitmapView output,
          ResultMode mode);

 private:
    std::span<uint64_t>
    Prepare(BitmapView output, ResultMode mode, bool use_output = false);
    NumericQuerySource dictionary_;
    milvus::OpContext* const context_;
    std::pmr::vector<uint64_t> scratch_;
};
}  // namespace avocet::detail

namespace avocet::extension {
using NumericQueryExecutor = detail::Int64QueryExecutor;
}
