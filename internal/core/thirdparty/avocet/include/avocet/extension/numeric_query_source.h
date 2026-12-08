// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/key.h"
#include "avocet/range.h"
#include <memory_resource>
#include <span>
#include <tuple>

namespace milvus {
struct OpContext;
}
namespace avocet::detail {
/** @brief Borrow an immutable reader, with one dispatch per query.
 * Reader must remain alive and stationary through every source/executor use.
 * Requires DocumentCount(), Union<Key>(keys, bitmap, context[, memory]) for all
 * NumericKey types, and UnionRange(order_key_range, bitmap, context, memory).
 * Callbacks synchronously OR valid matches into the document-domain bitmap;
 * they retain no inputs/output/context/scratch and check cancellation during work.
 */
class NumericQuerySource {
 public:
    template <class Reader>
    static NumericQuerySource
    Bind(const Reader& reader);

    uint64_t
    DocumentCount() const noexcept {
        return document_count_;
    }

    template <NumericKey Key>
    void
    Union(std::span<const Key> keys,
          std::span<uint64_t> bitmap,
          milvus::OpContext* context,
          std::pmr::memory_resource* memory) const {
        std::get<InFunction<Key>>(operations_->in)(
            reader_, keys, bitmap, context, memory);
    }
    void
    UnionRange(const avocet::Range<int64_t>& range,
               std::span<uint64_t> bitmap,
               milvus::OpContext* context,
               std::pmr::memory_resource* memory) const {
        operations_->range(reader_, range, bitmap, context, memory);
    }

 private:
    template <NumericKey Key>
    using InFunction = void (*)(const void*,
                                std::span<const Key>,
                                std::span<uint64_t>,
                                milvus::OpContext*,
                                std::pmr::memory_resource*);
    struct Operations {
        std::tuple<InFunction<bool>,
                   InFunction<int8_t>,
                   InFunction<int16_t>,
                   InFunction<int32_t>,
                   InFunction<int64_t>,
                   InFunction<float>,
                   InFunction<double>>
            in;
        void (*range)(const void*,
                      const avocet::Range<int64_t>&,
                      std::span<uint64_t>,
                      milvus::OpContext*,
                      std::pmr::memory_resource*);
    };
    NumericQuerySource(const void* reader,
                       uint64_t count,
                       const Operations& operations)
        : reader_(reader), document_count_(count), operations_(&operations) {
    }
    const void* reader_;
    uint64_t document_count_;
    const Operations* operations_;
};
}  // namespace avocet::detail

#include "avocet/extension/detail/numeric_query_source_impl.h"

namespace avocet::extension {
using detail::NumericQuerySource;
}
