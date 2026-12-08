// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/bitmap.h"
#include "avocet/range.h"
#include "avocet/extension/byte_key.h"
#include "avocet/extension/key_filter.h"
#include <memory_resource>
#include <optional>
#include <span>

namespace milvus {
struct OpContext;
}
namespace avocet::detail {
using extension::KeyFilter;
using extension::PrefixFilter;
class MatchCounter;
class PhraseMatcher;
class LevenshteinAutomaton;
// Borrows an immutable reader; callbacks and query inputs are used synchronously.
class ByteQuerySource {
 public:
    template <class Reader>
    static ByteQuerySource
    Bind(const Reader& reader);
    uint64_t
    DocumentCount() const noexcept {
        return document_count_;
    }
    ByteKeyType
    KeyType() const noexcept {
        return key_type_;
    }
    bool
    HasPositions() const noexcept {
        return has_positions_;
    }
    void
    Union(std::span<const std::string_view> keys,
          std::span<uint64_t> bitmap,
          milvus::OpContext* context,
          std::pmr::memory_resource* memory) const {
        operations_->Union(reader_, keys, bitmap, context, memory);
    }
    void
    All(std::span<const std::string_view> keys,
        std::span<uint64_t> bitmap,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory) const {
        operations_->All(reader_, keys, bitmap, context, memory);
    }
    void
    Match(std::span<const std::string_view> keys,
          std::span<uint64_t> bitmap,
          MatchCounter& counts,
          milvus::OpContext* context,
          std::pmr::memory_resource* memory) const {
        operations_->Match(reader_, keys, bitmap, counts, context, memory);
    }
    void
    UnionRange(const avocet::Range<std::string_view>& range,
               std::span<uint64_t> bitmap,
               milvus::OpContext* context,
               const KeyFilter& filter,
               PrefixFilter prefix_filter,
               std::pmr::memory_resource* memory) const {
        operations_->UnionRange(
            reader_, range, bitmap, context, filter, prefix_filter, memory);
    }
    void
    Phrase(std::span<const std::string_view> keys,
           PhraseMatcher& matcher,
           std::span<uint64_t> bitmap,
           std::optional<BitmapView> candidates,
           milvus::OpContext* context) const {
        operations_->Phrase(
            reader_, keys, matcher, bitmap, candidates, context);
    }

    bool
    SupportsIntersection() const noexcept {
        return supports_intersection_;
    }
    void
    Intersect(std::span<const LevenshteinAutomaton> automata,
              std::span<uint64_t> bitmap,
              milvus::OpContext* context,
              std::pmr::memory_resource* memory) const {
        operations_->Intersect(reader_, automata, bitmap, context, memory);
    }

 private:
    struct Operations {
        void (*Union)(const void*,
                      std::span<const std::string_view> keys,
                      std::span<uint64_t> bitmap,
                      milvus::OpContext* context,
                      std::pmr::memory_resource* memory);
        void (*All)(const void*,
                    std::span<const std::string_view> keys,
                    std::span<uint64_t> bitmap,
                    milvus::OpContext* context,
                    std::pmr::memory_resource* memory);
        void (*Match)(const void*,
                      std::span<const std::string_view> keys,
                      std::span<uint64_t> bitmap,
                      MatchCounter& counts,
                      milvus::OpContext* context,
                      std::pmr::memory_resource* memory);
        void (*UnionRange)(const void*,
                           const avocet::Range<std::string_view>& range,
                           std::span<uint64_t> bitmap,
                           milvus::OpContext* context,
                           const KeyFilter& filter,
                           PrefixFilter prefix_filter,
                           std::pmr::memory_resource* memory);
        void (*Phrase)(const void*,
                       std::span<const std::string_view> keys,
                       PhraseMatcher& matcher,
                       std::span<uint64_t> bitmap,
                       std::optional<BitmapView> candidates,
                       milvus::OpContext* context);
        void (*Intersect)(const void*,
                          std::span<const LevenshteinAutomaton>,
                          std::span<uint64_t>,
                          milvus::OpContext*,
                          std::pmr::memory_resource*);
    };
    ByteQuerySource(const void* reader,
                    uint64_t count,
                    ByteKeyType key_type,
                    bool has_positions,
                    bool supports_intersection,
                    const Operations& operations)
        : reader_(reader),
          document_count_(count),
          operations_(&operations),
          key_type_(key_type),
          has_positions_(has_positions),
          supports_intersection_(supports_intersection) {
    }
    const void* reader_;
    uint64_t document_count_;
    const Operations* operations_;
    ByteKeyType key_type_;
    bool has_positions_;
    bool supports_intersection_;
};
}  // namespace avocet::detail

namespace avocet::extension {
using detail::ByteQuerySource;
}  // namespace avocet::extension

#include "avocet/extension/detail/byte_query_source_impl.h"
