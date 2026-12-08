// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <memory_resource>
#include "avocet/range.h"
#include "dictionary/inline/inline_numeric_directory.h"
#include "storage/cached_storage.h"

namespace avocet::detail {
struct PreparedNumericComponents;

// Own the full Resident lease; queries neither plan reads nor access CachedStorage.
class ResidentInlineIndex {
 public:
    // Components must be prepared as InlineResident, including their full lease.
    ResidentInlineIndex(PreparedNumericComponents components,
                        milvus::OpContext* context);
    uint64_t
    DocumentCount() const noexcept {
        return directory_.DocumentCount();
    }
    uint64_t
    TermCount() const noexcept {
        return directory_.TermCount();
    }

    // Union into the caller's bitmap; errors invalidate partial output.
    template <NumericKey Key>
    void
    Union(std::span<const Key> keys,
          std::span<uint64_t> bitmap,
          milvus::OpContext* context,
          std::pmr::memory_resource*) const;
    void
    UnionRange(const avocet::Range<int64_t>& range,
               std::span<uint64_t> bitmap,
               milvus::OpContext* context,
               std::pmr::memory_resource*) const;

 private:
    void
    AddPosting(const TermDescriptor& term,
               std::span<uint64_t> bitmap,
               milvus::OpContext* context) const;
    ReadLease pinned_;
    InlineNumericDirectoryView directory_;
};
}  // namespace avocet::detail
