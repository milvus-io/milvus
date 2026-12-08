// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "dictionary/blocktree/block_tree_dictionary.h"
#include "dictionary/blocktree/block_tree_directory.h"
#include "base/numeric_key.h"

namespace avocet::detail {
/** @brief Borrow complete immutable numeric BlockTree components.
 * Construction validates tree/index binding and every stored logical key.
 * Posting bodies are validated when queried; the owner checks component CRCs.
 * All bytes outlive the view and its queries. Context/scratch are never retained.
 */
class NumericBlockTreeView {
 public:
    NumericBlockTreeView(
        std::span<const uint8_t> metadata,
        std::span<const uint8_t> dictionary,
        std::span<const uint8_t> postings,
        NumericKeyType expected_type,
        milvus::OpContext* context = nullptr,
        std::pmr::memory_resource* scratch = std::pmr::get_default_resource());

    NumericKeyType
    KeyType() const noexcept {
        return std::get<NumericKeyType>(directory_.KeyType());
    }

    uint64_t
    DocumentCount() const noexcept {
        return directory_.DocumentCount();
    }

    uint64_t
    TermCount() const noexcept {
        return directory_.TermCount();
    }

    // OR into exactly ceil(DocumentCount/64) words. Errors invalidate the bitmap.
    template <NumericKey Key>
    void
    Union(std::span<const Key> keys,
          std::span<uint64_t> bitmap,
          milvus::OpContext* context) const;

    // Bounds are numeric order keys, as used by Int64QueryExecutor/NumericRange.
    void
    UnionRange(const avocet::Range<int64_t>& range,
               std::span<uint64_t> bitmap,
               milvus::OpContext* context,
               std::pmr::memory_resource* scratch =
                   std::pmr::get_default_resource()) const;

 private:
    void
    ValidateBitmap(std::span<uint64_t> bitmap,
                   milvus::OpContext* context) const;
    void
    AddTerm(const DictionaryTerm& term,
            std::span<uint64_t> bitmap,
            milvus::OpContext* context) const;
    BlockTreeDirectoryView directory_;
    BlockTreeDictionaryView tree_;
    std::span<const uint8_t> postings_;
};
}  // namespace avocet::detail
