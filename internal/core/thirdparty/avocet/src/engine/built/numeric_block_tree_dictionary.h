// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "engine/legacy/numeric_block_tree_view.h"
#include "avocet/components.h"
#include "storage/build_payload.h"

namespace avocet::detail {
class ByteBuildRuns;

/** @brief Own numeric BlockTree components built from heap rows or merged runs.
 * Duplicate key/doc pairs collapse. Keys are already numeric order keys.
 * The block cap is not a total build budget; final dictionary output stays in heap.
 * Heap input retains rows; merged-run input streams them. Postings may be file-backed.
 * Borrowed View() references require the owner to stay alive and stationary.
 */
class NumericBlockTreeDictionary {
 public:
    NumericBlockTreeDictionary(std::vector<KeyDocument> records,
                               uint64_t documents,
                               NumericKeyType type = NumericKeyType::Int64,
                               size_t max_block_bytes = 1024 * 1024,
                               milvus::OpContext* context = nullptr,
                               const std::string& payload_directory = {});

    // Borrow merged runs through construction, keeping occurrences off heap;
    // final BlockTree terms/output are not covered by the input staging budget.
    NumericBlockTreeDictionary(ByteBuildRuns& records,
                               uint64_t documents,
                               NumericKeyType type,
                               size_t max_block_bytes,
                               milvus::OpContext* context,
                               const std::string& payload_directory);
    NumericBlockTreeDictionary(const NumericBlockTreeDictionary&) = delete;
    NumericBlockTreeDictionary&
    operator=(const NumericBlockTreeDictionary&) = delete;
    NumericBlockTreeDictionary(NumericBlockTreeDictionary&&) noexcept = default;
    NumericBlockTreeDictionary&
    operator=(NumericBlockTreeDictionary&&) noexcept = default;

    const NumericBlockTreeView&
    View() const noexcept {
        return *view_;
    }

    NumericKeyType
    KeyType() const noexcept {
        return View().KeyType();
    }

    uint64_t
    DocumentCount() const noexcept {
        return View().DocumentCount();
    }

    uint64_t
    TermCount() const noexcept {
        return View().TermCount();
    }

    // Includes this object, heap capacities and mapped pages; the view borrows them.
    size_t
    MemoryUsage() const noexcept {
        return sizeof(*this) + directory_.capacity() + dictionary_.capacity() +
               postings_.MemoryUsage();
    }

    std::span<const uint8_t>
    DirectoryData() const noexcept {
        return directory_;
    }

    std::span<const uint8_t>
    DictionaryData() const noexcept {
        return dictionary_;
    }

    std::span<const uint8_t>
    PostingData() const noexcept {
        return postings_.Bytes();
    }

    // Append unpublished components, metadata last. The host closes/publishes them.
    void
    WriteComponents(ComponentSink& sink, milvus::OpContext* context) const;
    void
    WriteComponents(const ComponentWriter& writer,
                    milvus::OpContext* context) const;

 private:
    void
    Finish(std::span<const DictionaryTerm> terms,
           uint64_t documents,
           NumericKeyType type,
           size_t max_block_bytes,
           milvus::OpContext* context);
    std::vector<uint8_t> directory_, dictionary_;
    BuildPayload postings_;
    std::optional<NumericBlockTreeView> view_;
};
}  // namespace avocet::detail
