// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "dictionary/blocktree/block_tree_block.h"
#include "dictionary/blocktree/block_tree_term_index.h"
#include "dictionary/matching/key_filter.h"
#include "dictionary/matching/levenshtein_automaton.h"
#include <memory_resource>
#include <string>
#include <folly/Function.h>
#include "avocet/range.h"

namespace avocet::detail {
struct BlockTreeData {
    std::vector<uint8_t> bytes;
    uint64_t root_offset;
    std::vector<uint8_t> terms_index;
};

// Reuse the destination's scratch; bound capacity and check cancellation while copying long keys.
void
CopyBlockTreeKey(std::string_view prefix,
                 std::string_view suffix,
                 std::pmr::string& key,
                 milvus::OpContext* context);

// Borrow sorted keys and scratch through this call; output bytes own their storage.
// The byte cap applies to each encoded block, not total construction memory.
BlockTreeData
BuildBlockTree(
    std::span<const DictionaryTerm> terms,
    DictionaryDomain domain,
    milvus::OpContext* context = nullptr,
    std::pmr::memory_resource* scratch = std::pmr::get_default_resource(),
    size_t max_block_bytes = SIZE_MAX);

/** @brief Validated post-order tree on immutable borrowed dictionary bytes.
 * Validation uses a temporary scratch frontier, released before returning. No
 * expanded tree, scratch resource or open context is retained. Bytes must outlive
 * this view and all calls. Dictionary and index bytes must both remain alive.
 * Child/floor relationships and every index value are checked at open.
 * The optional logical-key validator borrows prefix/suffix for each real term
 * during construction only; fragments may split a code point. No order is promised.
 */
class BlockTreeDictionaryView {
 public:
    BlockTreeDictionaryView(
        std::span<const uint8_t> bytes,
        uint64_t root_offset,
        std::span<const uint8_t> terms_index,
        DictionaryDomain domain,
        milvus::OpContext* context = nullptr,
        std::pmr::memory_resource* scratch = std::pmr::get_default_resource(),
        folly::FunctionRef<void(std::string_view, std::string_view)>
            validate_key = {});

    uint64_t
    TermCount() const noexcept {
        return term_count_;
    }

    // Allocation-free index lookup followed by one dictionary block read.
    std::optional<DictionaryTermMetadata>
    Find(std::string_view key, milvus::OpContext* context = nullptr) const;

    /** @brief Ordered borrowed terms; each returned key expires on Next/move/destruction.
     * Dictionary, bounds, context and scratch outlive the cursor. The dictionary
     * must not move. Stack and current key use scratch; discard after any exception.
     */
    class RangeCursor {
     public:
        RangeCursor(RangeCursor&&) noexcept = default;
        RangeCursor(const RangeCursor&) = delete;
        RangeCursor&
        operator=(const RangeCursor&) = delete;
        std::optional<DictionaryTerm>
        Next(PrefixFilter prefix_filter = {}, const KeyFilter& predicate = {});

     private:
        friend class BlockTreeDictionaryView;

        struct Frame {
            BlockTreeIndexMatch floors;
            size_t floor;
            std::string_view prefix;
            BlockTreeBlockView::Cursor entries;
        };

        RangeCursor(const BlockTreeDictionaryView* dictionary,
                    avocet::Range<std::string_view> range,
                    milvus::OpContext* context,
                    std::pmr::memory_resource* scratch);
        void
        PushGroup(BlockTreeIndexMatch floors, std::string_view prefix);
        const BlockTreeDictionaryView* dictionary_;
        avocet::Range<std::string_view> range_;
        milvus::OpContext* context_;
        std::pmr::vector<Frame> stack_;
        std::pmr::string key_;
    };

    RangeCursor
    Select(const avocet::Range<std::string_view>& range,
           milvus::OpContext* context = nullptr,
           std::pmr::memory_resource* scratch =
               std::pmr::get_default_resource()) const;

    /** @brief Ordered OR-intersection with immutable UTF-8 automata.
     * Dictionary, stationary automata, context and scratch outlive the cursor.
     * Returned keys expire on Next/move/destruction. Discard after any exception.
     * Each active frame owns states in a flat scratch buffer; only matches copy keys.
     */
    class IntersectCursor {
     public:
        IntersectCursor(IntersectCursor&&) noexcept = default;
        IntersectCursor(const IntersectCursor&) = delete;
        IntersectCursor&
        operator=(const IntersectCursor&) = delete;
        std::optional<DictionaryTerm>
        Next();

     private:
        friend class BlockTreeDictionaryView;

        struct Frame {
            BlockTreeIndexMatch floors;
            size_t floor;
            std::string_view prefix;
            BlockTreeBlockView::Cursor entries;
            std::array<uint64_t, 4> labels;
            bool accepts_prefix;
            uint16_t cached_lead = 256;
        };

        IntersectCursor(const BlockTreeDictionaryView* dictionary,
                        std::span<const LevenshteinAutomaton> automata,
                        milvus::OpContext* context,
                        std::pmr::memory_resource* scratch);
        void
        PushGroup(BlockTreeIndexMatch floors);
        void
        Pop();
        const BlockTreeDictionaryView* dictionary_;
        std::span<const LevenshteinAutomaton> automata_;
        milvus::OpContext* context_;
        std::pmr::vector<Frame> stack_;
        std::pmr::vector<LevenshteinAutomaton::State> states_, work_;
        std::pmr::string key_;
    };

    IntersectCursor
    Intersect(std::span<const LevenshteinAutomaton> automata,
              milvus::OpContext* context = nullptr,
              std::pmr::memory_resource* scratch =
                  std::pmr::get_default_resource()) const;

 private:
    // Query access is restricted to blocks checked during this view's construction.
    std::pair<std::string_view, BlockTreeBlockView::Cursor>
    ReadValidatedBlock(uint64_t offset, milvus::OpContext* context) const;
    std::span<const uint8_t> bytes_;
    BlockTreeTermIndexView index_;
    DictionaryDomain domain_;
    uint64_t term_count_;
};
}  // namespace avocet::detail
