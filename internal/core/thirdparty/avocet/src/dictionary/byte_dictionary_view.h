// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string_view>
#include <optional>
#include <span>
#include "base/term_descriptor.h"
#include "dictionary/bytes/byte_block.h"
#include "dictionary/bytes/byte_directory.h"
#include "dictionary/inline/inline_byte_directory.h"
#include "dictionary/blocktree/block_tree_directory.h"
#include "dictionary/blocktree/block_tree_dictionary.h"
#include "dictionary/fst/fst_directory.h"
#include "dictionary/fst/fst_dictionary.h"
#include <functional>
#include "dictionary/byte_directory_variant.h"

namespace avocet::detail {
/** @brief Query complete, immutable encoded components without owning their bytes.
 * The caller pins all components for the view/cursors' lifetime. Construction
 * validates directory/dictionary structure and logical keys; posting/position
 * bodies are checked by query cursors. The loader verifies component CRCs.
 * Opening uses scratch transiently and retains neither it nor context.
 */
class ByteDictionaryView {
 public:
    ByteDictionaryView(
        std::span<const uint8_t> metadata,
        std::span<const uint8_t> dictionary,
        std::span<const uint8_t> postings,
        std::optional<std::span<const uint8_t>> positions,
        ByteKeyType expected_type,
        milvus::OpContext* context = nullptr,
        std::pmr::memory_resource* scratch = std::pmr::get_default_resource());
    ByteKeyType
    KeyType() const noexcept;
    uint64_t
    DocumentCount() const noexcept;
    uint64_t
    TermCount() const noexcept;
    bool
    HasPositions() const noexcept;
    std::span<const uint8_t>
    DictionaryData() const noexcept;
    std::span<const uint8_t>
    PostingData() const noexcept;
    std::span<const uint8_t>
    PositionData() const noexcept;

    // The returned descriptor may borrow key; keep it alive while using the result.
    std::optional<ByteTermDescriptor>
    Find(std::string_view key, milvus::OpContext* context = nullptr) const;

    /** @brief Lazy ordered descriptors; dictionary and bound bytes remain alive.
     * Dictionary must not move during traversal. Independent cursors share only
     * immutable bytes. Returned range keys expire on Next/move/destruction;
     * Context and scratch must outlive the cursor.
     * Discard a cursor after any exception. Inline DF=1 needs no posting payload access.
     */
    class RangeCursor {
     public:
        RangeCursor(RangeCursor&&) noexcept = default;
        RangeCursor(const RangeCursor&) = delete;
        RangeCursor&
        operator=(const RangeCursor&) = delete;

        // Predicate is borrowed only through this call, before BlockTree posting inspection.
        std::optional<ByteTermDescriptor>
        Next(const KeyFilter& predicate = {}, PrefixFilter prefix_filter = {});

     private:
        friend class ByteDictionaryView;

        RangeCursor(const ByteDictionaryView* dictionary,
                    avocet::Range<std::string_view> range,
                    size_t begin,
                    size_t end,
                    milvus::OpContext* context,
                    std::pmr::memory_resource* scratch)
            : dictionary_(dictionary),
              range_(range),
              next_(begin),
              end_(end),
              context_(context),
              key_scratch_(scratch) {
        }

        RangeCursor(const ByteDictionaryView* dictionary,
                    BlockTreeDictionaryView::RangeCursor cursor,
                    milvus::OpContext* context)
            : dictionary_(dictionary),
              context_(context),
              tree_cursor_(std::move(cursor)) {
        }

        RangeCursor(const ByteDictionaryView* dictionary,
                    InlineByteDirectoryView::RangeCursor cursor,
                    milvus::OpContext* context)
            : dictionary_(dictionary),
              context_(context),
              inline_cursor_(std::move(cursor)) {
        }

        const ByteDictionaryView* dictionary_;
        avocet::Range<std::string_view> range_;
        size_t next_ = 0, end_ = 0;
        milvus::OpContext* context_;
        std::pmr::string key_scratch_;
        std::optional<ByteBlockView::RangeCursor> current_;
        std::optional<BlockTreeDictionaryView::RangeCursor> tree_cursor_;
        std::optional<InlineByteDirectoryView::RangeCursor> inline_cursor_;
        std::optional<FstDictionaryView::RangeCursor> fst_cursor_;

        RangeCursor(const ByteDictionaryView* dictionary,
                    FstDictionaryView::RangeCursor cursor,
                    milvus::OpContext* context)
            : dictionary_(dictionary),
              context_(context),
              fst_cursor_(std::move(cursor)) {
        }
    };

    RangeCursor
    Select(const avocet::Range<std::string_view>& range,
           milvus::OpContext* context = nullptr,
           std::pmr::memory_resource* scratch =
               std::pmr::get_default_resource()) const;

    bool
    SupportsIntersection() const noexcept {
        return tree_.has_value() && KeyType() == ByteKeyType::Utf8;
    }

    // Same borrowing/exception contract as RangeCursor; automata also outlive this cursor.
    class IntersectCursor {
     public:
        IntersectCursor(IntersectCursor&&) noexcept = default;
        IntersectCursor(const IntersectCursor&) = delete;
        IntersectCursor&
        operator=(const IntersectCursor&) = delete;
        std::optional<ByteTermDescriptor>
        Next();

     private:
        friend class ByteDictionaryView;

        IntersectCursor(const ByteDictionaryView* dictionary,
                        BlockTreeDictionaryView::IntersectCursor cursor,
                        milvus::OpContext* context)
            : dictionary_(dictionary),
              cursor_(std::move(cursor)),
              context_(context) {
        }

        const ByteDictionaryView* dictionary_;
        BlockTreeDictionaryView::IntersectCursor cursor_;
        milvus::OpContext* context_;
    };

    IntersectCursor
    Intersect(std::span<const LevenshteinAutomaton> automata,
              milvus::OpContext* context = nullptr,
              std::pmr::memory_resource* scratch =
                  std::pmr::get_default_resource()) const;

 private:
    ByteBlockView
    Block(size_t index) const;
    ByteTermDescriptor
    Resolve(const DictionaryTerm& term, milvus::OpContext* context) const;
    std::span<const uint8_t> dictionary_bytes_, posting_bytes_, position_bytes_;
    ByteDirectory directory_;
    std::optional<BlockTreeDictionaryView> tree_;
    std::optional<FstDictionaryView> fst_;
};
}  // namespace avocet::detail
