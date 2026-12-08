// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "dictionary/blocktree/block_tree_metadata.h"
#include <string_view>
#include <variant>

namespace avocet::detail {
inline constexpr size_t kBlockTreeBlockHeaderBytes = 13;

struct BlockTreeChild {
    uint64_t offset;  // Relative to the dictionary component start.
    bool
    operator==(const BlockTreeChild&) const = default;
};

struct BlockTreeEntry {
    std::string_view suffix;
    std::variant<DictionaryTermMetadata, BlockTreeChild> value;
    bool
    operator==(const BlockTreeEntry&) const = default;
};

// Validate the header and return the complete extent without reading its payload.
uint64_t
BlockTreeBlockEncodedSize(std::span<const uint8_t> header);

// Exact encoded size without allocating a block or reading suffix bytes beyond validation.
uint64_t
MeasureBlockTreeBlock(std::string_view prefix,
                      std::span<const BlockTreeEntry> entries,
                      uint64_t block_offset,
                      DictionaryDomain domain,
                      milvus::OpContext* context = nullptr);
std::vector<uint8_t>
EncodeBlockTreeBlock(std::string_view prefix,
                     std::span<const BlockTreeEntry> entries,
                     uint64_t block_offset,
                     DictionaryDomain domain,
                     bool last_in_floor = true,
                     milvus::OpContext* context = nullptr);

/** @brief Borrow one prefix block, without expanding entries or allocating offsets.
 * Bytes must remain pinned, immutable and alive through returned entries/cursors.
 * Child offsets precede this block; the dictionary validates target blocks and
 * contiguous floor siblings. An error invalidates the cursor, not the shared View.
 */
class BlockTreeBlockView {
 public:
    BlockTreeBlockView(std::span<const uint8_t> bytes,
                       uint64_t block_offset,
                       DictionaryDomain domain,
                       milvus::OpContext* context = nullptr);

    std::string_view
    Prefix() const noexcept {
        return prefix_;
    }

    size_t
    EntryCount() const noexcept {
        return count_;
    }

    size_t
    TermCount() const noexcept {
        return metadata_.TermCount();
    }

    bool
    LastInFloor() const noexcept {
        return last_in_floor_;
    }

    class Cursor {
     public:
        std::optional<BlockTreeEntry>
        Next();

     private:
        friend class BlockTreeBlockView;
        friend class BlockTreeDictionaryView;

        struct KeyEntry {
            std::string_view suffix;
            std::optional<uint64_t> child;
        };

        // Skip a rejected suffix prefix within this block; real terms still advance metadata deltas.
        // A nonzero minimum also skips empty suffixes and smaller unsigned leading bytes.
        std::optional<KeyEntry>
        NextKey(std::string_view rejected_prefix = {},
                uint8_t minimum_lead = 0);
        DictionaryTermMetadata
        ReadMetadata();
        std::optional<BlockTreeEntry>
        FindEntry(std::string_view suffix);

        Cursor(std::span<const uint8_t> suffixes,
               size_t count,
               uint64_t block_offset,
               BlockTreeMetadataView::Cursor metadata,
               milvus::OpContext* context)
            : suffixes_(suffixes),
              remaining_(count),
              block_offset_(block_offset),
              metadata_(metadata),
              context_(context) {
        }

        std::span<const uint8_t> suffixes_;
        size_t remaining_, pending_metadata_ = 0;
        uint64_t block_offset_;
        BlockTreeMetadataView::Cursor metadata_;
        milvus::OpContext* context_;
    };

    // The request context must outlive this cursor; the View retains no context.
    Cursor
    Iterate(milvus::OpContext* context = nullptr) const {
        return Cursor(suffixes_,
                      count_,
                      block_offset_,
                      metadata_.Iterate(context),
                      context);
    }

    // Exact term or child covering full_key, only within this floor block.
    std::optional<BlockTreeEntry>
    FindEntry(std::string_view full_key,
              milvus::OpContext* context = nullptr) const;

 private:
    friend class BlockTreeDictionaryView;

    // Only the dictionary that validated these immutable bytes may bypass payload validation.
    static std::pair<std::string_view, Cursor>
    IterateValidated(std::span<const uint8_t> bytes,
                     uint64_t block_offset,
                     bool positions,
                     milvus::OpContext* context);

    struct Columns {
        std::string_view prefix;
        std::span<const uint8_t> suffixes, stats, meta;
        size_t count, term_count;
        bool last_in_floor;
    };

    static Columns
    ParseHeader(std::span<const uint8_t> bytes,
                uint64_t block_offset,
                milvus::OpContext* context);
    static Columns
    Parse(std::span<const uint8_t> bytes,
          uint64_t block_offset,
          milvus::OpContext* context);
    BlockTreeBlockView(Columns columns,
                       uint64_t block_offset,
                       DictionaryDomain domain,
                       milvus::OpContext* context);
    std::string_view prefix_;
    std::span<const uint8_t> suffixes_;
    BlockTreeMetadataView metadata_;
    size_t count_;
    uint64_t block_offset_;
    bool last_in_floor_;
};
}  // namespace avocet::detail
