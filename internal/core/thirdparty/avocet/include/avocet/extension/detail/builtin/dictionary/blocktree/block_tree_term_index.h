// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
#include <memory_resource>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
struct BlockTreeIndexFloor {
    // Only the first floor has no lower byte; it also covers an empty suffix.
    std::optional<uint8_t> lead;
    uint64_t offset;
    bool
    operator==(const BlockTreeIndexFloor&) const = default;
};

struct BlockTreeIndexEntry {
    std::string_view prefix;
    std::span<const BlockTreeIndexFloor> floors;
};

std::vector<uint8_t>
BuildBlockTreeTermIndex(
    std::span<const BlockTreeIndexEntry> entries,
    uint64_t dictionary_bytes,
    milvus::OpContext* context = nullptr,
    std::pmr::memory_resource* scratch = std::pmr::get_default_resource());

class BlockTreeIndexMatch {
 public:
    size_t
    PrefixLength() const noexcept {
        return prefix_length_;
    }

    uint64_t
    BlockOffset() const noexcept {
        return block_offset_;
    }

    size_t
    FloorCount() const noexcept {
        return 1 + (floors_.size() - width_) / (width_ + 1);
    }

    BlockTreeIndexFloor
    Floor(size_t ordinal) const;

 private:
    friend class BlockTreeTermIndexView;

    BlockTreeIndexMatch(size_t prefix_length,
                        uint64_t block_offset,
                        std::span<const uint8_t> floors,
                        uint8_t width,
                        uint64_t node_offset)
        : prefix_length_(prefix_length),
          block_offset_(block_offset),
          floors_(floors),
          width_(width),
          node_offset_(node_offset) {
    }

    size_t prefix_length_;
    uint64_t block_offset_;
    std::span<const uint8_t> floors_;
    uint8_t width_;
    uint64_t node_offset_;
};

/** @brief Validate and query a compact trie without heap nodes or validation stacks.
 * Borrows immutable pinned bytes through this View and returned Matches. Offset
 * bounds are checked here; dictionary binding must verify actual groups/prefixes.
 * No retained context. The empty root guarantees a candidate, not term existence.
 */
class BlockTreeTermIndexView {
 public:
    BlockTreeTermIndexView(std::span<const uint8_t> bytes,
                           uint64_t dictionary_bytes,
                           milvus::OpContext* context = nullptr);

    uint64_t
    ValueCount() const noexcept {
        return value_count_;
    }

    BlockTreeIndexMatch
    Lookup(std::string_view key, milvus::OpContext* context = nullptr) const;

    // Follow a known dictionary child suffix from its parent's index node.
    // Parent must come from this view; a missing/non-group destination is an internal error.
    BlockTreeIndexMatch
    Descend(const BlockTreeIndexMatch& parent,
            std::string_view suffix,
            milvus::OpContext* context = nullptr) const;

 private:
    std::span<const uint8_t> bytes_;
    uint64_t value_count_ = 0;
};
}  // namespace avocet::detail
