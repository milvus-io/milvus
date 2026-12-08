// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstdint>
#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace milvus {
struct OpContext;
}

namespace avocet::extension {
struct FstMapEntry {
    std::string_view key;
    uint64_t value;
};

/** @brief Build fst 0.4.7 bytes from strictly byte-sorted, distinct borrowed keys.
 * Empty/binary keys and every uint64 value are supported. The returned bytes own
 * storage. Construction uses a bounded deduplication registry plus the longest
 * key and output bytes; this is not a whole-build memory limit.
 */
std::vector<uint8_t>
BuildFstMap(std::span<const FstMapEntry> entries,
            milvus::OpContext* context = nullptr);

/** @brief Borrow immutable FST bytes; never expand them into retained heap nodes.
 * Construction checks checksum and node structure using temporary scratch.
 * Bytes must outlive the view/cursors. Scratch and open context are not retained.
 * Exact lookup allocates nothing. Values are the sum of traversed edge outputs
 * and final output; malformed sums fail rather than wrap.
 */
class FstMapView {
 public:
    explicit FstMapView(
        std::span<const uint8_t> bytes,
        milvus::OpContext* context = nullptr,
        std::pmr::memory_resource* scratch = std::pmr::get_default_resource());

    uint64_t
    TermCount() const noexcept {
        return term_count_;
    }

    std::optional<uint64_t>
    Find(std::string_view key, milvus::OpContext* context = nullptr) const;

    /** @brief Ordered lazy traversal starting at the first key >= lower_bound.
     * Bytes/view, context and scratch outlive the cursor. Returned keys expire on
     * Next/move/destruction. Bounds are borrowed only during construction. A
     * cursor uses scratch proportional to the deepest key visited; discard it
     * after an exception. Independent cursors share only immutable bytes.
     */
    class Cursor {
     public:
        Cursor(Cursor&&) noexcept = default;
        Cursor(const Cursor&) = delete;
        Cursor&
        operator=(const Cursor&) = delete;
        std::optional<FstMapEntry>
        Next();

     private:
        friend class FstMapView;

        struct Frame {
            size_t address;
            uint64_t output;
            uint16_t next = 0;  // A node has at most 256 byte-labelled edges.
            bool final_pending = true;

            // Restore the ancestor's key after this frame and any collapsed tail.
            size_t restore_key_size = 0;
        };

        Cursor(const FstMapView* view,
               std::string_view lower_bound,
               milvus::OpContext* context,
               std::pmr::memory_resource* scratch);
        const FstMapView* view_;
        milvus::OpContext* context_;
        std::pmr::vector<Frame> stack_;
        std::pmr::string key_;
    };

    Cursor
    Select(std::string_view lower_bound = {},
           milvus::OpContext* context = nullptr,
           std::pmr::memory_resource* scratch =
               std::pmr::get_default_resource()) const;

 private:
    std::span<const uint8_t> bytes_;
    size_t root_ = 0;
    uint64_t term_count_ = 0;
};
}  // namespace avocet::extension
