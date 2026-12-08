// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <string_view>
#include <optional>
#include <vector>
#include <span>
#include "avocet/range.h"
#include "avocet/extension/detail/builtin/dictionary/bytes/prefix_byte_keys.h"
#include "avocet/extension/detail/builtin/posting/posting_descriptors.h"
#include "avocet/extension/detail/builtin/dictionary/matching/key_filter.h"
#include <memory_resource>
#include <string>
#include <utility>
#include "avocet/extension/detail/builtin/base/term_descriptor.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
// Physical v1 layout limit, not a runtime cache/build budget.
inline constexpr uint64_t kMaximumByteBlockBytes =
    uint64_t{UINT32_MAX} + 14 + 39 * 512;
std::vector<uint8_t>
EncodeByteBlock(std::span<const ByteTermDescriptor> terms,
                uint64_t document_count,
                uint64_t posting_bytes,
                std::optional<uint64_t> position_bytes = std::nullopt,
                bool compact_descriptors = false,
                bool fixed_width_keys = false,
                bool narrow_offsets = false);

/** @brief Borrow a validated byte-key block and its posting descriptors.
 * Construction and point lookup allocate nothing. Find borrows the caller key;
 * range keys may borrow caller scratch until it changes. Cursors borrow pinned
 * bytes, not the view object. position_bytes selects positioned descriptors; payloads
 * are validated later by their respective cursors.
 */
class ByteBlockView {
 public:
    ByteBlockView(std::span<const uint8_t> bytes,
                  uint64_t document_count,
                  uint64_t posting_bytes,
                  std::optional<uint64_t> position_bytes = std::nullopt,
                  bool allow_compact = true,
                  bool allow_fixed_keys = true,
                  bool allow_narrow_offsets = true);

    // Validate the shared prefix once; scratch holds only its final scalar plus a suffix.
    void
    ValidateUtf8(milvus::OpContext* context, std::pmr::string& scratch) const;
    size_t
    TermCount() const noexcept;

    bool
    HasCompactDescriptors() const noexcept {
        return compact_.has_value();
    }

    // Compare complete boundary keys without reconstructing either key.
    int
    CompareFirstKey(std::string_view key) const;
    int
    CompareLastKey(std::string_view key) const;
    std::optional<ByteTermDescriptor>
    Find(std::string_view key) const;

    class RangeCursor {
     public:
        std::optional<ByteTermDescriptor>
        // Borrow predicate only for this call; reject keys before reading descriptors.
        // Reuse caller scratch for the current key; exceptions invalidate this cursor.
        Next(std::pmr::string& scratch,
             const KeyFilter& predicate = {},
             milvus::OpContext* context = nullptr);

        // Advance without reconstructing a key; the returned descriptor's key is empty.
        std::optional<ByteTermDescriptor>
        NextPosting();

        // After Next reaches EOF, borrows its final rejection prefix until scratch changes.
        std::string_view
        RejectedPrefix() const noexcept {
            return rejected_prefix_;
        }

     private:
        friend class ByteBlockView;

        RangeCursor(PrefixByteKeyBlockView keys,
                    std::span<const uint8_t> descriptors,
                    size_t begin,
                    size_t end,
                    bool with_positions,
                    std::optional<PostingDescriptorView> compact)
            : keys_(keys),
              descriptors_(descriptors),
              next_(begin),
              end_(end),
              with_positions_(with_positions),
              compact_(std::move(compact)) {
        }

        PrefixByteKeyBlockView keys_;
        std::span<const uint8_t> descriptors_;
        size_t next_, end_;
        bool with_positions_;
        std::optional<PostingDescriptorView> compact_;
        std::string_view rejected_prefix_;
    };

    RangeCursor
    Select(const avocet::Range<std::string_view>& range) const;

 private:
    friend class ByteDictionaryView;
    friend class OpenedByteIndex;

    // Owners may reuse validation only while the same immutable bytes stay pinned.
    ByteBlockView(std::span<const uint8_t> validated_bytes,
                  bool with_positions);
    PrefixByteKeyBlockView keys_;

    // Legacy offset table/records, or compact marker/rows and optional positions.
    std::span<const uint8_t> descriptors_;
    bool with_positions_;
    std::optional<PostingDescriptorView> compact_;
};
}  // namespace avocet::detail
