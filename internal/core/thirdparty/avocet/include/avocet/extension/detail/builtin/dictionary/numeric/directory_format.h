// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "avocet/extension/detail/builtin/base/term_descriptor.h"
#include "avocet/extension/detail/builtin/base/region.h"
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>
#include <utility>
#include "avocet/range.h"
#include "avocet/extension/detail/builtin/base/numeric_key.h"
#include "avocet/extension/detail/builtin/dictionary/directory_header.h"
#include "avocet/extension/detail/builtin/posting/posting_descriptors.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
class Int64BlockView;

struct DictionaryBlock {
    int64_t first_key;
    Region region;
};

struct IndexDirectory {
    uint64_t document_count;
    uint64_t term_count;
    uint64_t dictionary_bytes;
    uint64_t posting_bytes;
    std::vector<DictionaryBlock> blocks;
    NumericKeyType key_type = NumericKeyType::Int64;

    // Present in nonempty v2–v4 directories; v1 has no persisted upper bound.
    std::optional<int64_t> max_key;
    DictionaryKind kind = DictionaryKind::Sorted;
    bool compact_descriptors = false;
    bool shifted_keys = false;
};

inline constexpr size_t kResidentGlobalSearchMaxTerms = 1024;
inline constexpr size_t kIndexDirectoryHeaderBytes = kDirectoryBaseHeaderBytes;

// Validate the fixed header before allocating the directory buffer.
uint64_t
DirectoryEncodedSize(std::span<const uint8_t> header);

// V2 adds the maximum key; v3 permits compact descriptors; v4 permits shifted keys.
std::vector<uint8_t>
EncodeDirectory(const IndexDirectory& directory);
IndexDirectory
DecodeDirectory(std::span<const uint8_t> bytes);

/** @brief Validated directory borrowed from immutable, pinned entry bytes.
 * Construction validates every block without expanding the directory. The owner
 * must retain the bytes through this view and all lookups.
 */
class IndexDirectoryView {
 public:
    explicit IndexDirectoryView(std::span<const uint8_t> bytes,
                                milvus::OpContext* context = nullptr);
    NumericKeyType
    KeyType() const noexcept;

    DictionaryKind
    Kind() const noexcept {
        return static_cast<DictionaryKind>(bytes_[12]);
    }

    bool
    CompactDescriptors() const noexcept {
        return bytes_[8] >= 3;
    }

    bool
    ShiftedKeys() const noexcept {
        return bytes_[8] >= 4;
    }

    uint64_t
    DocumentCount() const noexcept;
    uint64_t
    TermCount() const noexcept;
    uint64_t
    DictionaryBytes() const noexcept;
    uint64_t
    PostingBytes() const noexcept;
    size_t
    BlockCount() const noexcept;

    // V1 returns nullopt; the v2–v4 footer is covered by metadata integrity.
    std::optional<int64_t>
    MaxKey() const;
    DictionaryBlock
    Block(size_t index) const;

    // Returns a candidate block; the key may still be absent from that block.
    std::optional<size_t>
    FindBlock(int64_t key) const;

    // Validate a borrowed block against this directory before querying it.
    Int64BlockView
    DecodeBlock(size_t index, std::span<const uint8_t> bytes) const;

 private:
    friend class ResidentSortedIndex;

    // Requires a fully validated Resident lease and full 512-term non-final blocks.
    // Returns the first ordinal >= key and whether it is an exact match.
    std::pair<size_t, bool>
    ResidentLowerBound(std::span<const uint8_t> dictionary, int64_t key) const;
    std::span<const uint8_t> bytes_;
    uint64_t document_count_, term_count_, dictionary_bytes_, posting_bytes_;
    size_t block_count_;
};

// Encode sorted terms; choose packed base/deltas only when smaller than raw keys.
std::vector<uint8_t>
EncodeInt64Block(std::span<const TermDescriptor> terms,
                 uint64_t document_count,
                 uint64_t posting_bytes);

/** @brief Validated borrowed block; lookup allocates nothing and performs no I/O.
 * The source must remain immutable and alive. Integrity checks belong to the
 * enclosing entry; structural validation cannot detect all valid-byte mutations.
 */
class Int64BlockView {
 public:
    Int64BlockView(std::span<const uint8_t> bytes,
                   uint64_t document_count,
                   uint64_t posting_bytes,
                   NumericKeyType key_type = NumericKeyType::Int64);
    size_t
    TermCount() const noexcept;
    int64_t
    FirstKey() const;
    int64_t
    LastKey() const;
    std::optional<TermDescriptor>
    Find(int64_t key) const;

    /** @brief Lazy descriptor scan; the immutable block bytes must outlive it. */
    class RangeCursor {
     public:
        std::optional<TermDescriptor>
        Next();

     private:
        friend class Int64BlockView;
        RangeCursor(std::span<const uint8_t> bytes,
                    size_t begin,
                    size_t end,
                    std::optional<PostingDescriptorView> compact);
        std::span<const uint8_t> bytes_;
        size_t next_, end_, descriptor_;
        std::optional<PostingDescriptorView> compact_;
    };

    RangeCursor
    Select(const avocet::Range<int64_t>& range) const;

 private:
    friend class ResidentSortedIndex;

    // Only the opened Resident owner may reuse blocks validated under its full lease.
    explicit Int64BlockView(std::span<const uint8_t> validated_bytes);
    size_t
    LowerBound(int64_t key) const;

    // Ordinals and key are supplied by the validated Resident owner's search.
    TermDescriptor
    DescriptorAt(size_t ordinal, int64_t key) const;
    RangeCursor
    SelectOrdinals(size_t begin, size_t end) const;

    // Resident already validated these immutable rows; consume only singleton docIDs.
    bool
    TryUnionSingletons(RangeCursor& cursor,
                       std::span<uint64_t> bitmap,
                       milvus::OpContext* context) const;
    std::span<const uint8_t> bytes_;
    uint16_t term_count_;
    std::optional<PostingDescriptorView> compact_;
};
}  // namespace avocet::detail
