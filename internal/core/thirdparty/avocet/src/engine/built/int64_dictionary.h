// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <memory_resource>
#include <vector>

#include "avocet/components.h"
#include "avocet/range.h"
#include "posting/posting_list.h"
#include "base/numeric_key.h"
#include "dictionary/directory_header.h"
#include "storage/build_payload.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
class ByteBuildRuns;

/** @brief Immutable int64 dictionary with bounded term blocks and encoded postings.
 * Owns all input content. This is the in-memory foundation for a sorted dictionary,
 * not a persisted format or an implementation of remote demand reads.
 */
// shortcut: narrow keys use int64 columns; add width codecs after size measurements.
class Int64Dictionary {
 public:
    /** @brief Consume unsorted key/docID pairs; empty documents retain coordinates.
     * Invalid coordinates propagate the posting builder's typed internal error.
     */
    Int64Dictionary(std::vector<KeyDocument> records,
                    uint64_t document_count,
                    NumericKeyType key_type = NumericKeyType::Int64,
                    DictionaryKind kind = DictionaryKind::Sorted,
                    milvus::OpContext* context = nullptr,
                    const std::string& payload_directory = {});

    // Borrow merged runs through construction; file-backed statistics and postings
    // avoid retaining occurrences. Final term metadata remains in heap.
    Int64Dictionary(ByteBuildRuns& records,
                    uint64_t document_count,
                    NumericKeyType key_type,
                    DictionaryKind kind,
                    milvus::OpContext* context,
                    const std::string& payload_directory);
    Int64Dictionary(const Int64Dictionary&) = delete;
    Int64Dictionary&
    operator=(const Int64Dictionary&) = delete;
    Int64Dictionary(Int64Dictionary&&) noexcept = default;
    Int64Dictionary&
    operator=(Int64Dictionary&&) noexcept = default;

    NumericKeyType
    KeyType() const noexcept {
        return key_type_;
    }

    uint64_t
    DocumentCount() const noexcept;
    size_t
    TermCount() const noexcept;

    // Includes this object, heap capacities and mapped pages; excludes allocator overhead.
    size_t
    MemoryUsage() const noexcept {
        return sizeof(*this) + first_keys_.capacity() * sizeof(int64_t) +
               terms_.capacity() * sizeof(Term) + postings_.MemoryUsage();
    }

    /** @brief Return an independent cursor, or nullopt for a missing key.
     * The cursor borrows this dictionary; calls on an immutable instance may run
     * concurrently. No I/O or allocation occurs during lookup. The cursor checks
     * the posting directory before returning and decodes blocks on demand.
     */
    std::optional<PostingCursor>
    Find(int64_t key) const;

    /** @brief Lazy ordered postings; the dictionary must remain alive and unmoved.
     * Returned posting cursors also borrow the dictionary's encoded bytes.
     */
    class RangeCursor {
     public:
        std::optional<PostingCursor>
        Next();

     private:
        friend class Int64Dictionary;

        RangeCursor(const Int64Dictionary* dictionary, size_t begin, size_t end)
            : dictionary_(dictionary), next_(begin), end_(end) {
        }

        const Int64Dictionary* dictionary_;
        size_t next_, end_;
    };

    RangeCursor
    Select(const avocet::Range<int64_t>& range) const;

    // OR validated query matches into the document-domain bitmap; partial output on error.
    template <NumericKey Key>
    void
    Union(std::span<const Key> keys,
          std::span<uint64_t> bitmap,
          milvus::OpContext* context) const;
    void
    UnionRange(const avocet::Range<int64_t>& range,
               std::span<uint64_t> bitmap,
               milvus::OpContext* context,
               std::pmr::memory_resource*) const;

    void
    WriteComponents(ComponentSink& sink, milvus::OpContext* context) const;
    void
    WriteComponents(const ComponentWriter& writer,
                    milvus::OpContext* context) const;

 private:
    // Optionally narrow the search through the first-key directory.
    size_t
    LowerBound(int64_t key, bool blocked) const;
    std::optional<PostingCursor>
    PostingAt(size_t index) const;

    struct Term {
        int64_t key;
        size_t posting_end;
        uint64_t document_frequency;
        uint32_t min_docid;
        uint32_t max_docid;
    };

    static constexpr size_t kTermsPerBlock = 512;
    uint64_t document_count_;
    NumericKeyType key_type_;
    DictionaryKind kind_;
    std::vector<int64_t> first_keys_;
    std::vector<Term> terms_;
    BuildPayload postings_;
};
}  // namespace avocet::detail
