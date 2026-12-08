// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string_view>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>
#include "base/term_descriptor.h"
#include "dictionary/dictionary_terms.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
inline constexpr size_t kBlockTreeMaxEntries = 48;

struct BlockTreeMetadataColumns {
    std::vector<uint8_t> stats, meta;
};

// Exact combined stats/meta size; validates input and allocates no output storage.
size_t
MeasureBlockTreeMetadata(std::span<const DictionaryTermMetadata> terms,
                         DictionaryDomain domain,
                         milvus::OpContext* context = nullptr);

// Own two columns for at most 48 real terms (child-block entries are not terms).
BlockTreeMetadataColumns
EncodeBlockTreeMetadata(std::span<const DictionaryTermMetadata> terms,
                        DictionaryDomain domain,
                        milvus::OpContext* context = nullptr);

/** @brief Resolve one persisted term against complete borrowed components.
 * The returned key borrows full_key; all ranges are component-relative scalars.
 * Singleton posting pointers are encoder state, never dereferenced. Positions
 * remain external, including for a singleton. Later bodies are validated by
 * their query cursors. Successful calls allocate no heap memory and retain no
 * component bytes or context.
 */
ByteTermDescriptor
ResolveBlockTreeTerm(
    std::string_view full_key,
    const DictionaryTermMetadata& term,
    uint64_t document_count,
    std::span<const uint8_t> postings,
    std::optional<std::span<const uint8_t>> positions = std::nullopt,
    milvus::OpContext* context = nullptr);

/** @brief Validated borrowed columns; no allocation or retained open context.
 * All bytes remain immutable and alive through cursors. Metadata deltas restart
 * at each block. This codec stores DF only, not Lucene frequencies/skip offsets.
 */
class BlockTreeMetadataView {
 public:
    BlockTreeMetadataView(std::span<const uint8_t> stats,
                          std::span<const uint8_t> meta,
                          size_t term_count,
                          DictionaryDomain domain,
                          milvus::OpContext* context = nullptr);

    size_t
    TermCount() const noexcept {
        return term_count_;
    }

    class Cursor {
     public:
        // No I/O or heap allocations. Borrows context through the cursor lifetime.
        std::optional<DictionaryTermMetadata>
        Next();

     private:
        friend class BlockTreeMetadataView;
        friend class BlockTreeBlockView;

        // Decode count entries (count > 0), materializing only the final record.
        std::optional<DictionaryTermMetadata>
        Advance(size_t count);

        Cursor(std::span<const uint8_t> stats,
               std::span<const uint8_t> meta,
               size_t count,
               bool positions,
               milvus::OpContext* context)
            : stats_(stats),
              meta_(meta),
              remaining_(count),
              positions_(positions),
              context_(context) {
        }

        std::span<const uint8_t> stats_, meta_;
        size_t remaining_, singletons_ = 0;
        uint64_t doc_pointer_ = 0, position_pointer_ = 0;
        std::optional<uint32_t> previous_singleton_;
        bool positions_;
        milvus::OpContext* context_;
    };

    Cursor
    Iterate(milvus::OpContext* context = nullptr) const {
        return Cursor(stats_, meta_, term_count_, positions_, context);
    }

 private:
    std::span<const uint8_t> stats_, meta_;
    size_t term_count_;
    bool positions_;
};
}  // namespace avocet::detail
