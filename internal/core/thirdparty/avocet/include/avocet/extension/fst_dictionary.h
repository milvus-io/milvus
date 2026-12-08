// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/dictionary_terms.h"
#include "avocet/extension/key_filter.h"
#include "avocet/range.h"
#include "avocet/extension/fst_map.h"

namespace avocet::extension {
struct FstDictionaryData {
    std::vector<uint8_t> bytes;
    uint64_t metadata_bytes;
};

/** @brief Encode sorted terms as independent metadata records followed by an FST.
 * FST outputs are metadata byte offsets, not ordinals. Posting/position payloads
 * remain external and unchanged. Input keys are borrowed through this call only.
 */
FstDictionaryData
BuildFstDictionary(std::span<const DictionaryTerm> terms,
                   DictionaryDomain domain,
                   milvus::OpContext* context = nullptr);

/** @brief Borrow a complete Resident FST dictionary and its compact metadata.
 * Construction reconciles every FST output with exactly one metadata record,
 * validates domain/counts and optionally logical keys. It retains neither scratch
 * nor context. All bytes outlive this view/cursors; no payload I/O occurs here.
 */
class FstDictionaryView {
 public:
    FstDictionaryView(
        std::span<const uint8_t> bytes,
        uint64_t metadata_bytes,
        uint64_t term_count,
        DictionaryDomain domain,
        milvus::OpContext* context = nullptr,
        std::pmr::memory_resource* scratch = std::pmr::get_default_resource(),
        folly::FunctionRef<void(std::string_view)> validate_key = {});

    uint64_t
    TermCount() const noexcept {
        return fst_->TermCount();
    }

    std::optional<DictionaryTermMetadata>
    Find(std::string_view key, milvus::OpContext* context = nullptr) const;

    /** @brief Lazy ordered metadata; caller retains bounds, bytes, scratch/context.
     * Keys expire on Next/move/destruction. Discard the cursor after an exception.
     */
    class RangeCursor {
     public:
        RangeCursor(RangeCursor&&) noexcept = default;
        RangeCursor(const RangeCursor&) = delete;
        std::optional<DictionaryTerm>
        Next(const KeyFilter& predicate = {});

     private:
        friend class FstDictionaryView;
        RangeCursor(const FstDictionaryView* view,
                    avocet::Range<std::string_view> range,
                    milvus::OpContext* context,
                    std::pmr::memory_resource* scratch);
        const FstDictionaryView* view_;
        avocet::Range<std::string_view> range_;
        std::optional<FstMapView::Cursor> cursor_;
        milvus::OpContext* context_;
        bool done_ = false;
    };

    RangeCursor
    Select(const avocet::Range<std::string_view>& range,
           milvus::OpContext* context = nullptr,
           std::pmr::memory_resource* scratch =
               std::pmr::get_default_resource()) const;

 private:
    std::span<const uint8_t> metadata_;
    std::optional<FstMapView> fst_;
    DictionaryDomain domain_;
};
}  // namespace avocet::extension
