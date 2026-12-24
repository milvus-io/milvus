// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>
#include <variant>
#include "cachinglayer/CacheSlot.h"

#include "common/Types.h"
#include "index/contracts/IIndex.h"
#include "index/contracts/query/IIndexReaderBase.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/contracts/query/IPkLookupReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "index/scalar/sort/IndexStructure.h"
#include "index/scalar/sort/SortedMembership.h"
#include "index/scalar/sort/SortedLayout.h"

// Numeric and string indexes share one reader over one load-time layout.

namespace milvus::index {

namespace sorted_reader_detail {

struct SortedReaderState {
    std::shared_ptr<const TargetBitmap> valid_bitset;
    size_t total_num_rows{0};
    DataType value_type{DataType::NONE};
    bool nested{false};
    bool value_lookup{true};
};

// Queries over one SortedLayout, numeric or string. Every predicate becomes
// a set of ordinal ranges, answered from bitsets, postings or a scan of the
// row -> ordinal map, whichever costs least.
template <typename T>
class SortedStorageView {
 public:
    static constexpr bool kString = std::is_same_v<T, std::string_view>;
    static_assert(std::is_arithmetic_v<T> || kString);

    struct OpenArgs {
        // Built from the stored index at load. It maps rows to ordinals
        // itself when every row holds at most one value.
        std::shared_ptr<const SortedLayout<T>> layout;
    };

    explicit SortedStorageView(OpenArgs args);

    // Rows holding any of `values` (match), or valid rows holding none of
    // them (!match).
    TargetBitmap
    Membership(size_t count,
               const TargetBitmap& validity,
               size_t n,
               const T* values,
               bool match) const;

    // O(log n) point membership without materializing a full-row bitmap
    // (SORTED-equivalent PK lookup, design 20261119).
    bool
    Contain(const T& value) const;

    // PK-ordered find_first_n over the sorted keys (design 20261119).
    // bitset: 1 = filtered out, 0 = passes; returns PK-ordered row offsets
    // and whether more passing rows remain beyond the limit.
    std::pair<std::vector<int64_t>, bool>
    FindFirstN(int64_t limit, const BitsetTypeView& bitset) const;

    TargetBitmap
    Range(size_t count,
          const TargetBitmap& validity,
          const T& value,
          CompareOp op) const;

    TargetBitmap
    Range(size_t count,
          const TargetBitmap& validity,
          const T& lo,
          bool lo_inc,
          const T& hi,
          bool hi_inc) const;

    TargetBitmap
    PatternMatch(size_t count,
                 const TargetBitmap& validity,
                 std::string_view pattern,
                 PatternOp op) const
        requires kString;

    // Value of an ordinal below OrdinalCount().
    T
    ValueAt(size_t ordinal) const;

    // True when rows map to ordinals (one value per coordinate).
    bool
    HasOrdinals() const {
        return layout_->HasOrdinals();
    }

    size_t
    OrdinalAt(size_t row) const {
        return layout_->OrdinalAt(row);
    }

    int64_t
    MemoryUsage() const;

    int64_t
    FileUsage() const;

 private:
    bool
    ShouldSkip(const T& lower, const T& upper, CompareOp op) const;

    // Rows holding ordinals in any of `ranges` (match), or valid rows
    // holding none of them (!match).
    TargetBitmap
    SelectOrdinals(size_t count,
                   const TargetBitmap& validity,
                   const detail::SortedRanges& ranges,
                   bool match) const;

    std::shared_ptr<const SortedLayout<T>> layout_;
};

// Cost model of the blocked reader (engine version 7), which decides per
// query whether to scan the row -> entry map of its forward blocks or to
// write the postings of its key blocks. Scanning is one sequential pass with
// a fixed cost per row; writing grows with the match. These limits cap the
// per-row path at a small multiple of one scan on any machine: scan once
// the work of writing, in row units, exceeds count / divisor per scan.
inline constexpr size_t kNumericScanDivisor = 16;
inline constexpr size_t kStringScanDivisor = 32;
inline constexpr size_t kStringPostingWeight = 4;

inline bool
NumericScanPays(size_t count, size_t matched, size_t scans) {
    return scans <= kNumericScanDivisor &&
           matched > scans * (count / kNumericScanDivisor);
}

inline bool
StringScanPays(size_t count, size_t postings, size_t rows, size_t scans = 1) {
    return scans <= kStringScanDivisor &&
           postings * kStringPostingWeight + rows >
               scans * (count / kStringScanDivisor);
}

/**
 * @brief One key block of a blocked artifact (engine version 7), loaded as
 * a list-mode SortedLayout without ordinals.
 *
 * The blocked reader addresses a key block by entry: the index of a stored
 * numeric (value, row) pair, or of a string dictionary value. Forward blocks
 * map rows to global entries. A numeric layout keeps the stored pair order
 * (BuildOptions::keep_order), so entry e is posting position e and its key
 * is the ordinal whose postings hold e; a string entry is an ordinal. Entry
 * ranges the reader passes start and end on key boundaries.
 */
template <typename T>
class SortedKeyBlock {
 public:
    static constexpr bool kString = std::is_same_v<T, std::string_view>;

    explicit SortedKeyBlock(std::shared_ptr<const SortedLayout<T>> layout);

    size_t
    EntryCount() const;

    bool
    Contain(const T& key) const;

    // Appends, in key order, the largest unfiltered row of each key. A
    // numeric key equal to `tail`, the last key of the previous block, only
    // raises the last appended row. Returns true once another passing key
    // follows `cap` rows.
    bool
    AppendPkOffsets(const BitsetTypeView& mask,
                    size_t cap,
                    std::vector<int64_t>& rows,
                    std::optional<owned_t<T>>& tail) const;

    // First entry whose key is not less (!upper) or greater (upper) than
    // `key`.
    size_t
    Bound(const T& key, bool upper) const;

    // Sets or clears the rows of entries [first, end).
    void
    MarkRange(TargetBitmap& result, size_t first, size_t end, bool set) const;

    // Sets (match) or clears the rows of the keys in `values`.
    void
    MarkMembership(TargetBitmap& result,
                   size_t n,
                   const T* values,
                   bool match) const;

    // Calls visit(first, end) for the entry range of each key in `queries`,
    // ascending.
    template <typename Queries, typename Visit>
    void
    VisitMatches(const Queries& queries, Visit visit) const {
        const auto* offsets = layout_->PostingOffsets();
        detail::VisitSortedMatchRanges(layout_->KeysBegin(),
                                       layout_->KeysEnd(),
                                       queries,
                                       [&](size_t first, size_t end) {
                                           if constexpr (kString) {
                                               visit(first, end);
                                           } else {
                                               visit(offsets[first],
                                                     offsets[end]);
                                           }
                                       });
    }

    // Rows of entries [begin, end).
    size_t
    PostingRows(size_t begin, size_t end) const
        requires kString
    {
        return layout_->Rows(begin, end);
    }

    T
    ValueAt(size_t entry) const;

    void
    MarkPattern(TargetBitmap& result,
                std::string_view pattern,
                PatternOp op) const
        requires kString;

    int64_t
    MemoryUsage() const {
        return layout_->MemoryUsage();
    }

    int64_t
    FileUsage() const {
        return layout_->FileUsage();
    }

 private:
    size_t
    EntryOf(size_t ordinal) const {
        if constexpr (kString) {
            return ordinal;
        } else {
            return layout_->PostingOffsets()[ordinal];
        }
    }

    std::shared_ptr<const SortedLayout<T>> layout_;
};

}  // namespace sorted_reader_detail

/** @brief Keeps the sorted layout and validity in one cache cell. */
template <typename T>
struct SortedIndexStorage {
    struct OpenArgs {
        sorted_reader_detail::SortedReaderState state;
        typename sorted_reader_detail::SortedStorageView<T>::OpenArgs storage;
    };

    explicit SortedIndexStorage(OpenArgs args);

    cachinglayer::ResourceUsage
    CellByteSize() const;

    sorted_reader_detail::SortedReaderState state;
    ValidityKind validity_kind;
    sorted_reader_detail::SortedStorageView<T> values;
    std::shared_ptr<const TargetBitmap> json_exists;
};

template <typename T>
class SortedIndexReader;

/** @brief Owns a sorted storage version shared by request readers. */
template <typename T>
class SortedIndex final : public IIndex,
                          public std::enable_shared_from_this<SortedIndex<T>> {
 public:
    explicit SortedIndex(typename SortedIndexStorage<T>::OpenArgs args);
    explicit SortedIndex(std::shared_ptr<const SortedIndexStorage<T>> storage);
    SortedIndex(
        std::shared_ptr<cachinglayer::CacheSlot<SortedIndexStorage<T>>> slot,
        IndexMetadata metadata);

    SortedIndex(
        std::shared_ptr<cachinglayer::CacheSlot<SortedIndexStorage<T>>> slot,
        IndexMetadata metadata,
        cachinglayer::cid_t cell);

    IndexMetadata
    Metadata() const override;

    IIndexReaderBasePtr
    CreateReader(milvus::OpContext* op_ctx) const override;

    void
    CancelWarmup() const override;

 private:
    friend class SortedIndexReader<T>;
    friend class JsonPathIndex;
    friend class SortedIndexLoader;
    std::shared_ptr<const SortedIndexStorage<T>>
    PinStorage(milvus::OpContext* op_ctx) const;

    struct CachedStorage {
        std::shared_ptr<cachinglayer::CacheSlot<SortedIndexStorage<T>>> slot;
        IndexMetadata metadata;
        cachinglayer::cid_t cell;
    };
    std::variant<std::shared_ptr<const SortedIndexStorage<T>>, CachedStorage>
        storage_;
};

template <typename T>
class SortedIndexReader final
    : public IIndexReaderBase,
      public IPkLookupReader<T>,
      public IScalarValueReader<T>,
      public INullReader,
      public PatternMatchReaderAdapter<SortedIndexReader<T>, T> {
 public:
    static_assert(std::is_arithmetic_v<T> ||
                  std::is_same_v<T, std::string_view>);

    using OpenArgs = typename SortedIndexStorage<T>::OpenArgs;

    explicit SortedIndexReader(OpenArgs args);

    ~SortedIndexReader() override;

    void
    Prefetch() const override {
        (void)GetStorage();
    }

    ReaderCaps
    Caps() const override;

    Domain
    CoordDomain() const override;

    int64_t
    Count() const override;

    DataType
    ValueType() const override;

    TargetBitmap
    In(size_t n, const T* values) const override;

    TargetBitmap
    NotIn(size_t n, const T* values) const override;

    TargetBitmap
    Range(const T& value, CompareOp op) const override;

    TargetBitmap
    Range(const T& lo, bool lo_inc, const T& hi, bool hi_inc) const override;

    // IPkLookupReader: SORTED-equivalent PK lookup ops (design 20261119).
    bool
    Contain(const T& value) const override;

    std::pair<std::vector<int64_t>, bool>
    FindFirstN(int64_t limit, const BitsetTypeView& bitset) const override;

    std::optional<owned_t<T>>
    Lookup(int64_t offset) const override;

    bool
    HasValueLookup() const override;

    void
    Gather(const int64_t* offsets,
           int64_t count,
           const std::function<void(int64_t i, const T*, bool valid)>& out)
        const override;

    TargetBitmap
    IsNull() const override;

    TargetBitmap
    IsNotNull() const override;

    std::optional<BitmapValidity>
    SharedValidity() const override {
        const auto& storage = GetStorage();
        return BitmapValidity::Share(storage->validity_kind,
                                     storage->state.valid_bitset);
    }

 private:
    friend class SortedIndex<T>;
    SortedIndexReader(std::shared_ptr<const SortedIndex<T>> index,
                      milvus::OpContext* op_ctx);

    template <typename Derived, typename U, bool DelegateShouldUseForOp>
    friend class PatternMatchReaderAdapter;

    template <typename U = T,
              std::enable_if_t<std::is_same_v<U, std::string_view>, int> = 0>
    TargetBitmap
    PatternMatchImpl(std::string_view pattern, PatternOp op) const {
        const auto& storage = GetStorage();
        return storage->values.PatternMatch(storage->state.total_num_rows,
                                            *storage->state.valid_bitset,
                                            pattern,
                                            op);
    }

    const std::shared_ptr<const SortedIndexStorage<T>>&
    GetStorage() const {
        std::call_once(storage_once_,
                       [this] { storage_ = index_->PinStorage(op_ctx_); });
        return storage_;
    }

    std::shared_ptr<const SortedIndex<T>> index_;
    milvus::OpContext* const op_ctx_;
    mutable std::once_flag storage_once_;
    mutable std::shared_ptr<const SortedIndexStorage<T>> storage_;
};

}  // namespace milvus::index
