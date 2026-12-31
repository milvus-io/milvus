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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>
#include <variant>
#include "cachinglayer/CacheSlot.h"
#include "folly/Function.h"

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
#include "index/scalar/sort/SortedStringPostingList.h"

// Numeric and string indexes share one public reader. Their distinct persisted
// layouts and search algorithms remain private typed storage views.

namespace milvus::index {

// Owns one loader-created local file and its read-only mapping. Readers retain
// this object through type-erased/shared layout ownership; destruction unmaps
// before unlinking the file.
class SortedMmapOwner final {
 public:
    SortedMmapOwner(char* data,
                    size_t mapped_size,
                    size_t logical_size,
                    std::string path);
    ~SortedMmapOwner();

    SortedMmapOwner(const SortedMmapOwner&) = delete;
    SortedMmapOwner&
    operator=(const SortedMmapOwner&) = delete;

    const uint8_t*
    Data() const;

    size_t
    MappedSize() const;

    size_t
    LogicalSize() const;

 private:
    char* data_{nullptr};
    size_t mapped_size_{0};
    size_t logical_size_{0};
    std::string path_;
};

struct SortedStringPostingView {
    const uint8_t* data{nullptr};
    size_t size{0};

    uint32_t
    At(size_t index) const;
};

// A packed string or posting offset table stores each entry's section offset
// modulo 2^32. Adjacent entries differ by 4 + payload bytes, and the writer
// keeps that difference in [4, 2^32), so a stored offset smaller than its
// predecessor marks exactly one wrap. The table keeps only the wrap positions,
// about one per 4 GiB of section bytes.
class SortedStringOffsetTable {
 public:
    // Validates a little-endian uint32 offset table and records its wraps.
    // Throws DataFormatBroken if the first offset is not 0 or if two adjacent
    // offsets differ by less than 4 bytes.
    static SortedStringOffsetTable
    Scan(const uint8_t* table, size_t count);

    // Returns the true section offset of entry `index` from its stored value.
    // Defined inline: queries unwrap one offset per value they visit.
    uint64_t
    Unwrap(size_t index, uint32_t stored) const {
        const auto wraps = static_cast<uint64_t>(
            std::upper_bound(wraps_.begin(), wraps_.end(), index) -
            wraps_.begin());
        return static_cast<uint64_t>(stored) + (wraps << 32);
    }

    size_t
    WrapCount() const {
        return wraps_.size();
    }

 private:
    // Sorted indexes i where stored[i] < stored[i - 1].
    std::vector<uint32_t> wraps_;
};

// Parsed string dictionary/posting representation shared by the reader and
// artifact serializer. Implementations may own heap vectors or packed mmap
// bytes; query signatures never expose that load-time choice.
class SortedStringLayout {
 public:
    virtual ~SortedStringLayout() = default;

    virtual size_t
    UniqueCount() const = 0;

    virtual std::string_view
    Value(size_t index) const = 0;

    virtual SortedStringPostingView
    Posting(size_t index) const = 0;

    // Total rows in postings [begin, end). Used only to choose a query
    // strategy, so a corrupt payload may yield any value here.
    virtual size_t
    PostingRows(size_t begin, size_t end) const;

    virtual int64_t
    MemoryUsage() const = 0;

    virtual int64_t
    FileUsage() const = 0;

    std::vector<int32_t>
    BuildOffsets(size_t total_num_rows) const;

    static std::shared_ptr<const SortedStringLayout>
    FromHeap(std::vector<std::string> unique_values,
             std::vector<SortedStringPostingList> posting_lists,
             size_t total_num_rows);

    static std::shared_ptr<const SortedStringLayout>
    FromPackedHeap(std::vector<uint8_t> packed);

    static std::shared_ptr<const SortedStringLayout>
    FromPackedMmap(std::shared_ptr<SortedMmapOwner> owner);
};

namespace sorted_reader_detail {

// Scanning the row -> position map is one sequential pass with a fixed cost
// per row, cheaper than a raw column scan at any selectivity. Writing matched
// rows one at a time grows with the match: a random bit write per row, plus a
// posting lookup per string value that costs a few row writes. These limits
// are not a tuned crossover; they cap the per-row path at a small multiple of
// one scan on any machine. Deciding reads O(1) entries for numeric data and
// packed strings, the layout every loaded index uses. Scan
// once the work of writing, in row units, exceeds count / divisor.
inline constexpr size_t kNumericScanDivisor = 16;
inline constexpr size_t kStringScanDivisor = 32;
inline constexpr size_t kStringPostingWeight = 4;

// IN values that are not adjacent in sorted order match several position
// ranges, one vectorized scan each, so the budget grows with the scan count.
// A scalar lookup per row costs about as much as writing every row, so it
// never pays.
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

struct SortedReaderState {
    std::shared_ptr<const TargetBitmap> valid_bitset;
    const int32_t* idx_to_offsets{nullptr};
    size_t idx_to_offsets_size{0};
    std::shared_ptr<const void> idx_to_offsets_owner;
    size_t idx_to_offsets_heap_bytes{0};
    size_t idx_to_offsets_file_bytes{0};
    // Null rows hold positions other than -1 in idx_to_offsets: older numeric
    // builders left them at 0 or out of range. Set only for a file-backed
    // map, which the loader keeps read-only as persisted; in a heap map the
    // loader resets those rows to -1 and leaves this unset. A positive
    // position scan of a flagged map also matches null rows, so the numeric
    // storage view masks those scan results, and only those, with validity.
    // The current builders write -1 and never set this, so it is never set
    // for blocked forward cells (engine 7), which only they write, nor for
    // strings.
    bool nulls_hold_positions{false};
    size_t total_num_rows{0};
    DataType value_type{DataType::NONE};
    bool nested{false};
    bool value_lookup{true};
};

template <typename T>
class SortedStorageView {
 public:
    static_assert(std::is_arithmetic_v<T>);

    struct OpenArgs {
        const IndexStructure<T>* data{nullptr};
        size_t size{0};
        std::shared_ptr<const void> data_owner;
        size_t data_heap_bytes{0};
        size_t data_file_bytes{0};
    };

    explicit SortedStorageView(OpenArgs args);

    // Rows holding any of `values` (match), or valid rows holding none of
    // them (!match). `positions` and `nulls_hold_positions` are as for Range.
    TargetBitmap
    Membership(size_t count,
               const TargetBitmap& validity,
               const int32_t* positions,
               bool nulls_hold_positions,
               size_t n,
               const T* values,
               bool match) const;

    void
    MarkMembership(TargetBitmap& result,
                   size_t n,
                   const T* values,
                   bool match) const;

    template <typename Queries, typename Visit>
    void
    VisitMatches(const Queries& keys, Visit visit) const {
        detail::VisitSortedMatchRanges(
            data_.data, data_.data + data_.size, keys, visit);
    }

    // O(log n) point membership without materializing a full-row bitmap
    // (SORTED-equivalent PK lookup, design 20261119).
    bool
    Contain(const T& value) const;

    // PK-ordered find_first_n over the sorted data (design 20261119).
    // bitset: 1 = filtered out, 0 = passes; returns PK-ordered row offsets
    // and whether more passing rows remain beyond the limit.
    std::pair<std::vector<int64_t>, bool>
    FindFirstN(int64_t limit, const BitsetTypeView& bitset) const;

    // Append in global key order. Return true only for another distinct
    // passing key beyond cap. Numeric duplicates can span adjacent cells.
    bool
    AppendPkOffsets(const BitsetTypeView& mask,
                    size_t cap,
                    std::vector<int64_t>& rows,
                    std::optional<T>& tail) const;

    // `positions` is the row -> position map (SortedReaderState
    // idx_to_offsets) when every row has at most one value, else nullptr.
    // `nulls_hold_positions` is SortedReaderState::nulls_hold_positions; when
    // set, a result scanned from `positions` is masked with `validity`.
    TargetBitmap
    Range(size_t count,
          const TargetBitmap& validity,
          const int32_t* positions,
          bool nulls_hold_positions,
          const T& value,
          CompareOp op) const;

    TargetBitmap
    Range(size_t count,
          const TargetBitmap& validity,
          const int32_t* positions,
          bool nulls_hold_positions,
          const T& lo,
          bool lo_inc,
          const T& hi,
          bool hi_inc) const;

    size_t
    Bound(const T& key, bool upper) const;

    void
    MarkRange(TargetBitmap& result, size_t first, size_t end, bool set) const;

    T
    ValueAt(size_t index) const;

    bool
    ValidReverseIndex(int32_t index) const;

    int64_t
    MemoryUsage() const;

    int64_t
    FileUsage() const;

 private:
    bool
    ShouldSkip(const T& lower, const T& upper, CompareOp op) const;

    // Rows whose values sit at sorted positions [first, last).
    TargetBitmap
    SelectPositions(size_t count,
                    const TargetBitmap& validity,
                    const int32_t* positions,
                    bool nulls_hold_positions,
                    const IndexStructure<T>* first,
                    const IndexStructure<T>* last) const;

    OpenArgs data_;
};

template <>
class SortedStorageView<std::string_view> {
 public:
    struct OpenArgs {
        std::shared_ptr<const SortedStringLayout> layout;
    };

    explicit SortedStorageView(OpenArgs args);

    // Rows holding any of `values` (match), or valid rows holding none of
    // them (!match). `positions` and the unused flag are as for Range.
    TargetBitmap
    Membership(size_t count,
               const TargetBitmap& validity,
               const int32_t* positions,
               bool nulls_hold_positions,
               size_t n,
               const std::string_view* values,
               bool match) const;

    void
    MarkMembership(TargetBitmap& result,
                   size_t n,
                   const std::string_view* values,
                   bool match) const;

    // `keys` is a contiguous range, strictly increasing and inside
    // [first value, last value]; the blocked reader passes each key block
    // the keys between its bounds. Calls visit(i, i + 1) for each unique
    // ordinal i whose value equals a key, in increasing order.
    template <typename Queries, typename Visit>
    void
    VisitMatches(const Queries& keys, Visit visit) const {
        VisitMatchedOrdinals(
            std::span<const std::string_view>(std::ranges::data(keys),
                                              std::ranges::size(keys)),
            [&](size_t i) { visit(i, i + 1); });
    }

    size_t
    PostingRows(size_t begin, size_t end) const {
        return layout_->PostingRows(begin, end);
    }

    // O(log n) point membership without materializing a full-row bitmap
    // (SORTED-equivalent PK lookup, design 20261119).
    bool
    Contain(const std::string_view& value) const;

    // PK-ordered find_first_n over the sorted string layout (design 20261119).
    std::pair<std::vector<int64_t>, bool>
    FindFirstN(int64_t limit, const BitsetTypeView& bitset) const;

    // Append in global key order. Return true only for another distinct
    // passing key beyond cap. Numeric duplicates can span adjacent cells.
    bool
    AppendPkOffsets(const BitsetTypeView& mask,
                    size_t cap,
                    std::vector<int64_t>& rows,
                    std::optional<std::string>& tail) const;

    // `positions` is the row -> unique value ordinal map (SortedReaderState
    // idx_to_offsets) when every row has at most one value, else nullptr.
    // `nulls_hold_positions` keeps the numeric view's signature and is
    // unused: the loader never sets it for strings.
    TargetBitmap
    Range(size_t count,
          const TargetBitmap& validity,
          const int32_t* positions,
          bool nulls_hold_positions,
          const std::string_view& value,
          CompareOp op) const;

    TargetBitmap
    Range(size_t count,
          const TargetBitmap& validity,
          const int32_t* positions,
          bool nulls_hold_positions,
          const std::string_view& lo,
          bool lo_inc,
          const std::string_view& hi,
          bool hi_inc) const;

    size_t
    Bound(const std::string_view& key, bool upper) const;

    void
    MarkRange(TargetBitmap& result, size_t first, size_t end, bool set) const;

    std::string_view
    ValueAt(size_t index) const;

    bool
    ValidReverseIndex(int32_t index) const;

    int64_t
    MemoryUsage() const;

    int64_t
    FileUsage() const;

    void
    MarkPattern(TargetBitmap& result,
                std::string_view pattern,
                PatternOp op) const;

 private:
    // The search runs in SortedIndexReader.cpp, where the concrete layouts
    // are visible, so that the probes of a packed layout are direct calls
    // that the compiler inlines instead of a virtual Value() call per probe.
    // The visitor is type-erased: it runs once per matched ordinal, while
    // the probes run once per level and key.
    void
    VisitMatchedOrdinals(std::span<const std::string_view> keys,
                         folly::FunctionRef<void(size_t)> visit) const;

    std::shared_ptr<const SortedStringLayout> layout_;
};

}  // namespace sorted_reader_detail

/** @brief Keeps sorted values, validity and reverse offsets in one cache cell. */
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

    bool
    IsCached() const override;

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
    Prefetch(milvus::OpContext* ctx = nullptr) const override {
        (void)GetStorage(ctx);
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
        TargetBitmap result(storage->state.total_num_rows, false);
        storage->values.MarkPattern(result, pattern, op);
        return result;
    }

    const std::shared_ptr<const SortedIndexStorage<T>>&
    GetStorage(milvus::OpContext* ctx = nullptr) const {
        std::call_once(storage_once_, [this, ctx] {
            storage_ = index_->PinStorage(ctx ? ctx : op_ctx_);
        });
        return storage_;
    }

    std::shared_ptr<const SortedIndex<T>> index_;
    milvus::OpContext* const op_ctx_;
    mutable std::once_flag storage_once_;
    mutable std::shared_ptr<const SortedIndexStorage<T>> storage_;
};

}  // namespace milvus::index
