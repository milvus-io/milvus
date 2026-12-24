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
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/Types.h"
#include "index/scalar/sort/IndexStructure.h"
#include "index/scalar/sort/SortedStringPostingList.h"

namespace milvus::index {

// Bias added to ordinals stored as W: int8 and int16 shift by their minimum
// so that 2^8 and 2^16 ordinals fit; int32 stores ordinals unchanged.
template <typename W>
constexpr int64_t
SortedOrdinalBias() {
    if constexpr (sizeof(W) < sizeof(int32_t)) {
        return std::numeric_limits<W>::min();
    } else {
        return 0;
    }
}

// Zero-filled writable storage for a whole sorted layout. `mapped` marks a
// file mapping, reported as file rather than memory usage.
struct SortedRegion {
    uint8_t* data{nullptr};
    size_t size{0};
    std::shared_ptr<const void> owner;
    bool mapped{false};
};
using SortedRegionAllocator = std::function<SortedRegion(size_t bytes)>;

// One distinct value. The `a_` member matches IndexStructure so the
// sorted-match helpers in SortedMembership.h apply to the dictionary.
template <typename T>
struct SortedKey {
    T a_;
};

// Random-access iterator over string keys stored as offsets into one byte
// array. It yields keys by value, so the standard searches and the
// sorted-match helpers read numeric and string dictionaries alike.
class SortedStringKeyIterator {
 public:
    using iterator_category = std::random_access_iterator_tag;
    using value_type = SortedKey<std::string_view>;
    using difference_type = std::ptrdiff_t;
    using pointer = void;
    using reference = value_type;

    SortedStringKeyIterator() = default;
    SortedStringKeyIterator(const uint64_t* offsets,
                            const char* bytes,
                            difference_type index)
        : offsets_(offsets), bytes_(bytes), index_(index) {
    }

    reference
    operator*() const {
        return (*this)[0];
    }
    reference
    operator[](difference_type n) const {
        const auto i = static_cast<size_t>(index_ + n);
        return {std::string_view(bytes_ + offsets_[i],
                                 offsets_[i + 1] - offsets_[i])};
    }
    SortedStringKeyIterator&
    operator++() {
        ++index_;
        return *this;
    }
    SortedStringKeyIterator
    operator++(int) {
        auto copy = *this;
        ++index_;
        return copy;
    }
    SortedStringKeyIterator&
    operator--() {
        --index_;
        return *this;
    }
    SortedStringKeyIterator
    operator--(int) {
        auto copy = *this;
        --index_;
        return copy;
    }
    SortedStringKeyIterator&
    operator+=(difference_type n) {
        index_ += n;
        return *this;
    }
    SortedStringKeyIterator&
    operator-=(difference_type n) {
        index_ -= n;
        return *this;
    }
    friend SortedStringKeyIterator
    operator+(SortedStringKeyIterator it, difference_type n) {
        return it += n;
    }
    friend SortedStringKeyIterator
    operator+(difference_type n, SortedStringKeyIterator it) {
        return it += n;
    }
    friend SortedStringKeyIterator
    operator-(SortedStringKeyIterator it, difference_type n) {
        return it -= n;
    }
    friend difference_type
    operator-(const SortedStringKeyIterator& a,
              const SortedStringKeyIterator& b) {
        return a.index_ - b.index_;
    }
    friend bool
    operator==(const SortedStringKeyIterator& a,
               const SortedStringKeyIterator& b) {
        return a.index_ == b.index_;
    }
    friend auto
    operator<=>(const SortedStringKeyIterator& a,
                const SortedStringKeyIterator& b) {
        return a.index_ <=> b.index_;
    }

 private:
    const uint64_t* offsets_{nullptr};
    const char* bytes_{nullptr};
    difference_type index_{0};
};

template <typename T>
class SortedLayoutBuilder;

// Key storage of a layout. While the layout is built, keys are appended to
// heap vectors; WriteTo() then moves them into the layout region, after
// which the keys are read in place. The two classes share one interface so
// the layout and its builder never branch on the key type.

// Numeric keys: one SortedKey<T> per key.
template <typename T>
class SortedFixedKeys {
 public:
    using Iterator = const SortedKey<T>*;

    // Appends the next key. Returns false, adding nothing, unless it does
    // not decrease and differs from the previous key in bits, so -0.0 and
    // 0.0 stay distinct keys. With `ordered` unset any key is appended.
    bool
    Append(T key, bool ordered = true) {
        if (ordered && !keys_.empty()) {
            const auto& last = keys_.back().a_;
            if (key < last || std::memcmp(&key, &last, sizeof(T)) == 0) {
                return false;
            }
        }
        keys_.push_back({key});
        ++count_;
        return true;
    }

    void
    Reserve(size_t keys, size_t /*key_bytes*/) {
        keys_.reserve(keys);
    }

    size_t
    Count() const {
        return count_;
    }

    // Key `ordinal` before WriteTo().
    T
    Pending(size_t ordinal) const {
        return keys_[ordinal].a_;
    }

    // Drops every key before WriteTo().
    void
    Clear() {
        keys_.clear();
        count_ = 0;
    }

    // Region bytes WriteTo() fills.
    size_t
    Bytes() const {
        return keys_.size() * sizeof(SortedKey<T>);
    }

    // Moves the keys to `at`, which must be 8-byte aligned.
    void
    WriteTo(uint8_t* at) {
        auto* stored = reinterpret_cast<SortedKey<T>*>(at);
        std::copy(keys_.begin(), keys_.end(), stored);
        std::vector<SortedKey<T>>().swap(keys_);
        stored_ = stored;
    }

    Iterator
    Begin() const {
        return stored_;
    }

    T
    At(size_t ordinal) const {
        return stored_[ordinal].a_;
    }

 private:
    std::vector<SortedKey<T>> keys_;
    size_t count_{0};
    const SortedKey<T>* stored_{nullptr};
};

// String keys: key o is bytes [offsets[o], offsets[o + 1]). In the region
// the U + 1 offsets come first, then the bytes.
class SortedStringKeys {
 public:
    using Iterator = SortedStringKeyIterator;

    // Appends the next key. Returns false, adding nothing, unless it is
    // greater than the previous key.
    bool
    Append(std::string_view key) {
        if (Count() != 0) {
            const auto last_begin = offsets_[offsets_.size() - 2];
            const std::string_view last(bytes_.data() + last_begin,
                                        bytes_.size() - last_begin);
            if (!(last < key)) {
                return false;
            }
        }
        bytes_.insert(bytes_.end(), key.begin(), key.end());
        offsets_.push_back(bytes_.size());
        ++count_;
        return true;
    }

    void
    Reserve(size_t keys, size_t key_bytes) {
        offsets_.reserve(keys + 1);
        bytes_.reserve(key_bytes);
    }

    size_t
    Count() const {
        return count_;
    }

    size_t
    Bytes() const {
        return offsets_.size() * sizeof(uint64_t) + bytes_.size();
    }

    void
    WriteTo(uint8_t* at) {
        auto* offsets = reinterpret_cast<uint64_t*>(at);
        std::copy(offsets_.begin(), offsets_.end(), offsets);
        auto* bytes = reinterpret_cast<char*>(offsets + offsets_.size());
        if (!bytes_.empty()) {
            std::memcpy(bytes, bytes_.data(), bytes_.size());
        }
        std::vector<uint64_t>().swap(offsets_);
        std::vector<char>().swap(bytes_);
        stored_offsets_ = offsets;
        stored_bytes_ = bytes;
    }

    Iterator
    Begin() const {
        return {stored_offsets_, stored_bytes_, 0};
    }

    std::string_view
    At(size_t ordinal) const {
        return Begin()[static_cast<std::ptrdiff_t>(ordinal)].a_;
    }

 private:
    std::vector<uint64_t> offsets_{0};
    std::vector<char> bytes_;
    size_t count_{0};
    const uint64_t* stored_offsets_{nullptr};
    const char* stored_bytes_{nullptr};
};

template <typename T>
using SortedKeys = std::conditional_t<std::is_same_v<T, std::string_view>,
                                      SortedStringKeys,
                                      SortedFixedKeys<T>>;

// Every section of a layout region starts at a multiple of this.
inline constexpr size_t kSortedSectionAlign = 64;

// Upper bound of the region SortedLayoutBuilder::Finish allocates for
// `rows` coordinates holding `values` values in all, with string keys of
// `key_bytes` bytes in all (0 for numeric keys). Load estimates use it, so
// it must cover every section Finish writes.
constexpr uint64_t
SortedLayoutBytesBound(uint64_t rows, uint64_t values, uint64_t key_bytes) {
    const uint64_t words = (rows + 63) / 64;
    // Per key: an 8-byte numeric key or string offset, a 4-byte posting
    // offset; one more of each closes the offsets.
    const uint64_t keys = (values + 1) * (8 + 4) + key_bytes;
    // Bitsets exist only up to SORT_BITSET_MODE_MAX_VALUES keys; otherwise
    // a 4-byte row id per value.
    const uint64_t bitsets =
        uint64_t{SORT_BITSET_MODE_MAX_VALUES} * words * sizeof(uint64_t);
    const uint64_t postings = values * sizeof(uint32_t);
    const uint64_t nan_rows = words * sizeof(uint64_t);
    const uint64_t ordinals = rows * sizeof(int32_t);
    constexpr uint64_t kSections = 6;
    return keys + (bitsets > postings ? bitsets : postings) + nan_rows +
           ordinals + kSections * kSortedSectionAlign;
}

// Upper bound of the region of a list-mode layout without ordinals, built
// from one stored key block of `entries` entries in `payload_bytes` bytes:
// numeric (value, row) pairs, or a packed string dictionary slice.
template <typename T>
constexpr uint64_t
SortedKeyBlockBytesBound(uint64_t entries, uint64_t payload_bytes) {
    constexpr uint64_t kSections = 3;
    if constexpr (std::is_same_v<T, std::string_view>) {
        // The payload already holds a 4-byte offset, length and count per
        // key and a 4-byte id per row; the layout holds 8 + 4 bytes per key
        // plus the same bytes and rows.
        return payload_bytes + 8 + kSections * kSortedSectionAlign;
    } else {
        return entries * (sizeof(SortedKey<T>) + 2 * sizeof(uint32_t)) +
               sizeof(uint32_t) + kSections * kSortedSectionAlign;
    }
}

// Calls fn(W{}) with the stored ordinal type W for a width of 1, 2 or 4
// bytes; does nothing for 0 (no ordinals).
template <typename Fn>
void
DispatchOrdinalWidth(size_t width, Fn&& fn) {
    switch (width) {
        case sizeof(int8_t):
            fn(int8_t{});
            break;
        case sizeof(int16_t):
            fn(int16_t{});
            break;
        case sizeof(int32_t):
            fn(int32_t{});
            break;
        default:
            break;
    }
}

/**
 * @brief Load-time inverted layout of a sorted index, numeric or string.
 *
 * Built once at load from the stored index, whose persisted format is
 * unchanged. Distinct values form a sorted dictionary; ordinal o names the
 * o-th key. Numeric keys are a SortedKey<T> array; string keys are bytes
 * sliced by U + 1 offsets. Rows holding key o are kept in one of two modes,
 * chosen per index by the distinct-value count U:
 *   - bitset mode (U <= max_bitset_values): one count-bit bitset per key;
 *   - list mode: rows of all keys stored contiguously, sliced by
 *     `posting_offsets`.
 * `posting_offsets` (U + 1 prefix sums) is kept in both modes so callers can
 * price a query by matched rows.
 *
 * When every row holds at most one value, the layout also maps rows to
 * ordinals in the narrowest of int8, int16 or int32 that holds every
 * ordinal. Ordinals are stored biased by the type's minimum, so the signed
 * SIMD range kernels apply and ordinal order is kept (see
 * SortedOrdinalBias). Rows without a value store ordinal 0; callers gate
 * them with validity.
 *
 * All sections live in one region, allocated once U is known: a heap block,
 * or a local file mapped by the caller's allocator for mmap loads.
 */
template <typename T>
class SortedLayout {
 public:
    static constexpr bool kString = std::is_same_v<T, std::string_view>;
    static_assert(std::is_arithmetic_v<T> || kString);

    using KeyIterator = typename SortedKeys<T>::Iterator;

    struct BuildOptions {
        size_t max_bitset_values{
            static_cast<size_t>(SORT_BITSET_MODE_MAX_VALUES)};
        // Every coordinate holds at most one value (scalar fields).
        bool one_value_per_coordinate{true};
        // Every coordinate must hold a value (non-nullable nested elements).
        bool require_full_coverage{false};
        // Numeric only: keep the stored pair order. Equal consecutive values
        // still form one key, but keys need not increase and NaN is a key,
        // so row positions in the postings equal the stored pair indexes.
        // Blocked artifacts address pairs by those indexes.
        bool keep_order{false};
        // Track which rows hold a value (BuildResult::validity). Off only
        // for layouts of a slice of the rows, with neither of the checks
        // above.
        bool track_validity{true};
        // Null allocates the region on the heap.
        SortedRegionAllocator allocate;
    };

    struct BuildResult {
        std::shared_ptr<const SortedLayout> layout;
        // Rows holding a value, NaN included; empty without
        // BuildOptions::track_validity.
        TargetBitmap validity;
    };

    /**
     * @brief Build a numeric layout from pairs sorted by value.
     * Floating-point pairs may hold NaN anywhere, and finite values may then
     * be out of order; they are sorted here.
     * @throws DataFormatBroken on rows outside [0, count), on duplicate rows
     * when one_value_per_coordinate is set, or on missing rows when
     * require_full_coverage is set.
     */
    static BuildResult
    Build(const IndexStructure<T>* data,
          size_t size,
          size_t count,
          const BuildOptions& options)
        requires(!kString);

    /** @brief Build a string layout from sorted distinct values. */
    static BuildResult
    Build(const std::vector<std::string>& values,
          const std::vector<SortedStringPostingList>& postings,
          size_t count,
          const BuildOptions& options)
        requires kString;

    size_t
    UniqueCount() const {
        return unique_;
    }

    KeyIterator
    KeysBegin() const {
        return keys_.Begin();
    }

    KeyIterator
    KeysEnd() const {
        return KeysBegin() + static_cast<std::ptrdiff_t>(unique_);
    }

    T
    KeyAt(size_t ordinal) const {
        return keys_.At(ordinal);
    }

    // Floating-point rows holding NaN. They are valid, take ordinal
    // UniqueCount(), and appear in no key, posting or bitset, so they match
    // only != and NOT IN, as under IEEE-754.
    bool
    HasNaN() const {
        return nan_rows_ != nullptr;
    }

    // Requires HasNaN().
    TargetBitmapView
    NaNRows() const {
        return View(nan_rows_);
    }

    // Ordinals a row can hold: the keys, plus one for NaN when present.
    size_t
    OrdinalCount() const {
        return unique_ + (HasNaN() ? 1 : 0);
    }

    // Value of any ordinal below OrdinalCount(), NaN included.
    T
    ValueOf(size_t ordinal) const {
        if constexpr (std::is_floating_point_v<T>) {
            if (ordinal == unique_) {
                return std::numeric_limits<T>::quiet_NaN();
            }
        }
        return KeyAt(ordinal);
    }

    bool
    IsBitsetMode() const {
        return bitsets_ != nullptr;
    }

    // Rows holding ordinals [begin, end).
    size_t
    Rows(size_t begin, size_t end) const {
        return posting_offsets_[end] - posting_offsets_[begin];
    }

    size_t
    TotalRows() const {
        return posting_offsets_[unique_];
    }

    // Bitset mode only.
    TargetBitmapView
    Bitset(size_t ordinal) const {
        return View(bitsets_ + ordinal * words_);
    }

    // Posting position of each ordinal's first row, and of the end: U + 1
    // ascending entries.
    const uint32_t*
    PostingOffsets() const {
        return posting_offsets_;
    }

    // List mode only: every row, ordinal by ordinal.
    const uint32_t*
    PostingData() const {
        return posting_data_;
    }

    // List mode only: rows of ordinals [begin, end), in stored order.
    const uint32_t*
    PostingBegin(size_t ordinal) const {
        return posting_data_ + posting_offsets_[ordinal];
    }

    const uint32_t*
    PostingEnd(size_t ordinal) const {
        return posting_data_ + posting_offsets_[ordinal + 1];
    }

    // Calls fn(row) for every row holding `ordinal`, in either mode.
    template <typename Fn>
    void
    ForEachRow(size_t ordinal, Fn&& fn) const {
        if (IsBitsetMode()) {
            const auto bits = Bitset(ordinal);
            for (auto row = bits.find_first(); row.has_value();
                 row = bits.find_next(*row)) {
                fn(static_cast<size_t>(*row));
            }
        } else {
            for (auto it = PostingBegin(ordinal); it != PostingEnd(ordinal);
                 ++it) {
                fn(static_cast<size_t>(*it));
            }
        }
    }

    // True when rows map to ordinals (one value per coordinate).
    bool
    HasOrdinals() const {
        return ordinals_ != nullptr;
    }

    // Bytes per stored ordinal: 1, 2 or 4; 0 without ordinals.
    size_t
    OrdinalWidth() const {
        return ordinal_width_;
    }

    // Ordinal of `row`; 0 for rows without a value. Requires HasOrdinals().
    size_t
    OrdinalAt(size_t row) const {
        size_t ordinal = 0;
        VisitOrdinals([&](const auto* stored, int64_t bias) {
            ordinal =
                static_cast<size_t>(static_cast<int64_t>(stored[row]) - bias);
        });
        return ordinal;
    }

    // Calls fn(const W* stored, int64_t bias) with the stored ordinals,
    // where ordinal o is stored as W(o + bias). Requires HasOrdinals().
    template <typename Fn>
    void
    VisitOrdinals(Fn&& fn) const {
        DispatchOrdinalWidth(ordinal_width_, [&](auto tag) {
            using W = decltype(tag);
            fn(static_cast<const W*>(ordinals_), SortedOrdinalBias<W>());
        });
    }

    int64_t
    MemoryUsage() const {
        return region_.mapped ? 0 : static_cast<int64_t>(region_.size);
    }

    int64_t
    FileUsage() const {
        return region_.mapped ? static_cast<int64_t>(region_.size) : 0;
    }

 private:
    friend class SortedLayoutBuilder<T>;

    SortedLayout() = default;

    TargetBitmapView
    View(const uint64_t* words) const {
        return TargetBitmapView(const_cast<uint64_t*>(words), count_);
    }

    SortedRegion region_;
    size_t count_{0};
    size_t unique_{0};
    // 64-bit words per bitset: ceil(count / 64).
    size_t words_{0};
    // Read in place from the region.
    SortedKeys<T> keys_;
    // UniqueCount() + 1 prefix sums.
    const uint32_t* posting_offsets_{nullptr};
    // List mode only.
    const uint32_t* posting_data_{nullptr};
    // Bitset mode only: UniqueCount() bitsets of words_ words each.
    const uint64_t* bitsets_{nullptr};
    // Null unless floating-point data holds NaN.
    const uint64_t* nan_rows_{nullptr};
    // Null unless one value per coordinate.
    const void* ordinals_{nullptr};
    size_t ordinal_width_{0};
};

/**
 * @brief Builds a SortedLayout from keys and rows arriving in key order.
 *
 * Keys are appended in sorted order; rows are then added to any key at or
 * after the last key that received rows, so a stream may deliver all keys
 * before their rows (string payloads) or each key with its rows (numeric
 * pairs). Rows are checked and gathered on the heap; Finish() sizes every
 * section from the final counts, allocates the region once and writes it.
 */
template <typename T>
class SortedLayoutBuilder {
 public:
    using Layout = SortedLayout<T>;

    SortedLayoutBuilder(size_t count, typename Layout::BuildOptions options);

    // Capacity hints; exceeding them only costs reallocation.
    void
    Reserve(size_t unique, size_t rows, size_t key_bytes = 0);

    // Appends the next key. Returns false, adding nothing, when it does not
    // follow the previous key (see SortedFixedKeys and SortedStringKeys).
    [[nodiscard]] bool
    AddKey(T key) {
        if constexpr (Layout::kString) {
            return keys_.Append(key);
        } else {
            return keys_.Append(key, !options_.keep_order);
        }
    }

    size_t
    KeyCount() const {
        return keys_.Count();
    }

    // Adds `row` to key `ordinal`. Ordinals must not decrease across calls.
    // Throws DataFormatBroken on rows outside [0, count) and on a second
    // value for a row when one_value_per_coordinate is set.
    void
    AddRow(size_t ordinal, int64_t row) {
        if (ordinal + 1 != posting_offsets_.size() || ordinal >= KeyCount()) {
            StartOrdinal(ordinal);
        }
        rows_.push_back(CheckRow(row));
    }

    // Floating-point only: a row holding NaN.
    void
    AddNaNRow(int64_t row) {
        nan_rows_.push_back(CheckRow(row));
    }

    // Numeric only: removes every keyed pair added so far and returns them
    // in order, for a caller that found its input out of order. NaN rows are
    // kept.
    std::vector<IndexStructure<T>>
    TakePairs()
        requires(!Layout::kString);

    // Throws DataFormatBroken on missing rows when require_full_coverage is
    // set.
    typename Layout::BuildResult
    Finish();

 private:
    uint32_t
    CheckRow(int64_t row) {
        if (row < 0 || static_cast<uint64_t>(row) >= count_) {
            ThrowRowOutOfRange(row);
        }
        if (!options_.track_validity) {
            return static_cast<uint32_t>(row);
        }
        // One read-modify-write of the validity word per row.
        const auto coordinate = static_cast<size_t>(row);
        auto& word = validity_.data()[coordinate / 64];
        const uint64_t bit = uint64_t{1} << (coordinate % 64);
        if (options_.one_value_per_coordinate && (word & bit) != 0) {
            ThrowDuplicateRow(coordinate);
        }
        word |= bit;
        return static_cast<uint32_t>(row);
    }

    void
    StartOrdinal(size_t ordinal);

    // Posting offsets are uint32.
    void
    CheckRowCount() const;

    [[noreturn]] void
    ThrowRowOutOfRange(int64_t row) const;

    [[noreturn]] void
    ThrowDuplicateRow(size_t row) const;

    size_t count_;
    typename Layout::BuildOptions options_;
    TargetBitmap validity_;
    SortedKeys<T> keys_;
    // Start of each ordinal that received rows so far, plus rows_.size()
    // after the last; ordinals are filled in order.
    std::vector<uint32_t> posting_offsets_{0};
    std::vector<uint32_t> rows_;
    std::vector<uint32_t> nan_rows_;
};

}  // namespace milvus::index
