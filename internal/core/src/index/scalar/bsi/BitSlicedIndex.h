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
#include <limits>
#include <optional>
#include <span>
#include <type_traits>
#include <vector>

#include "cachinglayer/Utils.h"
#include "common/Types.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"

// In-memory bit-sliced index (BSI) for signed integers: exact evaluation of
// equality, membership and range predicates using only bitmap operations,
// exposed through the IScalarPredicateReader<T> and INullReader query mixins.
//
// Encoding. For every valid row the kernel stores the offset
//     u = v - min        (0 <= u <= max - min < 2^W, W = bits of the type)
// as SliceCount() = bit_width(max - min) bit slices; slice i holds bit i of u
// for every row. The subtraction is done in uint64_t, where it is exact for
// every v >= min, including a 64-bit column that spans the whole type.
// Subtracting the minimum maps signed order onto unsigned order, so the type
// minimum and negative values need no special casing, and it trims the slices
// that would be constant for narrow value ranges. An existence bitmap (EBM)
// marks valid rows; NULL rows are 0 in the EBM and in all slices.
//
// Semantics match the scalar predicate contract (index/contracts/README.md):
// every returned bitmap has Count() bits, 1 = hit, and NULL rows are never a
// hit, including for NotIn and NotEqual.
//
// Thread safety: immutable after construction; const methods may be called
// concurrently.

namespace milvus::index {

// Value types the kernel is written for: signed integers of at most 64 bits.
// int8_t, int16_t, int32_t and int64_t are instantiated and tested
// (BitSlicedIndex.cpp). Bounds stay in T: an exclusive upper bound at the
// type's minimum (x < min) and an exclusive lower bound at its maximum
// (x > max) are empty ranges, and any other exclusive bound becomes the
// inclusive bound value - 1 or value + 1.
template <typename T>
concept BitSlicedIndexValue = std::is_integral_v<T> && std::is_signed_v<T> &&
                              sizeof(T) <= sizeof(int64_t);

template <BitSlicedIndexValue T>
class BitSlicedIndex final : public IScalarPredicateReader<T>,
                             public INullReader {
 public:
    using ValueType = T;

    // Unsigned type of a row's offset from min. 32 bits hold every offset of
    // the types up to int32_t; int64_t needs all 64.
    using Offset =
        std::conditional_t<sizeof(T) <= sizeof(uint32_t), uint32_t, uint64_t>;

    // One slice per value bit at most.
    static constexpr size_t kMaxSlices = sizeof(T) * 8;

    // The largest row count a TargetBitmap can be sized for: its allocator
    // rounds the bit count up to whole words before dividing, and that sum
    // must not wrap. FromState and the loader both reject more rows.
    static constexpr size_t kMaxRows = std::numeric_limits<size_t>::max() - 63;

    // Builds from the complete input. The input is borrowed only for the
    // duration of the constructor and is not retained.
    // Precondition (ScalarBuildInput contract): a non-empty validity view
    // covers batch.values.size() rows. ValidityView is a non-owning view with
    // no length, so this cannot be checked here; the batch producer owns it,
    // as for the other scalar builders.
    explicit BitSlicedIndex(const ScalarBuildInput<T>& input);

    BitSlicedIndex(const BitSlicedIndex&) = delete;
    BitSlicedIndex&
    operator=(const BitSlicedIndex&) = delete;
    BitSlicedIndex(BitSlicedIndex&&) = default;
    BitSlicedIndex&
    operator=(BitSlicedIndex&&) = default;
    ~BitSlicedIndex() override = default;

    // The complete state of an index, as BitSlicedIndexArtifact persists it.
    // The valid count is not part of it: it is the popcount of `existence`.
    // Every bitmap has num_rows bits, and the bits past num_rows in its last
    // 64-bit word are 0: the kernel reads whole words, so a set tail bit
    // would count as a row. Note that TargetBitmap(n, true) sets the whole
    // last word; build an all-valid bitmap from TargetBitmap(n, false) and
    // set().
    struct State {
        size_t num_rows{0};
        // Bounds over valid rows; both 0 when there are none.
        T min{0};
        T max{0};
        TargetBitmap existence;
        // slices[i] holds bit i of (value - min) for every valid row.
        std::vector<TargetBitmap> slices;
    };

    // Rebuilds an index from persisted state. The state must satisfy the
    // encoding invariants (see the header comment): num_rows <= kMaxRows,
    // every bitmap has num_rows bits and no bit past the last row; without
    // valid rows min = max = 0 and there are no slices; otherwise
    // slices.size() == bit_width(max - min), slice bits are set only on
    // valid rows, no valid row encodes an offset above max - min, and some
    // row holds min and some row holds max. A violation throws
    // DataFormatBroken, so a corrupt artifact fails on load, not on query.
    static BitSlicedIndex
    FromState(State state);

    // The words of the existence bitmap and of slice i (row r is bit r % 64
    // of word r / 64), read-only, for serialization and tests. The bitmaps
    // themselves are not exposed: a TargetBitmap's const view() can still
    // write through it, and the index is immutable.
    std::span<const uint64_t>
    ExistenceWords() const {
        return {existence_.data(), existence_.size_in_elements()};
    }

    std::span<const uint64_t>
    SliceWords(size_t i) const {
        return {slices_[i].data(), slices_[i].size_in_elements()};
    }

    // In() strategy switch. Slice walks cost about one bitmap pass per run per
    // slice (O(runs * k)); decoding the row offsets costs a fixed transpose
    // per 64 rows plus one key probe per valid row, independent of the key
    // count. In() walks while runs * k <= kInWalkSliceBudget and decodes
    // otherwise. 512 lies between the crossovers measured with
    // benchmark/BitSlicedIndexBenchmark.cpp on Linux/aarch64 (runs * k of
    // roughly 470 at k = 10 and 780 at k = 32); they are higher on Apple M2.
    // See the design doc for the numbers.
    static constexpr size_t kInWalkSliceBudget = 512;

    // Largest number of key runs In() evaluates with slice walks for an index
    // with `slice_count` slices.
    static constexpr size_t
    MaxInRunWalks(size_t slice_count) {
        return slice_count == 0 ? std::numeric_limits<size_t>::max()
                                : kInWalkSliceBudget / slice_count;
    }

    // The decode strategy probes keys through a dense bitmap over offsets
    // (at most kMaxDenseKeySpan / 8 bytes) when max - min < kMaxDenseKeySpan,
    // and through a hash set of the keys for wider spans.
    static constexpr uint64_t kMaxDenseKeySpan = uint64_t{1} << 20;

    // Logical rows, including NULL rows.
    size_t
    Count() const {
        return num_rows_;
    }

    // Non-NULL rows.
    size_t
    ValidCount() const {
        return valid_count_;
    }

    // Number of stored bit slices, in [0, kMaxSlices]. Zero when there are no
    // valid rows or when every valid row holds the same value.
    size_t
    SliceCount() const {
        return slices_.size();
    }

    // Minimum / maximum over valid rows; nullopt when there are none.
    std::optional<T>
    Min() const;

    std::optional<T>
    Max() const;

    // Heap bytes held by the slices and the existence bitmap.
    int64_t
    MemoryUsage() const;

    // Size of the index as a cache cell (cachinglayer::CacheSlot). All of it
    // is on the heap.
    cachinglayer::ResourceUsage
    CellByteSize() const {
        return {MemoryUsage(), 0};
    }

    // IScalarPredicateReader<T>
    TargetBitmap
    In(size_t n, const T* values) const override;

    TargetBitmap
    NotIn(size_t n, const T* values) const override;

    TargetBitmap
    Range(const T& value, CompareOp op) const override;

    TargetBitmap
    Range(const T& lo, bool lo_inc, const T& hi, bool hi_inc) const override;

    // INullReader
    TargetBitmap
    IsNull() const override;

    TargetBitmap
    IsNotNull() const override;

 private:
    // An index with no rows; FromState fills it in.
    BitSlicedIndex() = default;

    // Inclusive bounds in the value domain. Range() has already turned
    // exclusive bounds into inclusive ones.
    TargetBitmap
    EqualTo(T value) const;

    TargetBitmap
    LessEqual(T hi) const;

    TargetBitmap
    GreaterEqual(T lo) const;

    TargetBitmap
    Between(T lo, T hi) const;

    // Rows whose offset lies in [lo, hi]; requires valid rows and
    // 0 <= lo <= hi <= max - min.
    TargetBitmap
    BetweenOffsets(Offset lo, Offset hi) const;

    // O'Neil-Quass slice walks over an offset that is known to lie in
    // [0, max - min]. Each returns the subset of `candidates` (a subset of the
    // EBM, consumed by the call) that satisfies the predicate.
    TargetBitmap
    EqualOffset(Offset offset, TargetBitmap candidates) const;

    TargetBitmap
    LessEqualOffset(Offset offset, TargetBitmap candidates) const;

    TargetBitmap
    GreaterEqualOffset(Offset offset, TargetBitmap candidates) const;

    // In() for many disjoint key runs: decodes each row's offset once and
    // probes `sorted_keys` (sorted, unique offsets in [0, max - min]).
    TargetBitmap
    InByDecoding(const std::vector<Offset>& sorted_keys) const;

    TargetBitmap
    Empty() const {
        return TargetBitmap(num_rows_, false);
    }

    // Requires value >= min_. Both operands are sign-extended to 64 bits and
    // subtracted modulo 2^64, which gives the exact difference even when it
    // does not fit in int64_t; it is below 2^32 whenever Offset is uint32_t.
    Offset
    ToOffset(T value) const {
        return static_cast<Offset>(static_cast<uint64_t>(value) -
                                   static_cast<uint64_t>(min_));
    }

    size_t num_rows_{0};
    size_t valid_count_{0};
    T min_{0};
    T max_{0};
    TargetBitmap existence_;
    // slices_[i] holds bit i of (value - min_) for every valid row.
    std::vector<TargetBitmap> slices_;
};

// Instantiated in BitSlicedIndex.cpp.
extern template class BitSlicedIndex<int8_t>;
extern template class BitSlicedIndex<int16_t>;
extern template class BitSlicedIndex<int32_t>;
extern template class BitSlicedIndex<int64_t>;

using BitSlicedIndexInt32 = BitSlicedIndex<int32_t>;

}  // namespace milvus::index
