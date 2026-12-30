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

#include "index/scalar/sort/SortedIndexReader.h"
#include "index/scalar/sort/SortedMembership.h"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <sys/mman.h>
#include <type_traits>
#include <unistd.h>
#include <utility>

#include "common/EasyAssert.h"
#include "index/scalar/ScalarIndexUtils.h"
#include "common/RegexQuery.h"
#include "index/scalar/sort/SortedIndexFormat.h"

namespace milvus::index {
namespace {

int64_t
ToInt64(size_t value) {
    AssertInfo(
        value <= static_cast<size_t>(std::numeric_limits<int64_t>::max()),
        "sorted reader resource size exceeds int64 capacity");
    return static_cast<int64_t>(value);
}

size_t
StringSsoThreshold() {
    static const size_t threshold = std::string().capacity();
    return threshold;
}

uint32_t
ReadUint32(const uint8_t* data) {
    uint32_t value = 0;
    std::memcpy(&value, data, sizeof(value));
    return value;
}

uint64_t
ReadUint64(const uint8_t* data) {
    uint64_t value = 0;
    std::memcpy(&value, data, sizeof(value));
    return value;
}

// The checks below run once per visited value or posting row. Their throws
// are kept out of line, so the checks inline into query loops as plain
// comparisons.

[[noreturn, gnu::noinline, gnu::cold]] void
ThrowByteSizeOverflow(std::string_view label) {
    ThrowInfo(DataFormatBroken, "sorted string {} byte size overflows", label);
}

[[noreturn, gnu::noinline, gnu::cold]] void
ThrowTruncated(std::string_view label) {
    ThrowInfo(DataFormatBroken, "truncated sorted string {}", label);
}

[[noreturn, gnu::noinline, gnu::cold]] void
ThrowIndexOutOfRange(std::string_view kind, size_t index) {
    ThrowInfo(UnexpectedError,
              "sorted string {} index {} is out of range",
              kind,
              index);
}

inline size_t
CheckedBytes(size_t count, size_t width, std::string_view label) {
    if (width != 0 && count > std::numeric_limits<size_t>::max() / width) {
        ThrowByteSizeOverflow(label);
    }
    return count * width;
}

inline void
RequireBytes(size_t offset,
             size_t bytes,
             size_t limit,
             std::string_view label) {
    if (offset > limit || bytes > limit - offset) {
        ThrowTruncated(label);
    }
}

// Checks a caller-provided dictionary index. Query loops derive their indexes
// from UniqueCount(), so this never fails for them.
inline void
RequireIndex(size_t index, size_t count, std::string_view kind) {
    if (index >= count) {
        ThrowIndexOutOfRange(kind, index);
    }
}

struct PackedDescriptor {
    uint32_t unique_count{0};
    size_t string_offsets{0};
    size_t string_data{0};
    size_t posting_offsets{0};
    size_t posting_data{0};
    size_t payload_end{0};
    SortedStringOffsetTable string_table;
    SortedStringOffsetTable posting_table;
};

// Locate the packed sections. A payload of at most UINT32_MAX bytes cannot
// hold a wrapped offset, so it is located with a constant number of reads and
// its persisted offsets are trusted; accessors check local byte bounds when
// queries or auxiliary rebuilding actually consume an entry. A larger payload
// may hold offsets stored modulo 2^32, so both offset tables are scanned once
// to record where they wrap.
PackedDescriptor
ParsePacked(const uint8_t* data, size_t size) {
    constexpr size_t kMinimum = sizeof(uint32_t) + sizeof(uint64_t);
    if (data == nullptr || size < kMinimum) {
        ThrowInfo(
            DataFormatBroken, "sorted string payload is too small: {}", size);
    }
    const auto magic_offset = size - sizeof(uint64_t);
    const auto magic = ReadUint64(data + magic_offset);
    if (magic != sort_format::kStringMagic) {
        ThrowInfo(
            DataFormatBroken, "invalid sorted string magic code {}", magic);
    }

    PackedDescriptor result;
    result.payload_end = magic_offset;
    result.unique_count = ReadUint32(data);
    if (result.unique_count >
        static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) {
        ThrowInfo(DataFormatBroken,
                  "sorted string unique count {} exceeds int32 domain",
                  result.unique_count);
    }
    result.string_offsets = sizeof(uint32_t);
    const auto offsets_bytes =
        CheckedBytes(result.unique_count, sizeof(uint32_t), "offset table");
    RequireBytes(
        result.string_offsets, offsets_bytes, magic_offset, "string offsets");
    result.string_data = result.string_offsets + offsets_bytes;
    if (result.unique_count == 0) {
        if (result.string_data != magic_offset) {
            ThrowInfo(DataFormatBroken,
                      "sorted empty string payload has trailing bytes");
        }
        result.posting_offsets = result.string_data;
        result.posting_data = result.string_data;
        return result;
    }

    const bool may_wrap = size > std::numeric_limits<uint32_t>::max();
    const size_t last_index = result.unique_count - 1;
    if (may_wrap) {
        result.string_table = SortedStringOffsetTable::Scan(
            data + result.string_offsets, result.unique_count);
    }
    const auto last_string =
        result.string_table.Unwrap(last_index,
                                   ReadUint32(data + result.string_offsets +
                                              last_index * sizeof(uint32_t)));
    RequireBytes(
        result.string_data, last_string, magic_offset, "last value offset");
    const auto last_length_at = result.string_data + last_string;
    RequireBytes(
        last_length_at, sizeof(uint32_t), magic_offset, "last value length");
    const auto last_length = ReadUint32(data + last_length_at);
    const auto last_value_at = last_length_at + sizeof(uint32_t);
    RequireBytes(last_value_at, last_length, magic_offset, "last value bytes");
    result.posting_offsets = last_value_at + last_length;
    RequireBytes(
        result.posting_offsets, offsets_bytes, magic_offset, "posting offsets");
    result.posting_data = result.posting_offsets + offsets_bytes;

    if (may_wrap) {
        result.posting_table = SortedStringOffsetTable::Scan(
            data + result.posting_offsets, result.unique_count);
    }
    const auto last_posting =
        result.posting_table.Unwrap(last_index,
                                    ReadUint32(data + result.posting_offsets +
                                               last_index * sizeof(uint32_t)));
    RequireBytes(
        result.posting_data, last_posting, magic_offset, "last posting offset");
    const auto last_count_at = result.posting_data + last_posting;
    RequireBytes(
        last_count_at, sizeof(uint32_t), magic_offset, "last posting length");
    const auto last_rows_at = last_count_at + sizeof(uint32_t);
    const auto last_bytes = CheckedBytes(ReadUint32(data + last_count_at),
                                         sizeof(uint32_t),
                                         "last posting rows");
    RequireBytes(last_rows_at, last_bytes, magic_offset, "last posting rows");
    if (last_rows_at + last_bytes != magic_offset) {
        ThrowInfo(DataFormatBroken,
                  "sorted string payload has bytes outside its sections");
    }
    return result;
}

class HeapStringLayout final : public SortedStringLayout {
 public:
    HeapStringLayout(std::vector<std::string> values,
                     std::vector<SortedStringPostingList> postings,
                     size_t total_num_rows)
        : values_(std::move(values)), postings_(std::move(postings)) {
        if (values_.size() != postings_.size() ||
            values_.size() >
                static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
            ThrowInfo(DataFormatBroken,
                      "invalid sorted string heap layout sizes");
        }
        for (size_t i = 0; i < values_.size(); ++i) {
            if (i != 0 && !(values_[i - 1] < values_[i])) {
                ThrowInfo(DataFormatBroken,
                          "sorted string heap values are not ordered");
            }
            uint32_t previous = 0;
            for (size_t j = 0; j < postings_[i].size(); ++j) {
                const auto row = postings_[i][j];
                if (static_cast<size_t>(row) >= total_num_rows ||
                    (j != 0 && row < previous)) {
                    ThrowInfo(DataFormatBroken,
                              "invalid sorted string heap posting");
                }
                previous = row;
            }
        }
    }

    size_t
    UniqueCount() const override {
        return values_.size();
    }

    std::string_view
    Value(size_t index) const override {
        RequireIndex(index, values_.size(), "value");
        return values_[index];
    }

    SortedStringPostingView
    Posting(size_t index) const override {
        RequireIndex(index, postings_.size(), "posting");
        return {reinterpret_cast<const uint8_t*>(postings_[index].data()),
                postings_[index].size()};
    }

    int64_t
    MemoryUsage() const override {
        size_t total = values_.capacity() * sizeof(std::string) +
                       postings_.capacity() * sizeof(SortedStringPostingList);
        for (const auto& value : values_) {
            if (value.capacity() > StringSsoThreshold()) {
                total += value.capacity() + 1;
            }
        }
        for (const auto& posting : postings_) {
            if (posting.capacity() > kSortedStringPostingInlineCapacity) {
                total += posting.capacity() * sizeof(uint32_t);
            }
        }
        return ToInt64(total);
    }

    int64_t
    FileUsage() const override {
        return 0;
    }

 private:
    std::vector<std::string> values_;
    std::vector<SortedStringPostingList> postings_;
};

class PackedStringLayout final : public SortedStringLayout {
 public:
    PackedStringLayout(std::shared_ptr<const void> owner,
                       const uint8_t* data,
                       size_t size,
                       size_t memory_bytes,
                       size_t file_bytes)
        : owner_(std::move(owner)),
          data_(data),
          memory_bytes_(memory_bytes),
          file_bytes_(file_bytes),
          descriptor_(ParsePacked(data, size)) {
    }

    size_t
    UniqueCount() const override {
        return descriptor_.unique_count;
    }

    std::string_view
    Value(size_t index) const override {
        return ValueAtOffset(ValueOffset(index));
    }

    // Value() in two steps, the offset of a value and then its bytes, for
    // searches that prefetch each step (detail::VisitOrderedStringMatches).
    // Both steps are inlined, so Value() keeps the code of a single function
    // and the search makes no call per value. ParsePacked checked that the
    // posting sections and the magic number follow the string section, so at
    // least 16 readable bytes follow every value.
    void
    PrefetchValueOffset(size_t index) const {
        __builtin_prefetch(data_ + descriptor_.string_offsets +
                           index * sizeof(uint32_t));
    }

    [[gnu::always_inline]] uint64_t
    ValueOffset(size_t index) const {
        RequireIndex(index, descriptor_.unique_count, "value");
        const auto relative = descriptor_.string_table.Unwrap(
            index,
            ReadUint32(data_ + descriptor_.string_offsets +
                       index * sizeof(uint32_t)));
        RequireBytes(descriptor_.string_data,
                     relative,
                     descriptor_.posting_offsets,
                     "value offset");
        return descriptor_.string_data + relative;
    }

    // The length and the bytes that detail::CompareStringProbe loads as an
    // integer, which can cross a cache line.
    void
    PrefetchValueBytes(uint64_t offset) const {
        __builtin_prefetch(data_ + offset);
        __builtin_prefetch(data_ + offset + sizeof(uint32_t) +
                           detail::kStringChunkBytes - 1);
    }

    [[gnu::always_inline]] std::string_view
    ValueAtOffset(uint64_t offset) const {
        RequireBytes(offset,
                     sizeof(uint32_t),
                     descriptor_.posting_offsets,
                     "value length");
        const auto length = ReadUint32(data_ + offset);
        RequireBytes(offset + sizeof(uint32_t),
                     length,
                     descriptor_.posting_offsets,
                     "value bytes");
        return {
            reinterpret_cast<const char*>(data_ + offset + sizeof(uint32_t)),
            length};
    }

    SortedStringPostingView
    Posting(size_t index) const override {
        RequireIndex(index, descriptor_.unique_count, "posting");
        const auto relative = descriptor_.posting_table.Unwrap(
            index,
            ReadUint32(data_ + descriptor_.posting_offsets +
                       index * sizeof(uint32_t)));
        RequireBytes(descriptor_.posting_data,
                     relative,
                     descriptor_.payload_end,
                     "posting offset");
        const auto offset = descriptor_.posting_data + relative;
        RequireBytes(offset,
                     sizeof(uint32_t),
                     descriptor_.payload_end,
                     "posting length");
        const auto count = ReadUint32(data_ + offset);
        RequireBytes(offset + sizeof(uint32_t),
                     CheckedBytes(count, sizeof(uint32_t), "posting rows"),
                     descriptor_.payload_end,
                     "posting rows");
        return {data_ + offset + sizeof(uint32_t), count};
    }

    // Postings are stored back to back as [u32 count][count x u32 row], so
    // the rows in [begin, end) follow from two offsets without reading the
    // postings in between.
    size_t
    PostingRows(size_t begin, size_t end) const override {
        AssertInfo(begin <= end && end <= descriptor_.unique_count,
                   "sorted string posting range [{}, {}) is out of range",
                   begin,
                   end);
        const auto bytes = PostingOffset(end) - PostingOffset(begin);
        return static_cast<size_t>(bytes / sizeof(uint32_t)) - (end - begin);
    }

    int64_t
    MemoryUsage() const override {
        return ToInt64(memory_bytes_);
    }

    int64_t
    FileUsage() const override {
        return ToInt64(file_bytes_);
    }

 private:
    // Offset of posting `index` within the posting section; unique_count
    // maps to the end of the section.
    uint64_t
    PostingOffset(size_t index) const {
        if (index == descriptor_.unique_count) {
            return descriptor_.payload_end - descriptor_.posting_data;
        }
        return descriptor_.posting_table.Unwrap(
            index,
            ReadUint32(data_ + descriptor_.posting_offsets +
                       index * sizeof(uint32_t)));
    }

    std::shared_ptr<const void> owner_;
    const uint8_t* data_{nullptr};
    size_t memory_bytes_{0};
    size_t file_bytes_{0};
    PackedDescriptor descriptor_;
};

// Runs `fn` on the concrete layout. Both factory layouts are final, so the
// Value() and Posting() calls that `fn` makes per visited value are direct
// calls the compiler can inline, and a query pays one dynamic dispatch instead
// of one per value. Any other SortedStringLayout runs through its virtual
// interface.
template <typename Fn>
decltype(auto)
VisitLayout(const SortedStringLayout& layout, Fn&& fn) {
    if (const auto* packed = dynamic_cast<const PackedStringLayout*>(&layout)) {
        return fn(*packed);
    }
    if (const auto* heap = dynamic_cast<const HeapStringLayout*>(&layout)) {
        return fn(*heap);
    }
    return fn(layout);
}

// Calls match(i), in increasing order, for the unique ordinals i whose value
// equals any of `values`. Loaded indexes use the packed layout. The heap
// layout backs only built, not yet loaded indexes and keeps the gallop over a
// sorted copy, as does any other layout: their values are not followed by
// readable bytes, which the lockstep search's comparison reads.
template <typename Layout, typename Match>
void
VisitListMatches(const Layout& layout,
                 size_t n,
                 const std::string_view* values,
                 Match match) {
    if constexpr (std::is_same_v<Layout, PackedStringLayout>) {
        detail::VisitStringDictionaryMatches(layout, n, values, match);
    } else {
        detail::VisitSortedStringMatches(
            layout.UniqueCount(),
            n,
            values,
            [&](size_t i) { return layout.Value(i); },
            match);
    }
}

template <typename Layout>
size_t
LowerBound(const Layout& layout, std::string_view value) {
    size_t left = 0;
    size_t right = layout.UniqueCount();
    while (left < right) {
        const auto middle = left + (right - left) / 2;
        if (layout.Value(middle) < value) {
            left = middle + 1;
        } else {
            right = middle;
        }
    }
    return left;
}

template <typename Layout>
size_t
UpperBound(const Layout& layout, std::string_view value) {
    size_t left = 0;
    size_t right = layout.UniqueCount();
    while (left < right) {
        const auto middle = left + (right - left) / 2;
        if (layout.Value(middle) <= value) {
            left = middle + 1;
        } else {
            right = middle;
        }
    }
    return left;
}

template <typename Layout>
std::pair<size_t, size_t>
PrefixRange(const Layout& layout, std::string_view prefix) {
    if (prefix.empty()) {
        return {0, layout.UniqueCount()};
    }
    const auto start = LowerBound(layout, prefix);
    std::string next(prefix);
    for (size_t i = next.size(); i > 0; --i) {
        const auto byte = static_cast<unsigned char>(next[i - 1]);
        if (byte != std::numeric_limits<unsigned char>::max()) {
            next[i - 1] = static_cast<char>(byte + 1);
            next.resize(i);
            return {start, LowerBound(layout, next)};
        }
    }
    return {start, layout.UniqueCount()};
}

[[noreturn, gnu::noinline, gnu::cold]] void
ThrowNumericRowOutOfRange(size_t row, size_t count) {
    ThrowInfo(
        DataFormatBroken, "sorted numeric row {} exceeds count {}", row, count);
}

// Called once per matched row. Inlined, with the throw kept out of line,
// because a call per row costs as much as the bit write.
[[gnu::always_inline]] inline void
SetNumericRow(TargetBitmap& result, size_t row, bool value) {
    if (row >= result.size()) {
        ThrowNumericRowOutOfRange(row, result.size());
    }
    result[row] = value;
}

[[noreturn, gnu::noinline, gnu::cold]] void
ThrowStringRowOutOfRange(size_t row, size_t count) {
    ThrowInfo(
        DataFormatBroken, "sorted string row {} exceeds count {}", row, count);
}

// Returns row `i` of a posting. Callers keep `i` below posting.size, the
// bound SortedStringPostingView::At() asserts.
inline uint32_t
PostingRow(const SortedStringPostingView& posting, size_t i) {
    return ReadUint32(posting.data + i * sizeof(uint32_t));
}

// A persisted posting row must address a row of the result.
inline size_t
StringRow(uint32_t stored, size_t count) {
    const auto row = static_cast<size_t>(stored);
    if (row >= count) {
        ThrowStringRowOutOfRange(row, count);
    }
    return row;
}

// Sets (kSet) or clears the rows of one posting. The loop writes through a
// view and a copy of the posting, so a bit store cannot change the word
// pointer, the row count or the loop bound, and none is reloaded per row.
template <bool kSet>
void
WritePosting(TargetBitmap& result, const SortedStringPostingView posting) {
    TargetBitmapView rows(result);
    const auto count = rows.size();
    for (size_t i = 0; i < posting.size; ++i) {
        const auto row = StringRow(PostingRow(posting, i), count);
        if constexpr (kSet) {
            rows.set(row);
        } else {
            rows.reset(row);
        }
    }
}

// A packed posting may contain gaps or repeated rows, even when its
// endpoints look consecutive. Verify the interior with a vectorizable
// reduction before replacing individual writes with a bitmap fill.
bool
CanFillPosting(const SortedStringPostingView& posting, size_t rows) {
    if (posting.size < 64) {
        return false;
    }
    const size_t start = PostingRow(posting, 0);
    if (start >= rows || posting.size > rows - start ||
        PostingRow(posting, posting.size - 1) != start + posting.size - 1) {
        return false;
    }
    uint32_t mismatch = 0;
    for (size_t i = 0; i < posting.size; ++i) {
        mismatch |= PostingRow(posting, i) ^ static_cast<uint32_t>(start + i);
    }
    return mismatch == 0;
}

// Sets (set) or clears the rows of postings [first, end).
template <typename Layout>
void
WritePostings(TargetBitmap& result,
              const Layout& layout,
              size_t first,
              size_t end,
              bool set) {
    for (size_t i = first; i < end; ++i) {
        const auto posting = layout.Posting(i);
        if (CanFillPosting(posting, result.size())) {
            result.set(PostingRow(posting, 0), posting.size, set);
        } else if (set) {
            WritePosting<true>(result, posting);
        } else {
            WritePosting<false>(result, posting);
        }
    }
}

// The row -> position map preserves value order, so the valid rows holding
// values at positions [lo, hi) are exactly the valid rows r with
// lo <= positions[r] < hi. The scan does not read validity: a null row
// matches when its stored position falls in [lo, hi). The current builders
// store -1, which never matches, and so do heap maps from older numeric
// builders once loaded; a mapped one may not (see MaskNullPositions).
TargetBitmap
ScanPositions(const int32_t* positions, size_t count, size_t lo, size_t hi) {
    TargetBitmap result(count, false);
    if (lo >= hi) {
        return result;
    }
    AssertInfo(hi <= static_cast<size_t>(std::numeric_limits<int32_t>::max()),
               "sorted position {} exceeds int32 domain",
               hi);
    result.inplace_within_range_val<int32_t, bitset::RangeType::IncExc>(
        static_cast<int32_t>(lo), static_cast<int32_t>(hi), positions, count);
    return result;
}

// Valid rows outside positions [lo, hi).
TargetBitmap
ScanPositionsComplement(const int32_t* positions,
                        size_t count,
                        const TargetBitmap& validity,
                        size_t lo,
                        size_t hi) {
    auto result = ScanPositions(positions, count, lo, hi);
    result.flip();
    result &= validity;
    return result;
}

// Rows whose positions fall in any of `ranges`, one scan per range.
TargetBitmap
ScanPositionRanges(const int32_t* positions,
                   size_t count,
                   const detail::SortedRanges& ranges) {
    TargetBitmap result(count, false);
    for (const auto& [lo, hi] : ranges) {
        result |= ScanPositions(positions, count, lo, hi);
    }
    return result;
}

// Valid rows whose positions fall outside every range.
TargetBitmap
ScanPositionRangesComplement(const int32_t* positions,
                             size_t count,
                             const TargetBitmap& validity,
                             const detail::SortedRanges& ranges) {
    auto result = ScanPositionRanges(positions, count, ranges);
    result.flip();
    result &= validity;
    return result;
}

// Keep the valid rows of a positive position scan. Only a map flagged
// SortedReaderState::nulls_hold_positions has null rows that such a scan can
// match. Complement scans already AND with validity, and rows written from
// the sorted entries are valid, so neither needs this.
TargetBitmap
MaskNullPositions(TargetBitmap scanned,
                  const TargetBitmap& validity,
                  bool nulls_hold_positions) {
    if (nulls_hold_positions) {
        scanned &= validity;
    }
    return scanned;
}

// Rows whose values have unique ordinals [begin, end).
template <typename Layout>
TargetBitmap
SelectValues(const Layout& layout,
             size_t count,
             const int32_t* positions,
             size_t begin,
             size_t end) {
    // Check the posting count alone first, so a layout that sums rows one
    // posting at a time is never asked to sum more than the scan budget.
    if (positions != nullptr && begin < end &&
        (sorted_reader_detail::StringScanPays(count, end - begin, 0) ||
         sorted_reader_detail::StringScanPays(
             count, end - begin, layout.PostingRows(begin, end)))) {
        return ScanPositions(positions, count, begin, end);
    }
    TargetBitmap result(count, false);
    for (size_t i = begin; i < end; ++i) {
        WritePosting<true>(result, layout.Posting(i));
    }
    return result;
}

}  // namespace

SortedMmapOwner::SortedMmapOwner(char* data,
                                 size_t mapped_size,
                                 size_t logical_size,
                                 std::string path)
    : data_(data),
      mapped_size_(mapped_size),
      logical_size_(logical_size),
      path_(std::move(path)) {
}

SortedMmapOwner::~SortedMmapOwner() {
    if (data_ != nullptr && mapped_size_ != 0) {
        munmap(data_, mapped_size_);
    }
    if (!path_.empty()) {
        unlink(path_.c_str());
    }
}

const uint8_t*
SortedMmapOwner::Data() const {
    return reinterpret_cast<const uint8_t*>(data_);
}

size_t
SortedMmapOwner::MappedSize() const {
    return mapped_size_;
}

size_t
SortedMmapOwner::LogicalSize() const {
    return logical_size_;
}

SortedStringOffsetTable
SortedStringOffsetTable::Scan(const uint8_t* table, size_t count) {
    SortedStringOffsetTable result;
    if (count == 0) {
        return result;
    }
    AssertInfo(table != nullptr, "sorted string offset table is null");
    if (count > std::numeric_limits<uint32_t>::max()) {
        ThrowInfo(DataFormatBroken,
                  "sorted string offset table has too many entries: {}",
                  count);
    }
    uint32_t previous = ReadUint32(table);
    if (previous != 0) {
        ThrowInfo(DataFormatBroken,
                  "sorted string offset table starts at {}, expected 0",
                  previous);
    }
    for (size_t i = 1; i < count; ++i) {
        const auto current = ReadUint32(table + i * sizeof(uint32_t));
        // Unsigned subtraction recovers the true distance across a wrap.
        const auto delta = static_cast<uint32_t>(current - previous);
        if (delta < sizeof(uint32_t)) {
            ThrowInfo(DataFormatBroken,
                      "sorted string offset {} at entry {} is {} bytes after "
                      "the previous entry, expected at least {}",
                      current,
                      i,
                      delta,
                      sizeof(uint32_t));
        }
        if (current < previous) {
            result.wraps_.push_back(static_cast<uint32_t>(i));
        }
        previous = current;
    }
    return result;
}

uint32_t
SortedStringPostingView::At(size_t index) const {
    AssertInfo(
        index < size, "sorted string posting offset {} is out of range", index);
    return ReadUint32(data + index * sizeof(uint32_t));
}

size_t
SortedStringLayout::PostingRows(size_t begin, size_t end) const {
    size_t rows = 0;
    for (size_t i = begin; i < end; ++i) {
        rows += Posting(i).size;
    }
    return rows;
}

std::vector<int32_t>
SortedStringLayout::BuildOffsets(size_t total_num_rows) const {
    if (UniqueCount() >
        static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
        ThrowInfo(DataFormatBroken,
                  "sorted string unique count exceeds int32 domain");
    }
    std::vector<int32_t> result(total_num_rows, -1);
    VisitLayout(*this, [&](const auto& layout) {
        for (size_t value = 0; value < layout.UniqueCount(); ++value) {
            const auto posting = layout.Posting(value);
            for (size_t i = 0; i < posting.size; ++i) {
                const auto row =
                    StringRow(PostingRow(posting, i), total_num_rows);
                result[row] = static_cast<int32_t>(value);
            }
        }
    });
    return result;
}

std::shared_ptr<const SortedStringLayout>
SortedStringLayout::FromHeap(std::vector<std::string> unique_values,
                             std::vector<SortedStringPostingList> posting_lists,
                             size_t total_num_rows) {
    return std::make_shared<HeapStringLayout>(
        std::move(unique_values), std::move(posting_lists), total_num_rows);
}

std::shared_ptr<const SortedStringLayout>
SortedStringLayout::FromPackedHeap(std::vector<uint8_t> packed) {
    auto owner = std::make_shared<std::vector<uint8_t>>(std::move(packed));
    return std::make_shared<PackedStringLayout>(
        owner, owner->data(), owner->size(), owner->capacity(), 0);
}

std::shared_ptr<const SortedStringLayout>
SortedStringLayout::FromPackedMmap(std::shared_ptr<SortedMmapOwner> owner) {
    AssertInfo(owner != nullptr, "sorted string mmap owner must not be null");
    return std::make_shared<PackedStringLayout>(
        owner, owner->Data(), owner->LogicalSize(), 0, owner->MappedSize());
}

namespace sorted_reader_detail {

template <typename T>
SortedStorageView<T>::SortedStorageView(OpenArgs args)
    : data_(std::move(args)) {
    AssertInfo(data_.size == 0 || data_.data != nullptr,
               "sorted reader data pointer is null");
}

template <typename T>
void
SortedStorageView<T>::MarkMembership(TargetBitmap& result,
                                     size_t n,
                                     const T* values,
                                     bool match) const {
    if (data_.size) {
        detail::VisitSortedMatches(
            data_.data, data_.data + data_.size, n, values, [&](size_t offset) {
                SetNumericRow(result, offset, match);
            });
    }
}

template <typename T>
TargetBitmap
SortedStorageView<T>::Membership(size_t count,
                                 const TargetBitmap& validity,
                                 const int32_t* positions,
                                 bool nulls_hold_positions,
                                 size_t n,
                                 const T* values,
                                 bool match) const {
    auto result = match ? TargetBitmap(count, false) : validity.clone();
    if (data_.size == 0 || n == 0) {
        return result;
    }
    const auto* begin = data_.data;
    const auto* end = begin + data_.size;
    detail::SortedRanges ranges;
    if (positions == nullptr ||
        !detail::CollectSortedMatchRanges(begin, end, n, values, ranges)) {
        MarkMembership(result, n, values, match);
        return result;
    }
    size_t matched = 0;
    for (const auto& [lo, hi] : ranges) {
        matched += hi - lo;
    }
    if (NumericScanPays(count, matched, ranges.size())) {
        return match ? MaskNullPositions(
                           ScanPositionRanges(positions, count, ranges),
                           validity,
                           nulls_hold_positions)
                     : ScanPositionRangesComplement(
                           positions, count, validity, ranges);
    }
    // Literal values let SetNumericRow inline to a plain set or reset.
    for (const auto& [lo, hi] : ranges) {
        if (match) {
            for (auto it = begin + lo; it != begin + hi; ++it) {
                SetNumericRow(result, static_cast<size_t>(it->idx_), true);
            }
        } else {
            for (auto it = begin + lo; it != begin + hi; ++it) {
                SetNumericRow(result, static_cast<size_t>(it->idx_), false);
            }
        }
    }
    return result;
}

template <typename T>
bool
SortedStorageView<T>::Contain(const T& value) const {
    if (data_.size == 0) {
        return false;
    }
    if constexpr (std::is_floating_point_v<T>) {
        if (std::isnan(value)) {
            return false;
        }
    }
    const auto* begin = data_.data;
    const auto* end = begin + data_.size;
    const auto range = std::equal_range(begin, end, IndexStructure<T>(value));
    return range.first != range.second;
}

template <typename T>
static std::pair<std::vector<int64_t>, bool>
CollectPkOffsets(const SortedStorageView<T>& values,
                 int64_t limit,
                 const BitsetTypeView& mask) {
    const size_t cap = limit > 0 ? static_cast<size_t>(limit) : SIZE_MAX;
    std::vector<int64_t> rows;
    rows.reserve(std::min(cap, mask.size()));
    std::optional<owned_t<T>> tail;
    const bool more = values.AppendPkOffsets(mask, cap, rows, tail);
    return {std::move(rows), more};
}

template <typename T>
std::pair<std::vector<int64_t>, bool>
SortedStorageView<T>::FindFirstN(int64_t limit,
                                 const BitsetTypeView& bitset) const {
    return CollectPkOffsets(*this, limit, bitset);
}

template <typename T>
bool
SortedStorageView<T>::AppendPkOffsets(const BitsetTypeView& mask,
                                      size_t cap,
                                      std::vector<int64_t>& rows,
                                      std::optional<T>& tail) const {
    if (data_.size == 0) {
        return false;
    }
    const auto size = mask.size();
    const auto* it = data_.data;
    const auto* end = it + data_.size;
    // Only the first run can continue a key emitted by an earlier cell.
    // Resolve it even after reaching the limit, before deciding has_more.
    if (tail) {
        while (it != end && it->a_ == *tail) {
            const int64_t row = (it++)->idx_;
            if (static_cast<size_t>(row) < size && !mask[row]) {
                rows.back() = std::max(rows.back(), row);
            }
        }
    }
    // Equal keys are contiguous, but std::sort does not order their row IDs.
    const auto* last = it;
    auto hits = rows.size();
    while (it != end) {
        const auto value = it->a_;
        int64_t latest = -1;
        do {
            const auto row = (it++)->idx_;
            if (static_cast<size_t>(row) < size && !mask[row] && row > latest) {
                latest = row;
            }
        } while (it != end && it->a_ == value);
        if (latest < 0) {
            continue;
        }
        if (hits == cap) {
            return true;
        }
        rows.push_back(latest);
        ++hits;
        last = it;
    }
    if (last != data_.data) {
        tail = (last - 1)->a_;
    }
    return false;
}

template <typename T>
TargetBitmap
SortedStorageView<T>::Range(size_t count,
                            const TargetBitmap& validity,
                            const int32_t* positions,
                            bool nulls_hold_positions,
                            const T& value,
                            CompareOp op) const {
    if (op == CompareOp::Equal || op == CompareOp::NotEqual) {
        const bool equal = op == CompareOp::Equal;
        if constexpr (std::is_floating_point_v<T>) {
            if (std::isnan(value)) {
                return equal ? TargetBitmap(count, false) : validity.clone();
            }
        }
        if (data_.size == 0) {
            return equal ? TargetBitmap(count, false) : validity.clone();
        }
        const auto* begin = data_.data;
        const auto [first, last] = std::equal_range(
            begin, begin + data_.size, IndexStructure<T>(value));
        const auto matched = static_cast<size_t>(last - first);
        if (positions != nullptr && matched > count / kNumericScanDivisor) {
            const auto lo = static_cast<size_t>(first - begin);
            const auto hi = static_cast<size_t>(last - begin);
            return equal ? MaskNullPositions(
                               ScanPositions(positions, count, lo, hi),
                               validity,
                               nulls_hold_positions)
                         : ScanPositionsComplement(
                               positions, count, validity, lo, hi);
        }
        // Literal values let SetNumericRow inline to a plain set or reset.
        if (equal) {
            TargetBitmap result(count, false);
            for (auto it = first; it != last; ++it) {
                SetNumericRow(result, static_cast<size_t>(it->idx_), true);
            }
            return result;
        }
        auto result = validity.clone();
        for (auto it = first; it != last; ++it) {
            SetNumericRow(result, static_cast<size_t>(it->idx_), false);
        }
        return result;
    }
    if constexpr (std::is_floating_point_v<T>) {
        if (std::isnan(value)) {
            return TargetBitmap(count, false);
        }
    }
    if (data_.size == 0 || ShouldSkip(value, value, op)) {
        return TargetBitmap(count, false);
    }
    const auto* begin = data_.data;
    const auto* end = begin + data_.size;
    const IndexStructure<T> target(value);
    auto first = begin;
    auto last = end;
    switch (op) {
        case CompareOp::LessThan:
            last = std::lower_bound(begin, end, target);
            break;
        case CompareOp::LessEqual:
            last = std::upper_bound(begin, end, target);
            break;
        case CompareOp::GreaterThan:
            first = std::upper_bound(begin, end, target);
            break;
        case CompareOp::GreaterEqual:
            first = std::lower_bound(begin, end, target);
            break;
        case CompareOp::Equal:
        case CompareOp::NotEqual:
            break;
    }
    return SelectPositions(
        count, validity, positions, nulls_hold_positions, first, last);
}

template <typename T>
TargetBitmap
SortedStorageView<T>::Range(size_t count,
                            const TargetBitmap& validity,
                            const int32_t* positions,
                            bool nulls_hold_positions,
                            const T& lo,
                            bool lo_inc,
                            const T& hi,
                            bool hi_inc) const {
    if constexpr (std::is_floating_point_v<T>) {
        if (std::isnan(lo) || std::isnan(hi)) {
            return TargetBitmap(count, false);
        }
    }
    if (data_.size == 0 || hi < lo || (lo == hi && !(lo_inc && hi_inc)) ||
        ShouldSkip(lo, hi, CompareOp::Equal)) {
        return TargetBitmap(count, false);
    }
    const auto* begin = data_.data;
    const auto* end = begin + data_.size;
    const auto first =
        lo_inc ? std::lower_bound(begin, end, IndexStructure<T>(lo))
               : std::upper_bound(begin, end, IndexStructure<T>(lo));
    const auto last = hi_inc
                          ? std::upper_bound(begin, end, IndexStructure<T>(hi))
                          : std::lower_bound(begin, end, IndexStructure<T>(hi));
    return SelectPositions(
        count, validity, positions, nulls_hold_positions, first, last);
}

template <typename T>
TargetBitmap
SortedStorageView<T>::SelectPositions(size_t count,
                                      const TargetBitmap& validity,
                                      const int32_t* positions,
                                      bool nulls_hold_positions,
                                      const IndexStructure<T>* first,
                                      const IndexStructure<T>* last) const {
    const auto* begin = data_.data;
    const auto* end = begin + data_.size;
    const auto matched = static_cast<size_t>(last - first);
    // The complement over validity is exact only with one value per row,
    // which is also when the row -> position map exists.
    const bool complement = positions != nullptr && matched > count / 2;
    const auto written = complement ? data_.size - matched : matched;
    if (positions != nullptr && written > count / kNumericScanDivisor) {
        return MaskNullPositions(
            ScanPositions(positions,
                          count,
                          static_cast<size_t>(first - begin),
                          static_cast<size_t>(last - begin)),
            validity,
            nulls_hold_positions);
    }
    if (complement) {
        auto result = validity.clone();
        for (auto it = begin; it != first; ++it) {
            SetNumericRow(result, static_cast<size_t>(it->idx_), false);
        }
        for (auto it = last; it != end; ++it) {
            SetNumericRow(result, static_cast<size_t>(it->idx_), false);
        }
        return result;
    }
    TargetBitmap result(count, false);
    for (auto it = first; it != last; ++it) {
        SetNumericRow(result, static_cast<size_t>(it->idx_), true);
    }
    return result;
}

template <typename T>
size_t
SortedStorageView<T>::Bound(const T& key, bool upper) const {
    const auto* first = data_.data;
    const auto* end = first + data_.size;
    const IndexStructure<T> target(key);
    return (upper ? std::upper_bound(first, end, target)
                  : std::lower_bound(first, end, target)) -
           first;
}

template <typename T>
void
SortedStorageView<T>::MarkRange(TargetBitmap& result,
                                size_t first,
                                size_t end,
                                bool set) const {
    for (size_t i = first; i < end; ++i) {
        SetNumericRow(result, static_cast<size_t>(data_.data[i].idx_), set);
    }
}

template <typename T>
T
SortedStorageView<T>::ValueAt(size_t index) const {
    AssertInfo(index < data_.size,
               "sorted value offset {} exceeds index size {}",
               index,
               data_.size);
    return data_.data[index].a_;
}

template <typename T>
bool
SortedStorageView<T>::ValidReverseIndex(int32_t index) const {
    return index >= 0 && static_cast<size_t>(index) < data_.size;
}

template <typename T>
int64_t
SortedStorageView<T>::MemoryUsage() const {
    return ToInt64(data_.data_heap_bytes);
}

template <typename T>
int64_t
SortedStorageView<T>::FileUsage() const {
    return ToInt64(data_.data_file_bytes);
}

template <typename T>
bool
SortedStorageView<T>::ShouldSkip(const T& lower,
                                 const T& upper,
                                 CompareOp op) const {
    if (data_.size == 0) {
        return true;
    }
    const auto& min = data_.data->a_;
    const auto& max = data_.data[data_.size - 1].a_;
    switch (op) {
        case CompareOp::LessThan:
            return upper <= min;
        case CompareOp::LessEqual:
            return upper < min;
        case CompareOp::GreaterThan:
            return lower >= max;
        case CompareOp::GreaterEqual:
            return lower > max;
        case CompareOp::Equal:
            return lower > max || upper < min;
        case CompareOp::NotEqual:
            return false;
    }
    return false;
}

}  // namespace sorted_reader_detail

template <typename T>
SortedIndexStorage<T>::SortedIndexStorage(OpenArgs args)
    : state(std::move(args.state)), values(std::move(args.storage)) {
    if (state.value_type == DataType::NONE) {
        if constexpr (std::is_same_v<T, std::string_view>) {
            state.value_type = DataType::VARCHAR;
        } else {
            state.value_type = CppDataType<T>(DataType::NONE);
        }
    }
    AssertInfo(
        state.idx_to_offsets_size == 0 || state.idx_to_offsets != nullptr,
        "sorted reader offset pointer is null");
    AssertInfo(!state.value_lookup ||
                   state.idx_to_offsets_size == state.total_num_rows,
               "sorted reader reverse offsets do not cover every row");
    AssertInfo(state.valid_bitset != nullptr,
               "sorted reader validity owner is null");
    AssertInfo(state.valid_bitset->size() == state.total_num_rows,
               "sorted reader validity size mismatch");
    validity_kind = BitmapValidity::Classify(*state.valid_bitset);
}

template <typename T>
SortedIndex<T>::SortedIndex(typename SortedIndexStorage<T>::OpenArgs args)
    : SortedIndex(std::make_shared<SortedIndexStorage<T>>(std::move(args))) {
}

template <typename T>
SortedIndex<T>::SortedIndex(
    std::shared_ptr<const SortedIndexStorage<T>> storage)
    : storage_(storage) {
    AssertInfo(storage != nullptr, "sorted index requires storage");
}

template <typename T>
SortedIndex<T>::SortedIndex(
    std::shared_ptr<cachinglayer::CacheSlot<SortedIndexStorage<T>>> slot,
    IndexMetadata metadata)
    : SortedIndex(std::move(slot), metadata, 0) {
}

template <typename T>
SortedIndex<T>::SortedIndex(
    std::shared_ptr<cachinglayer::CacheSlot<SortedIndexStorage<T>>> slot,
    IndexMetadata metadata,
    cachinglayer::cid_t cell)
    : storage_(CachedStorage{std::move(slot), metadata, cell}) {
    AssertInfo(std::get<CachedStorage>(storage_).slot != nullptr,
               "sorted index requires a cache slot");
    AssertInfo(metadata.count && *metadata.count >= 0,
               "sorted index requires a non-negative count");
}

template <typename T>
std::shared_ptr<const SortedIndexStorage<T>>
SortedIndex<T>::PinStorage(milvus::OpContext* op_ctx) const {
    if (const auto* resident =
            std::get_if<std::shared_ptr<const SortedIndexStorage<T>>>(
                &storage_)) {
        return *resident;
    }
    const auto& cached = std::get<CachedStorage>(storage_);
    std::shared_ptr<const SortedIndexStorage<T>> storage;
    if (const auto* resident = cached.slot->TryBorrowCell(cached.cell)) {
        storage = {cached.slot, resident};
    } else {
        auto pin = cachinglayer::SemiInlineGet(
            cached.slot->PinCells(op_ctx, {cached.cell}));
        const auto* cell = pin->get_ith_cell(cached.cell);
        storage = {std::move(pin), cell};
    }
    AssertInfo(
        storage != nullptr &&
            storage->state.total_num_rows == *cached.metadata.count &&
            storage->state.value_type == cached.metadata.value_type &&
            storage->state.nested == cached.metadata.caps.nested &&
            storage->state.value_lookup == cached.metadata.caps.value_lookup,
        "sorted storage disagrees with index metadata");
    return storage;
}

template <typename T>
void
SortedIndex<T>::CancelWarmup() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        cached->slot->CancelWarmup();
    }
}

template <typename T>
bool
SortedIndex<T>::IsCached() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        return cached->slot->IsCached(0);
    }
    return true;
}

template <typename T>
IndexMetadata
SortedIndex<T>::Metadata() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        return cached->metadata;
    }
    const auto& state =
        std::get<std::shared_ptr<const SortedIndexStorage<T>>>(storage_)->state;
    return {ReaderCaps{.predicate = true,
                       .pattern_match = std::is_same_v<T, std::string_view>,
                       .nested = state.nested,
                       .value_lookup = state.value_lookup,
                       .cheap_value_lookup = state.value_lookup,
                       .exact = !state.nested},
            state.nested ? Domain::Element : Domain::Row,
            state.value_type,
            static_cast<int64_t>(state.total_num_rows)};
}

template <typename T>
IIndexReaderBasePtr
SortedIndex<T>::CreateReader(milvus::OpContext* op_ctx) const {
    return IIndexReaderBasePtr(
        new SortedIndexReader<T>(this->shared_from_this(), op_ctx));
}

template <typename T>
SortedIndexReader<T>::SortedIndexReader(OpenArgs args)
    : SortedIndexReader(std::make_shared<SortedIndex<T>>(std::move(args)),
                        nullptr) {
}

template <typename T>
SortedIndexReader<T>::SortedIndexReader(
    std::shared_ptr<const SortedIndex<T>> index, milvus::OpContext* op_ctx)
    : index_(std::move(index)), op_ctx_(op_ctx) {
}

template <typename T>
SortedIndexReader<T>::~SortedIndexReader() = default;

template <typename T>
ReaderCaps
SortedIndexReader<T>::Caps() const {
    return index_->Metadata().caps;
}

template <typename T>
Domain
SortedIndexReader<T>::CoordDomain() const {
    return index_->Metadata().domain;
}

template <typename T>
int64_t
SortedIndexReader<T>::Count() const {
    return *index_->Metadata().count;
}

template <typename T>
DataType
SortedIndexReader<T>::ValueType() const {
    return index_->Metadata().value_type;
}

template <typename T>
cachinglayer::ResourceUsage
SortedIndexStorage<T>::CellByteSize() const {
    auto memory = ToInt64(state.valid_bitset->size_in_bytes() +
                          state.idx_to_offsets_heap_bytes) +
                  values.MemoryUsage();
    if (json_exists) {
        const auto bytes =
            ToInt64(sizeof(TargetBitmap) + json_exists->size_in_bytes());
        AssertInfo(memory <= std::numeric_limits<int64_t>::max() - bytes,
                   "sorted reader resource size exceeds int64 capacity");
        memory += bytes;
    }
    return {memory,
            ToInt64(state.idx_to_offsets_file_bytes) + values.FileUsage()};
}

namespace {

const int32_t*
RowPositions(const sorted_reader_detail::SortedReaderState& state) {
    return state.value_lookup && state.idx_to_offsets_size != 0
               ? state.idx_to_offsets
               : nullptr;
}

}  // namespace

template <typename T>
TargetBitmap
SortedIndexReader<T>::In(size_t n, const T* values) const {
    const auto& storage = GetStorage();
    AssertInfo(n == 0 || values != nullptr,
               "sorted In received null values with non-zero count");
    return storage->values.Membership(storage->state.total_num_rows,
                                      *storage->state.valid_bitset,
                                      RowPositions(storage->state),
                                      storage->state.nulls_hold_positions,
                                      n,
                                      values,
                                      true);
}

template <typename T>
TargetBitmap
SortedIndexReader<T>::NotIn(size_t n, const T* values) const {
    const auto& storage = GetStorage();
    AssertInfo(n == 0 || values != nullptr,
               "sorted NotIn received null values with non-zero count");
    return storage->values.Membership(storage->state.total_num_rows,
                                      *storage->state.valid_bitset,
                                      RowPositions(storage->state),
                                      storage->state.nulls_hold_positions,
                                      n,
                                      values,
                                      false);
}

template <typename T>
TargetBitmap
SortedIndexReader<T>::Range(const T& value, CompareOp op) const {
    const auto& storage = GetStorage();
    return storage->values.Range(storage->state.total_num_rows,
                                 *storage->state.valid_bitset,
                                 RowPositions(storage->state),
                                 storage->state.nulls_hold_positions,
                                 value,
                                 op);
}

template <typename T>
TargetBitmap
SortedIndexReader<T>::Range(const T& lo,
                            bool lo_inc,
                            const T& hi,
                            bool hi_inc) const {
    const auto& storage = GetStorage();
    return storage->values.Range(storage->state.total_num_rows,
                                 *storage->state.valid_bitset,
                                 RowPositions(storage->state),
                                 storage->state.nulls_hold_positions,
                                 lo,
                                 lo_inc,
                                 hi,
                                 hi_inc);
}

template <typename T>
bool
SortedIndexReader<T>::Contain(const T& value) const {
    const auto& storage = GetStorage();
    return storage->values.Contain(value);
}

template <typename T>
std::pair<std::vector<int64_t>, bool>
SortedIndexReader<T>::FindFirstN(int64_t limit,
                                 const BitsetTypeView& bitset) const {
    const auto& storage = GetStorage();
    return storage->values.FindFirstN(limit, bitset);
}

template <typename T>
std::optional<owned_t<T>>
SortedIndexReader<T>::Lookup(int64_t offset) const {
    const auto& storage = GetStorage();
    if (!storage->state.value_lookup) {
        return std::nullopt;
    }
    AssertInfo(offset >= 0 &&
                   static_cast<size_t>(offset) < storage->state.total_num_rows,
               "sorted lookup offset {} is outside [0, {})",
               offset,
               storage->state.total_num_rows);
    const auto row = static_cast<size_t>(offset);
    if (!(*storage->state.valid_bitset)[row]) {
        return std::nullopt;
    }
    AssertInfo(row < storage->state.idx_to_offsets_size,
               "sorted offset map does not cover row {}",
               row);
    const auto index = storage->state.idx_to_offsets[row];
    if (!storage->values.ValidReverseIndex(index)) {
        ThrowInfo(DataFormatBroken,
                  "sorted value offset {} is invalid for row {}",
                  index,
                  row);
    }
    return owned_t<T>(storage->values.ValueAt(static_cast<size_t>(index)));
}

template <typename T>
bool
SortedIndexReader<T>::HasValueLookup() const {
    return GetStorage()->state.value_lookup;
}

template <typename T>
void
SortedIndexReader<T>::Gather(
    const int64_t* offsets,
    int64_t count,
    const std::function<void(int64_t i, const T*, bool valid)>& out) const {
    const auto& storage = GetStorage();
    AssertInfo(count >= 0 && (count == 0 || offsets != nullptr),
               "sorted Gather received invalid offsets/count");
    if (!storage->state.value_lookup) {
        for (int64_t i = 0; i < count; ++i) {
            out(i, nullptr, false);
        }
        return;
    }
    for (int64_t i = 0; i < count; ++i) {
        const auto row = offsets[i];
        AssertInfo(row >= 0 &&
                       static_cast<size_t>(row) < storage->state.total_num_rows,
                   "sorted gather offset {} is outside [0, {})",
                   row,
                   storage->state.total_num_rows);
        const auto coordinate = static_cast<size_t>(row);
        if (!(*storage->state.valid_bitset)[coordinate]) {
            out(i, nullptr, false);
            continue;
        }
        AssertInfo(coordinate < storage->state.idx_to_offsets_size,
                   "sorted offset map does not cover row {}",
                   row);
        const auto index = storage->state.idx_to_offsets[coordinate];
        if (!storage->values.ValidReverseIndex(index)) {
            ThrowInfo(DataFormatBroken,
                      "sorted value offset {} is invalid for row {}",
                      index,
                      row);
        }
        const auto value = storage->values.ValueAt(static_cast<size_t>(index));
        out(i, &value, true);
    }
}

template <typename T>
TargetBitmap
SortedIndexReader<T>::IsNull() const {
    const auto& storage = GetStorage();
    auto result = storage->state.valid_bitset->clone();
    result.flip();
    return result;
}

template <typename T>
TargetBitmap
SortedIndexReader<T>::IsNotNull() const {
    const auto& storage = GetStorage();
    return storage->state.valid_bitset->clone();
}

namespace sorted_reader_detail {

SortedStorageView<std::string_view>::SortedStorageView(OpenArgs args)
    : layout_(std::move(args.layout)) {
    AssertInfo(layout_ != nullptr, "sorted string layout must not be null");
}

void
SortedStorageView<std::string_view>::MarkMembership(
    TargetBitmap& result,
    size_t n,
    const std::string_view* values,
    bool match) const {
    VisitLayout(*layout_, [&](const auto& layout) {
        VisitListMatches(layout, n, values, [&](size_t i) {
            WritePostings(result, layout, i, i + 1, match);
        });
    });
}

TargetBitmap
SortedStorageView<std::string_view>::Membership(size_t count,
                                                const TargetBitmap& validity,
                                                const int32_t* positions,
                                                bool,
                                                size_t n,
                                                const std::string_view* values,
                                                bool match) const {
    return VisitLayout(*layout_, [&](const auto& layout) {
        auto result = match ? TargetBitmap(count, false) : validity.clone();
        // Matched unique ordinals, ascending; looking them up reads no
        // postings.
        std::vector<size_t> matched;
        VisitListMatches(
            layout, n, values, [&](size_t i) { matched.push_back(i); });
        if (matched.empty()) {
            return result;
        }
        if (positions != nullptr) {
            detail::SortedRanges ranges;
            size_t rows = 0;
            for (const auto i : matched) {
                detail::AppendSortedRange(ranges, i, i + 1);
                rows += layout.PostingRows(i, i + 1);
            }
            if (StringScanPays(count, matched.size(), rows, ranges.size())) {
                return match ? ScanPositionRanges(positions, count, ranges)
                             : ScanPositionRangesComplement(
                                   positions, count, validity, ranges);
            }
        }
        for (const auto i : matched) {
            const auto posting = layout.Posting(i);
            if (match) {
                WritePosting<true>(result, posting);
            } else {
                WritePosting<false>(result, posting);
            }
        }
        return result;
    });
}

void
SortedStorageView<std::string_view>::VisitMatchedOrdinals(
    std::span<const std::string_view> keys,
    folly::FunctionRef<void(size_t)> visit) const {
    VisitLayout(*layout_, [&](const auto& layout) {
        using Layout = std::decay_t<decltype(layout)>;
        if constexpr (std::is_same_v<Layout, PackedStringLayout>) {
            detail::VisitOrderedStringMatchesInRange(layout, keys, visit);
        } else {
            detail::VisitOrderedMatches(
                layout.UniqueCount(),
                keys,
                [&](size_t i) { return layout.Value(i); },
                [&](size_t i, auto) { visit(i); });
        }
    });
}

bool
SortedStorageView<std::string_view>::Contain(
    const std::string_view& value) const {
    return VisitLayout(*layout_, [&](const auto& layout) {
        const auto index = LowerBound(layout, value);
        return index < layout.UniqueCount() && layout.Value(index) == value &&
               layout.Posting(index).size > 0;
    });
}

std::pair<std::vector<int64_t>, bool>
SortedStorageView<std::string_view>::FindFirstN(
    int64_t limit, const BitsetTypeView& bitset) const {
    return CollectPkOffsets(*this, limit, bitset);
}

bool
SortedStorageView<std::string_view>::AppendPkOffsets(
    const BitsetTypeView& mask,
    size_t cap,
    std::vector<int64_t>& rows,
    std::optional<std::string>&) const {
    // A complete posting list belongs to exactly one dictionary block.
    return VisitLayout(*layout_, [&](const auto& layout) {
        const auto count = layout.UniqueCount();
        for (size_t i = 0; i < count; ++i) {
            const auto posting = layout.Posting(i);
            int64_t latest = -1;
            for (size_t j = 0; j < posting.size; ++j) {
                const int64_t row = PostingRow(posting, j);
                if (static_cast<size_t>(row) < mask.size() && !mask[row] &&
                    row > latest) {
                    latest = row;
                }
            }
            if (latest >= 0) {
                if (rows.size() == cap) {
                    return true;
                }
                rows.push_back(latest);
            }
        }
        return false;
    });
}

TargetBitmap
SortedStorageView<std::string_view>::Range(size_t count,
                                           const TargetBitmap& validity,
                                           const int32_t* positions,
                                           bool,
                                           const std::string_view& value,
                                           CompareOp op) const {
    return VisitLayout(*layout_, [&](const auto& layout) {
        if (op == CompareOp::Equal || op == CompareOp::NotEqual) {
            const bool equal = op == CompareOp::Equal;
            auto result = equal ? TargetBitmap(count, false) : validity.clone();
            const auto index = LowerBound(layout, value);
            if (index >= layout.UniqueCount() || layout.Value(index) != value) {
                return result;
            }
            const auto posting = layout.Posting(index);
            if (positions != nullptr &&
                StringScanPays(count, 1, posting.size)) {
                return equal
                           ? ScanPositions(positions, count, index, index + 1)
                           : ScanPositionsComplement(
                                 positions, count, validity, index, index + 1);
            }
            if (equal) {
                WritePosting<true>(result, posting);
            } else {
                WritePosting<false>(result, posting);
            }
            return result;
        }
        size_t begin = 0;
        size_t end = layout.UniqueCount();
        switch (op) {
            case CompareOp::GreaterThan:
                begin = UpperBound(layout, value);
                break;
            case CompareOp::GreaterEqual:
                begin = LowerBound(layout, value);
                break;
            case CompareOp::LessThan:
                end = LowerBound(layout, value);
                break;
            case CompareOp::LessEqual:
                end = UpperBound(layout, value);
                break;
            case CompareOp::Equal:
            case CompareOp::NotEqual:
                break;
        }
        return SelectValues(layout, count, positions, begin, end);
    });
}

TargetBitmap
SortedStorageView<std::string_view>::Range(size_t count,
                                           const TargetBitmap&,
                                           const int32_t* positions,
                                           bool,
                                           const std::string_view& lo,
                                           bool lo_inc,
                                           const std::string_view& hi,
                                           bool hi_inc) const {
    if (hi < lo || (lo == hi && !(lo_inc && hi_inc))) {
        return TargetBitmap(count, false);
    }
    return VisitLayout(*layout_, [&](const auto& layout) {
        const auto begin =
            lo_inc ? LowerBound(layout, lo) : UpperBound(layout, lo);
        const auto end =
            hi_inc ? UpperBound(layout, hi) : LowerBound(layout, hi);
        return SelectValues(layout, count, positions, begin, end);
    });
}

size_t
SortedStorageView<std::string_view>::Bound(const std::string_view& key,
                                           bool upper) const {
    return VisitLayout(*layout_, [&](const auto& layout) {
        return upper ? UpperBound(layout, key) : LowerBound(layout, key);
    });
}

void
SortedStorageView<std::string_view>::MarkRange(TargetBitmap& result,
                                               size_t first,
                                               size_t end,
                                               bool set) const {
    VisitLayout(*layout_, [&](const auto& layout) {
        WritePostings(result, layout, first, end, set);
    });
}

std::string_view
SortedStorageView<std::string_view>::ValueAt(size_t index) const {
    return layout_->Value(index);
}

bool
SortedStorageView<std::string_view>::ValidReverseIndex(int32_t index) const {
    return index >= 0 && static_cast<size_t>(index) < layout_->UniqueCount();
}

int64_t
SortedStorageView<std::string_view>::MemoryUsage() const {
    return layout_->MemoryUsage();
}

int64_t
SortedStorageView<std::string_view>::FileUsage() const {
    return layout_->FileUsage();
}

void
SortedStorageView<std::string_view>::MarkPattern(TargetBitmap& result,
                                                 std::string_view pattern,
                                                 PatternOp op) const {
    VisitLayout(*layout_, [&](const auto& layout) {
        if (op == PatternOp::PrefixMatch) {
            const auto range = PrefixRange(layout, pattern);
            for (size_t i = range.first; i < range.second; ++i) {
                WritePosting<true>(result, layout.Posting(i));
            }
            return;
        }

        if (op == PatternOp::Match) {
            const std::string owned(pattern);
            const auto prefix = extract_fixed_prefix_from_pattern(owned);
            const auto range = PrefixRange(layout, prefix);
            LikePatternMatcher matcher(owned);
            for (size_t i = range.first; i < range.second; ++i) {
                if (matcher(layout.Value(i))) {
                    WritePosting<true>(result, layout.Posting(i));
                }
            }
            return;
        }

        if (op == PatternOp::RegexMatch) {
            PartialRegexMatcher matcher{std::string(pattern)};
            for (size_t i = 0; i < layout.UniqueCount(); ++i) {
                if (matcher(layout.Value(i))) {
                    WritePosting<true>(result, layout.Posting(i));
                }
            }
            return;
        }

        if (op != PatternOp::PostfixMatch && op != PatternOp::InnerMatch) {
            ThrowInfo(OpTypeInvalid,
                      "invalid pattern operator for sorted string index");
        }

        for (size_t i = 0; i < layout.UniqueCount(); ++i) {
            const auto value = layout.Value(i);
            bool matches = false;
            if (op == PatternOp::PostfixMatch) {
                matches =
                    value.size() >= pattern.size() &&
                    value.substr(value.size() - pattern.size()) == pattern;
            } else if (op == PatternOp::InnerMatch) {
                matches = value.find(pattern) != std::string_view::npos;
            }
            if (matches) {
                WritePosting<true>(result, layout.Posting(i));
            }
        }
    });
}

}  // namespace sorted_reader_detail

#define INSTANTIATE_SORTED_READER(T)                           \
    template class sorted_reader_detail::SortedStorageView<T>; \
    template class SortedIndexStorage<T>;                      \
    template class SortedIndex<T>;                             \
    template class SortedIndexReader<T>;
INSTANTIATE_SORTED_READER(bool)
INSTANTIATE_SORTED_READER(int8_t)
INSTANTIATE_SORTED_READER(int16_t)
INSTANTIATE_SORTED_READER(int32_t)
INSTANTIATE_SORTED_READER(int64_t)
INSTANTIATE_SORTED_READER(float)
INSTANTIATE_SORTED_READER(double)
#undef INSTANTIATE_SORTED_READER

template class SortedIndexStorage<std::string_view>;
template class SortedIndex<std::string_view>;
template class SortedIndexReader<std::string_view>;

}  // namespace milvus::index
