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
#include "segcore/UpdatesRecord.h"
#include <algorithm>
#include <limits>
#include <type_traits>
#include <optional>
#include <cstdint>
#include <cstring>
#include <chrono>
#include <functional>
#include <memory>
#include <tuple>
#include <vector>

namespace milvus::segcore::update_detail {
using RecordID = uint32_t;

inline uint8_t
PackedWidth(uint64_t value) {
    return value ? static_cast<uint8_t>((64 - __builtin_clzll(value) + 7) / 8)
                 : 1;
}
inline uint64_t
ReadPacked(const uint8_t* at, uint8_t width) {
    uint64_t result = 0;
    for (uint8_t i = 0; i < width; ++i) result |= uint64_t{at[i]} << (8 * i);
    return result;
}
inline void
WritePacked(uint8_t* at, uint8_t width, uint64_t value) {
    for (uint8_t i = 0; i < width; ++i)
        at[i] = static_cast<uint8_t>(value >> (8 * i));
}

// Raw batches are kept in arrival order until their immutable replacement
// is published. A worker only sees a sealed batch.
template <typename T>
struct UpdateCell {
    Timestamp ts;
    T value;
    uint32_t row;
    bool null;
};

template <typename T>
struct UpdateTail {
    using Cell = UpdateCell<T>;
    std::vector<Cell> cells;
    Timestamp min_ts = std::numeric_limits<Timestamp>::max(), max_ts = 0;
    size_t row_count = 0;

    void
    Append(const Cell& cell) {
        cells.push_back(cell);
        min_ts = std::min(min_ts, cell.ts);
        max_ts = std::max(max_ts, cell.ts);
    }
};

struct Int64Predicate {
    int64_t lower, upper;
    bool lower_inclusive, upper_inclusive;
    std::optional<std::span<const int64_t>> terms = std::nullopt;
    bool negate = false;
    bool
    Contains(int64_t v) const {
        if (terms)
            return std::binary_search(terms->begin(), terms->end(), v) !=
                   negate;
        return (lower_inclusive ? lower <= v : lower < v) &&
               (upper_inclusive ? v <= upper : v < upper);
    }
};

// A range-local bitmap when dense enough, otherwise just the sorted offsets.
// Round the start down to a word so the bitmap operations stay aligned.
struct PartCoverage {
    uint32_t first = 0;
    TargetBitmap bitmap;
    std::vector<uint32_t> offsets;

    void
    Init(uint32_t begin, uint32_t last, size_t distinct) {
        first = begin & ~uint32_t{63};
        const auto bits = size_t(last) + 1 - first;
        if ((bits + 63) / 64 * 8 <= distinct * sizeof(uint32_t))
            bitmap.resize(bits, false);
        else
            offsets.reserve(distinct);
    }
    void
    Add(uint32_t row) {
        if (bitmap.empty())
            offsets.push_back(row);
        else
            bitmap[row - first] = true;
    }
    bool
    Contains(uint32_t row) const {
        if (bitmap.empty())
            return std::binary_search(offsets.begin(), offsets.end(), row);
        return row >= first && row - first < bitmap.size() &&
               bitmap[row - first];
    }
    // Count winners against newer parts, including NULL assignments.
    size_t
    AddToAndCountNew(TargetBitmap& seen) const {
        if (!bitmap.empty()) {
            auto span = seen.view(first, bitmap.size());
            const auto before = span.count();
            span |= bitmap.view();
            return span.count() - before;
        }
        size_t added = 0;
        for (auto row : offsets) {
            added += !seen[row];
            seen[row] = true;
        }
        return added;
    }
    void
    Cover(TargetBitmap& hits,
          TargetBitmap& valid,
          bool complement,
          TargetBitmap* touched) const {
        if (bitmap.empty()) {
            for (auto row : offsets) {
                if (row >= hits.size())
                    break;
                hits[row] = complement;
                valid[row] = true;
                if (touched)
                    (*touched)[row] = true;
            }
        } else if (first < hits.size()) {
            auto n = std::min(bitmap.size(), hits.size() - first);
            auto mask = bitmap.view(0, n);
            auto out = hits.view(first, n);
            if (complement)
                out |= mask;
            else
                out -= mask;
            valid.view(first, n) |= mask;
            if (touched)
                touched->view(first, n) |= mask;
        }
    }
    size_t
    Bytes() const {
        return bitmap.size_in_bytes() + offsets.capacity() * sizeof(uint32_t);
    }
};

// Physical row order is the offset index. IDs are local to this immutable
// image. Layout: [values][latest-per-row IDs][offsets][TS deltas + NULL bits].
// Non-trivial values retain their normal owners outside the byte image.
template <typename T>
struct UpdatePart {
    using Cell = UpdateCell<T>;
    static constexpr size_t kBlock = 4096;
    struct Block {
        Timestamp base;
        size_t start;
        uint8_t width;
        bool has_null;
    };
    size_t count = 0, distinct = 0, non_null = 0;
    size_t offsets_begin = 0, index_begin = 0, bytes = 0;
    uint8_t offset_width = 1;
    Timestamp min_ts = 0, max_ts = 0;
    std::vector<Block> blocks;
    std::vector<uint8_t> image;
    std::shared_ptr<const uint8_t> mapped;
    std::vector<T> owners;
    PartCoverage coverage;

    size_t
    StructuralBytes() const {
        return bytes + coverage.Bytes() + blocks.capacity() * sizeof(Block) +
               owners.capacity() * sizeof(T);
    }
    uint64_t sort_ns = 0, build_ns = 0;

    const uint8_t*
    Data() const {
        return mapped ? mapped.get() : image.data();
    }
    uint32_t
    Offset(size_t i) const {
        const auto* p = Data() + offsets_begin + i * offset_width;
        if (offset_width == 3)
            return uint32_t(p[0]) | uint32_t(p[1]) << 8 | uint32_t(p[2]) << 16;
        return static_cast<uint32_t>(ReadPacked(p, offset_width));
    }
    Timestamp
    Time(size_t i) const {
        const auto& b = blocks[i / kBlock];
        return b.base +
               ReadPacked(Data() + b.start + (i % kBlock) * b.width, b.width);
    }
    bool
    Null(size_t i) const {
        const auto& b = blocks[i / kBlock];
        if (!b.has_null)
            return false;
        const auto n = std::min(kBlock, count - i / kBlock * kBlock);
        return Data()[b.start + n * b.width + (i % kBlock) / 8] &
               (1u << (i % 8));
    }
    T
    Value(size_t i) const {
        if constexpr (std::is_trivially_copyable_v<T>) {
            T result;
            std::memcpy(&result, Data() + i * sizeof(T), sizeof(T));
            return result;
        } else {
            return owners[i];
        }
    }
    Cell
    Read(size_t i) const {
        return {Time(i), Value(i), Offset(i), Null(i)};
    }
    RecordID
    Id(size_t i) const {
        RecordID result;
        std::memcpy(
            &result, Data() + index_begin + i * sizeof(result), sizeof(result));
        return result;
    }
    std::optional<Cell>
    Lookup(uint32_t row, Timestamp ts) const {
        if (ts < min_ts || !coverage.Contains(row))
            return {};
        size_t lo = 0, hi = count;
        while (lo < hi) {
            const auto mid = lo + (hi - lo) / 2;
            const auto offset = Offset(mid);
            if (offset < row ||
                (offset == row && (ts >= max_ts || Time(mid) <= ts)))
                lo = mid + 1;
            else
                hi = mid;
        }
        if (lo && Offset(lo - 1) == row)
            return Read(lo - 1);
        return {};
    }

    static std::shared_ptr<const UpdatePart>
    Build(const UpdateTail<T>& input,
          bool index,
          const UpdatesRecord::Options::MapPart& map_part) {
        const auto begin = std::chrono::steady_clock::now();
        auto result = std::make_shared<UpdatePart>();
        auto& p = *result;
        auto cells = input.cells;
        std::sort(cells.begin(), cells.end(), [](const auto& a, const auto& b) {
            return std::tie(a.row, a.ts) < std::tie(b.row, b.ts);
        });
        p.count = cells.size();
        p.min_ts = input.min_ts;
        p.max_ts = input.max_ts;
        p.offset_width =
            PackedWidth(std::min<uint64_t>(input.row_count - 1, UINT32_MAX));
        auto last = [&](size_t i) {
            return i + 1 == p.count || cells[i + 1].row != cells[i].row;
        };
        for (size_t i = 0; i < p.count; ++i) p.distinct += last(i);
        p.coverage.Init(cells.front().row, cells.back().row, p.distinct);
        std::vector<RecordID> ids;
        if (index)
            ids.reserve(p.distinct);
        for (size_t i = 0; i < p.count; ++i) {
            if (!last(i))
                continue;
            p.coverage.Add(cells[i].row);
            if (index)
                ids.push_back(static_cast<RecordID>(i));
        }
        if constexpr (std::is_same_v<T, int64_t>) {
            std::sort(ids.begin(), ids.end(), [&](RecordID a, RecordID b) {
                return std::tie(cells[a].null, cells[a].value, a) <
                       std::tie(cells[b].null, cells[b].value, b);
            });
            p.non_null = ids.size();
            while (p.non_null && cells[ids[p.non_null - 1]].null) --p.non_null;
        }
        const auto sorted = std::chrono::steady_clock::now();
        if constexpr (std::is_trivially_copyable_v<T>)
            p.index_begin = p.count * sizeof(T);
        else
            p.owners.reserve(p.count);
        p.offsets_begin = p.index_begin + ids.size() * sizeof(RecordID);
        p.bytes = p.offsets_begin + p.count * p.offset_width;
        p.blocks.reserve((p.count + kBlock - 1) / kBlock);
        for (size_t i = 0; i < p.count; i += kBlock) {
            const size_t n = std::min(kBlock, p.count - i);
            Timestamp low = cells[i].ts, high = low;
            bool nullable = false;
            for (size_t j = i; j < i + n; ++j) {
                low = std::min(low, cells[j].ts);
                high = std::max(high, cells[j].ts);
                nullable |= cells[j].null;
            }
            const uint8_t width = PackedWidth(high - low);
            p.blocks.push_back({low, p.bytes, width, nullable});
            p.bytes += n * width + (nullable ? (n + 7) / 8 : 0);
        }
        p.image.resize(p.bytes);
        if (!ids.empty())
            std::memcpy(p.image.data() + p.index_begin,
                        ids.data(),
                        ids.size() * sizeof(RecordID));
        for (size_t i = 0; i < p.count; ++i) {
            const auto& cell = cells[i];
            auto* data = p.image.data();
            if constexpr (std::is_trivially_copyable_v<T>)
                std::memcpy(data + i * sizeof(T), &cell.value, sizeof(T));
            else
                p.owners.push_back(cell.value);
            WritePacked(data + p.offsets_begin + i * p.offset_width,
                        p.offset_width,
                        cell.row);
            const auto& b = p.blocks[i / kBlock];
            WritePacked(data + b.start + (i % kBlock) * b.width,
                        b.width,
                        cell.ts - b.base);
            if (cell.null) {
                const auto n = std::min(kBlock, p.count - i / kBlock * kBlock);
                data[b.start + n * b.width + (i % kBlock) / 8] |=
                    uint8_t(1u << (i % 8));
            }
        }
        if (index && map_part) {
            p.mapped = map_part(p.image.data(), p.bytes);
            if (!p.mapped)
                return {};
            std::vector<uint8_t>().swap(p.image);
        }
        using namespace std::chrono;
        p.sort_ns = duration_cast<nanoseconds>(sorted - begin).count();
        p.build_ns =
            duration_cast<nanoseconds>(steady_clock::now() - begin).count();
        return result;
    }
    // The index excludes older versions of the same row in THIS part only.
    // A later part can still revoke a hit, including by assigning NULL.
    size_t
    Correct(const Int64Predicate& r,
            TargetBitmap& hits,
            TargetBitmap& valid,
            TargetBitmap* touched) const {
        auto bound = [&](int64_t value, bool upper) {
            size_t lo = 0, hi = non_null;
            while (lo < hi) {
                auto mid = lo + (hi - lo) / 2;
                auto v = Value(Id(mid));
                if (v < value || (upper && v == value))
                    lo = mid + 1;
                else
                    hi = mid;
            }
            return lo;
        };
        const size_t lo = r.terms ? 0 : bound(r.lower, !r.lower_inclusive);
        const size_t hi =
            r.terms ? 0 : std::max(lo, bound(r.upper, r.upper_inclusive));
        const bool complement = r.terms ? r.negate : hi - lo > non_null / 2;
        size_t visited = 0;
        coverage.Cover(hits, valid, complement, touched);
        auto apply = [&](size_t first, size_t last) {
            visited += last - first;
            for (size_t i = first; i < last; ++i) {
                auto row = Offset(Id(i));
                if (row < hits.size())
                    hits[row] = !complement;
            }
        };
        if (r.terms) {
            // IN and NOT IN share one coverage pass per part.
            for (int64_t term : *r.terms)
                apply(bound(term, false), bound(term, true));
        } else if (complement) {
            apply(0, lo);
            apply(hi, non_null);
        } else {
            apply(lo, hi);
        }
        for (size_t i = non_null; i < distinct; ++i) {
            auto row = Offset(Id(i));
            if (row < hits.size()) {
                hits[row] = false;
                valid[row] = false;
            }
        }
        return visited + distinct - non_null;
    }
};
}  // namespace milvus::segcore::update_detail
