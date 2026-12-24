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
#include <ranges>
#include <span>
#include <unordered_map>
#include "index/scalar/sort/SortedBlockTranslator.h"

namespace milvus::index {

template <typename T>
struct SortedBlockDirectory {
    using Cell = SortedBlockStorage<T>;
    using Slot = cachinglayer::CacheSlot<Cell>;
    struct Block {
        size_t id;
        size_t start;
        size_t count;
        size_t bytes;
        size_t valid_count{};
        std::optional<std::pair<owned_t<T>, owned_t<T>>> bounds;
    };

    std::shared_ptr<const Cell>
    Pin(size_t id, OpContext* ctx) const {
        if (const auto* borrowed = slot->TryBorrowCell(id)) {
            return {slot, borrowed};
        }
        auto pin = slot->PinOneCellDirect(ctx, id);
        const auto* cell = pin->get_ith_cell(id);
        return {std::move(pin), cell};
    }

    std::shared_ptr<Slot> slot;
    std::vector<Block> keys;
    std::vector<Block> forward;
    size_t pin_budget{};
    size_t valid_count{};
    bool bounded{true};
};

template <typename T>
class BlockedSortedReader final
    : public IIndexReaderBase,
      public IPkLookupReader<T>,
      public IScalarValueReader<T>,
      public INullReader,
      public PatternMatchReaderAdapter<BlockedSortedReader<T>, T> {
    using Directory = SortedBlockDirectory<T>;
    using Block = typename Directory::Block;
    using Cell = typename Directory::Cell;

 public:
    BlockedSortedReader(std::shared_ptr<const Directory> blocks,
                        IndexMetadata metadata,
                        OpContext* ctx)
        : blocks_(std::move(blocks)), metadata_(metadata), ctx_(ctx) {
    }
    ReaderCaps
    Caps() const override {
        return metadata_.caps;
    }
    Domain
    CoordDomain() const override {
        return metadata_.domain;
    }
    int64_t
    Count() const override {
        return *metadata_.count;
    }
    DataType
    ValueType() const override {
        return metadata_.value_type;
    }

    bool
    Contain(const T& key) const override {
        if constexpr (std::is_floating_point_v<T>) {
            if (std::isnan(key)) {
                return false;
            }
        }
        const auto& keys = blocks_->keys;
        auto it = keys.begin();
        if (blocks_->bounded) {
            it = std::lower_bound(
                it, keys.end(), key, [](const auto& b, const T& k) {
                    return b.bounds->second < k;
                });
        }
        for (; it != keys.end(); ++it) {
            if (it->bounds) {
                if (key < it->bounds->first) {
                    break;
                }
                if (it->bounds->second < key) {
                    continue;
                }
            }
            if (blocks_->Pin(it->id, ctx_)->values->Contain(key)) {
                return true;
            }
        }
        return false;
    }

    std::pair<std::vector<int64_t>, bool>
    FindFirstN(int64_t limit, const BitsetTypeView& mask) const override {
        const size_t cap = limit > 0 ? static_cast<size_t>(limit) : SIZE_MAX;
        std::vector<int64_t> rows;
        rows.reserve(std::min(cap, mask.size()));
        std::optional<owned_t<T>> tail;
        for (const auto& block : blocks_->keys) {
            auto pin = blocks_->Pin(block.id, ctx_);
            if (pin->values->AppendPkOffsets(mask, cap, rows, tail)) {
                return {std::move(rows), true};
            }
        }
        return {std::move(rows), false};
    }

    TargetBitmap
    In(size_t n, const T* keys) const override {
        return Membership(n, keys, true);
    }

    TargetBitmap
    NotIn(size_t n, const T* keys) const override {
        return Membership(n, keys, false);
    }

    TargetBitmap
    Range(const T& value, CompareOp op) const override {
        switch (op) {
            case CompareOp::NotEqual:
                return NotIn(1, &value);
            case CompareOp::Equal:
                return SelectRange(&value, true, &value, true);
            case CompareOp::LessThan:
            case CompareOp::LessEqual:
                return SelectRange(
                    nullptr, false, &value, op == CompareOp::LessEqual);
            case CompareOp::GreaterThan:
            case CompareOp::GreaterEqual:
                return SelectRange(
                    &value, op == CompareOp::GreaterEqual, nullptr, false);
        }
        ThrowInfo(OpTypeInvalid, "invalid sorted range comparison");
    }
    TargetBitmap
    Range(const T& lo, bool lo_inc, const T& hi, bool hi_inc) const override {
        return SelectRange(&lo, lo_inc, &hi, hi_inc);
    }
    TargetBitmap
    IsNull() const override {
        auto result = IsNotNull();
        result.flip();
        return result;
    }
    std::optional<BitmapValidity>
    SharedValidity() const override {
        if (blocks_->valid_count == static_cast<size_t>(Count())) {
            return BitmapValidity{ValidityKind::AllValid};
        }
        if (blocks_->valid_count == 0) {
            return BitmapValidity{ValidityKind::AllNull};
        }
        return std::nullopt;
    }

    TargetBitmap
    IsNotNull() const override {
        TargetBitmap result;
        result.reserve(Count());
        for (const auto& block : blocks_->forward) {
            if (block.valid_count == 0 || block.valid_count == block.count) {
                result.resize(result.size() + block.count,
                              block.valid_count != 0);
            } else {
                result.append(
                    *blocks_->Pin(block.id, ctx_)->state.valid_bitset);
            }
        }
        return result;
    }
    TargetBitmap
    PatternMatchImpl(std::string_view value, PatternOp op) const {
        TargetBitmap result(Count(), false);
        VisitKeys([](const auto&) { return true; },
                  [&](const auto& v) { v.MarkPattern(result, value, op); });
        return result;
    }
    bool
    HasValueLookup() const override {
        return metadata_.caps.value_lookup;
    }
    std::optional<owned_t<T>>
    Lookup(int64_t row) const override {
        if (!HasValueLookup()) {
            return std::nullopt;
        }
        const auto& f = Forward(row);
        const auto pos = Position(*blocks_->Pin(f.id, ctx_), row - f.start);
        if (pos < 0) {
            return std::nullopt;
        }
        const auto& key = Locate(blocks_->keys, pos);
        return owned_t<T>(
            blocks_->Pin(key.id, ctx_)->values->ValueAt(pos - key.start));
    }

    void
    Gather(const int64_t* rows,
           int64_t count,
           const std::function<void(int64_t, const T*, bool)>& out)
        const override {
        AssertInfo(count >= 0 && (!count || rows),
                   "sorted Gather needs offsets");
        if (!HasValueLookup()) {
            for (int64_t i = 0; i < count; ++i) {
                out(i, nullptr, false);
            }
            return;
        }
        // Resolve the forward cells first. Keep at most one window of
        // owned values if scattered keys require multiple pin batches.
        constexpr int64_t window =
            std::is_same_v<T, std::string_view> ? 1024 : 16384;
        std::vector<int32_t> positions;
        std::vector<const Block*> locations;
        std::vector<owned_t<T>> buffer;
        for (int64_t base = 0; base < count;) {
            const auto n = std::min(count - base, window);
            positions.resize(n);
            locations.resize(n);
            if (blocks_->forward.size() == 1) {
                auto pin = blocks_->Pin(blocks_->forward.front().id, ctx_);
                for (int64_t i = 0; i < n; ++i) {
                    const auto row = rows[base + i];
                    CheckRow(row);
                    positions[i] = Position(*pin, row);
                }
            } else {
                for (int64_t i = 0; i < n; ++i) {
                    locations[i] = &Forward(rows[base + i]);
                }
                VisitGrouped(locations, [&](size_t i, const Cell& cell) {
                    positions[i] =
                        Position(cell, rows[base + i] - locations[i]->start);
                });
            }
            bool scattered = false;
            const Block* prev = nullptr;
            for (int64_t i = 0; i < n; ++i) {
                const auto* b = positions[i] < 0
                                    ? nullptr
                                    : &Locate(blocks_->keys, positions[i]);
                locations[i] = b;
                if (b) {
                    scattered |= prev && b->id < prev->id;
                    prev = b;
                }
            }
            if (scattered && GatherCached(locations, positions, base, out)) {
                base += n;
                continue;
            }
            if (scattered) {
                buffer.resize(n);
                VisitGrouped(locations, [&](size_t i, const Cell& cell) {
                    buffer[i] = cell.values->ValueAt(positions[i] -
                                                     locations[i]->start);
                });
                for (int64_t i = 0; i < n; ++i) {
                    if (!locations[i]) {
                        out(base + i, nullptr, false);
                    } else {
                        const T value = buffer[i];
                        out(base + i, &value, true);
                    }
                }
            } else {
                VisitRuns(locations, [&](size_t i, const Cell* cell) {
                    if (!cell) {
                        out(base + i, nullptr, false);
                    } else {
                        const T value = cell->values->ValueAt(
                            positions[i] - locations[i]->start);
                        out(base + i, &value, true);
                    }
                });
            }
            base += n;
        }
    }

 private:
    // When a bounded working set is already resident, pin just the
    // requested key cells together. This avoids copying strings solely to
    // restore callback order. PinCells still handles concurrent eviction.
    bool
    GatherCached(
        const std::vector<const Block*>& locations,
        const std::vector<int32_t>& positions,
        int64_t base,
        const std::function<void(int64_t, const T*, bool)>& out) const {
        constexpr size_t max_bytes =
            sort_format::kReadBatchBytes * sort_format::kMaxConcurrentBatches;
        if (blocks_->keys.size() > locations.size()) {
            return false;
        }
        std::vector<uint8_t> seen(blocks_->keys.size());
        std::vector<cachinglayer::uid_t> ids;
        size_t bytes = 0;
        for (const auto* b : locations) {
            if (!b || seen[b->id]) {
                continue;
            }
            bytes += b->bytes;
            if (bytes > max_bytes || !blocks_->slot->IsCached(b->id)) {
                return false;
            }
            seen[b->id] = true;
            ids.push_back(b->id);
        }
        auto pins =
            cachinglayer::SemiInlineGet(blocks_->slot->PinCells(ctx_, ids));
        for (size_t i = 0; i < locations.size(); ++i) {
            if (const auto* b = locations[i]) {
                const auto* cell = pins->get_ith_cell(b->id);
                const T value = cell->values->ValueAt(positions[i] - b->start);
                out(base + i, &value, true);
            } else {
                out(base + i, nullptr, false);
            }
        }
        return true;
    }

    // Build per-cell chains of request positions in linear time. Sparse
    // gathers over large directories avoid a directory-sized scratch array.
    template <typename Visit>
    void
    VisitGrouped(const std::vector<const Block*>& locations,
                 Visit visit) const {
        std::vector<const Block*> unique;
        std::vector<int32_t> next(locations.size());
        auto group = [&](auto& heads) {
            for (size_t i = 0; i < locations.size(); ++i) {
                if (const auto* b = locations[i]) {
                    auto& head = heads[b->id];
                    if (head == 0) {
                        unique.push_back(b);
                    }
                    next[i] = head;
                    head = static_cast<int32_t>(i + 1);
                }
            }
            VisitRuns(unique, [&](size_t j, const Cell* cell) {
                for (auto pos = heads[unique[j]->id]; pos;
                     pos = next[pos - 1]) {
                    visit(pos - 1, *cell);
                }
            });
        };
        const auto cells = blocks_->keys.size() + blocks_->forward.size();
        if (cells <= std::max<size_t>(64, locations.size())) {
            std::vector<int32_t> heads(cells);
            group(heads);
        } else {
            std::unordered_map<size_t, int32_t> heads;
            group(heads);
        }
    }

    // The block maxima locate an insertion point in the global sequence.
    // Missing bounds (e.g. long strings) require probing that dictionary.
    size_t
    Ordinal(const T& key, bool upper) const {
        const auto& keys = blocks_->keys;
        auto before = [upper](const auto& block, const T& value) {
            return upper ? block.bounds->second <= value
                         : block.bounds->second < value;
        };
        auto it = keys.begin();
        if (blocks_->bounded) {
            it = std::lower_bound(it, keys.end(), key, before);
        }
        for (; it != keys.end(); ++it) {
            if (it->bounds) {
                if (before(*it, key)) {
                    continue;
                }
                if (upper ? key < it->bounds->first
                          : key <= it->bounds->first) {
                    return it->start;
                }
            }
            const auto pos =
                blocks_->Pin(it->id, ctx_)->values->Bound(key, upper);
            if (pos < it->count) {
                return it->start + pos;
            }
        }
        return keys.empty() ? 0 : keys.back().start + keys.back().count;
    }

    using Interval = detail::SortedRanges::value_type;
    using Intervals = std::span<const Interval>;

    TargetBitmap
    SelectRange(const T* lo, bool lo_inc, const T* hi, bool hi_inc) const {
        // NaN has no insertion point in the global order.
        if constexpr (std::is_floating_point_v<T>) {
            if ((lo && std::isnan(*lo)) || (hi && std::isnan(*hi))) {
                return TargetBitmap(Count(), false);
            }
        }
        const auto& keys = blocks_->keys;
        if (keys.empty() ||
            (lo && hi && (*hi < *lo || (*lo == *hi && !(lo_inc && hi_inc))))) {
            return TargetBitmap(Count(), false);
        }
        const auto first = lo ? Ordinal(*lo, !lo_inc) : 0;
        const auto end =
            hi ? Ordinal(*hi, hi_inc) : keys.back().start + keys.back().count;
        if (first >= end) {
            return TargetBitmap(Count(), false);
        }
        const Interval range{first, end};
        return SelectIntervals({&range, 1}, true);
    }

    // Ordered, disjoint intervals. A cell shared by several intervals is
    // pinned once per pass, even for sparse membership queries.
    std::vector<const Block*>
    MatchingBlocks(Intervals ranges) const {
        const auto& keys = blocks_->keys;
        std::vector<const Block*> matches;
        for (const auto& [first, end] : ranges) {
            for (size_t i = Locate(keys, first).id;
                 i < keys.size() && keys[i].start < end;
                 ++i) {
                if (matches.empty() || matches.back() != &keys[i]) {
                    matches.push_back(&keys[i]);
                }
            }
        }
        return matches;
    }

    template <typename Visit>
    void
    VisitIntervals(Intervals ranges,
                   const std::vector<const Block*>& matches,
                   Visit visit) const {
        size_t next = 0;
        VisitRuns(matches, [&](size_t i, const Cell* cell) {
            const auto& b = *matches[i];
            const auto limit = b.start + b.count;
            while (next < ranges.size() && ranges[next].first < limit) {
                const auto [first, end] = ranges[next];
                visit(*cell->values,
                      std::max(first, b.start) - b.start,
                      std::min(end, limit) - b.start);
                if (end > limit) {
                    break;
                }
                ++next;
            }
        });
    }

    void
    MarkIntervals(TargetBitmap& result,
                  Intervals ranges,
                  const std::vector<const Block*>& matches,
                  bool set) const {
        VisitIntervals(
            ranges, matches, [&](const auto& values, size_t lo, size_t hi) {
                values.MarkRange(result, lo, hi, set);
            });
    }

    // Permit a cold scan when it fits one read batch or the key blocks
    // covered by the predicate are at least as large as the missing map.
    bool
    ForwardFits(const std::vector<const Block*>& matches) const {
        size_t missing = 0;
        for (const auto& f : blocks_->forward) {
            if (!blocks_->slot->IsCached(f.id)) {
                missing += f.bytes;
            }
        }
        if (missing <= sort_format::kReadBatchBytes) {
            return true;
        }
        size_t key_bytes = 0;
        for (const auto* b : matches) {
            key_bytes += b->bytes;
        }
        return missing <= key_bytes;
    }

    TargetBitmap
    ScanForward(Intervals ranges, bool match) const {
        TargetBitmap result(Count(), false);
        TargetBitmap extra;
        auto scan_block = [&](size_t i, const Cell* cell) {
            const auto& f = blocks_->forward[i];
            auto scan = [&](auto bits, Interval range) {
                bits.template inplace_within_range_val<
                    int32_t,
                    bitset::RangeType::IncExc>(
                    static_cast<int32_t>(range.first),
                    static_cast<int32_t>(range.second),
                    cell->state.idx_to_offsets,
                    f.count);
            };
            auto bits = result.view(f.start, f.count);
            scan(bits, ranges.front());
            for (const auto& range : ranges.subspan(1)) {
                extra.resize(f.count, false);
                scan(extra.view(), range);
                bits |= extra.view();
            }
            if (!match) {
                bits.flip();
                if (f.valid_count != f.count) {
                    bits &= cell->state.valid_bitset->view();
                }
            }
        };
        const auto& forward = blocks_->forward;
        if (forward.size() == 1) {
            scan_block(0, blocks_->Pin(forward.front().id, ctx_).get());
        } else {
            std::vector<const Block*> cells;
            cells.reserve(forward.size());
            for (const auto& block : forward) {
                cells.push_back(&block);
            }
            VisitRuns(cells, scan_block);
        }
        return result;
    }

    bool
    ScanPays(Intervals ranges, const std::vector<const Block*>& matches) const {
        size_t matched = 0;
        for (const auto& [lo, hi] : ranges) {
            matched += hi - lo;
        }

        if constexpr (std::is_same_v<T, std::string_view>) {
            // A string ordinal denotes a whole posting list.
            auto pays = [&](size_t rows) {
                return sorted_reader_detail::StringScanPays(
                    Count(), matched, rows, ranges.size());
            };
            if (pays(0)) {
                return true;
            }
            if (ranges.size() > sorted_reader_detail::kStringScanDivisor) {
                return false;
            }
            size_t rows = 0;
            VisitIntervals(
                ranges, matches, [&](const auto& values, size_t lo, size_t hi) {
                    rows += values.PostingRows(lo, hi);
                });
            return pays(rows);
        } else {
            return sorted_reader_detail::NumericScanPays(
                Count(), matched, ranges.size());
        }
    }

    TargetBitmap
    SelectIntervals(Intervals ranges, bool match) const {
        if (ranges.empty()) {
            return match ? TargetBitmap(Count(), false) : IsNotNull();
        }
        const auto& keys = blocks_->keys;
        const auto total = keys.back().start + keys.back().count;
        if (HasValueLookup() && ranges.size() == 1) {
            const auto [first, end] = ranges.front();
            if (end - first == total) {
                return match ? IsNotNull() : TargetBitmap(Count(), false);
            }
            if constexpr (!std::is_same_v<T, std::string_view>) {
                // For near-total coverage clear only the excluded rows.
                // Avoid reading unrelated cold cells for this shortcut.
                if (total - (end - first) <=
                        static_cast<size_t>(Count()) /
                            sorted_reader_detail::kNumericScanDivisor &&
                    end - first > total / 2) {
                    detail::SortedRanges gaps;
                    detail::AppendSortedRange(gaps, 0, first);
                    detail::AppendSortedRange(gaps, end, total);
                    auto excluded = MatchingBlocks(gaps);
                    if (std::all_of(excluded.begin(),
                                    excluded.end(),
                                    [&](const auto* key) {
                                        return blocks_->slot->IsCached(key->id);
                                    })) {
                        auto result =
                            match ? IsNotNull() : TargetBitmap(Count(), false);
                        MarkIntervals(result, gaps, excluded, !match);
                        return result;
                    }
                }
            }
        }
        auto matches = MatchingBlocks(ranges);
        if (HasValueLookup() && ScanPays(ranges, matches) &&
            ForwardFits(matches)) {
            return ScanForward(ranges, match);
        }
        auto result = match ? TargetBitmap(Count(), false) : IsNotNull();
        MarkIntervals(result, ranges, matches, match);
        return result;
    }

    static const Block&
    Locate(const std::vector<Block>& blocks, size_t pos) {
        if (blocks.empty() ||
            pos >= blocks.back().start + blocks.back().count) {
            ThrowInfo(DataFormatBroken,
                      "sorted ordinal {} outside block directory",
                      pos);
        }
        if (blocks.size() == 1) {
            return blocks.front();
        }
        if (blocks.size() == 2) {
            return blocks[pos >= blocks[1].start];
        }
        return *std::prev(std::upper_bound(
            blocks.begin(), blocks.end(), pos, [](size_t x, const auto& b) {
                return x < b.start;
            }));
    }
    void
    CheckRow(int64_t row) const {
        AssertInfo(row >= 0 && row < Count(),
                   "sorted row {} is outside [0, {})",
                   row,
                   Count());
    }
    const Block&
    Forward(int64_t row) const {
        CheckRow(row);
        return Locate(blocks_->forward, row);
    }
    static int32_t
    Position(const Cell& cell, size_t local) {
        if (!(*cell.state.valid_bitset)[local]) {
            return -1;
        }
        const auto pos = cell.state.idx_to_offsets[local];
        if (pos < 0) {
            ThrowInfo(DataFormatBroken,
                      "negative sorted ordinal for a valid row");
        }
        return pos;
    }

    // Read a bounded set of adjacent or scattered cells and release them
    // before the next window. Empty slots represent NULL gather results.
    template <typename Visit>
    void
    VisitRuns(const std::vector<const Block*>& locations, Visit visit) const {
        if (locations.size() == 1 && locations.front()) {
            visit(0, blocks_->Pin(locations.front()->id, ctx_).get());
            return;
        }
        std::vector<cachinglayer::uid_t> ids;
        for (size_t begin = 0; begin < locations.size();) {
            ids.clear();
            size_t end = begin;
            size_t bytes = 0;
            for (; end < locations.size(); ++end) {
                const auto* b = locations[end];
                if (!b || (!ids.empty() && ids.back() == b->id)) {
                    continue;
                }
                if (!ids.empty() && bytes + b->bytes > blocks_->pin_budget) {
                    break;
                }
                ids.push_back(b->id);
                bytes += b->bytes;
            }
            if (ids.size() < 2) {
                auto pin =
                    ids.empty() ? nullptr : blocks_->Pin(ids.front(), ctx_);
                for (; begin < end; ++begin) {
                    visit(begin, locations[begin] ? pin.get() : nullptr);
                }
            } else {
                auto pins = cachinglayer::SemiInlineGet(
                    blocks_->slot->PinCells(ctx_, ids));
                for (; begin < end; ++begin) {
                    const auto* b = locations[begin];
                    visit(begin, b ? pins->get_ith_cell(b->id) : nullptr);
                }
            }
        }
    }

    TargetBitmap
    Membership(size_t n, const T* keys, bool match) const {
        AssertInfo(!n || keys, "sorted membership needs keys");
        if (n == 0 || blocks_->keys.empty()) {
            return match ? TargetBitmap(Count(), false) : IsNotNull();
        }
        if constexpr (std::is_floating_point_v<T>) {
            if (n == 1 && std::isnan(keys[0])) {
                return match ? TargetBitmap(Count(), false) : IsNotNull();
            }
        }
        if (!HasValueLookup()) {
            // A multivalued row can occur in unrelated cells. Negative
            // membership only clears bits, even for mixed matching rows.
            auto result = match ? TargetBitmap(Count(), false) : IsNotNull();
            VisitKeys(
                [&](const auto& b) {
                    return std::any_of(keys, keys + n, [&](const T& key) {
                        return !(key < b.first || b.second < key);
                    });
                },
                [&](const auto& v) {
                    v.MarkMembership(result, n, keys, match);
                });
            return result;
        }
        const auto queries = detail::SortedQueryKeys(n, keys);
        if (queries.empty()) {
            return match ? TargetBitmap(Count(), false) : IsNotNull();
        }
        std::vector<const Block*> candidates;
        for (const auto& b : blocks_->keys) {
            if (b.bounds) {
                auto it = std::lower_bound(
                    queries.begin(), queries.end(), b.bounds->first);
                if (it == queries.end() || *it > b.bounds->second) {
                    continue;
                }
            }
            candidates.push_back(&b);
        }
        detail::SortedRanges ranges;
        VisitRuns(candidates, [&](size_t i, const Cell* cell) {
            const auto& b = *candidates[i];
            auto lo = queries.begin();
            auto hi = queries.end();
            if (b.bounds) {
                lo = std::lower_bound(lo, hi, b.bounds->first);
                hi = std::upper_bound(lo, hi, b.bounds->second);
            }
            cell->values->AppendMatches(
                std::ranges::subrange(lo, hi), b.start, ranges);
        });
        return SelectIntervals(ranges, match);
    }

    template <typename Select, typename Query>
    void
    VisitKeys(Select select, Query query) const {
        std::vector<const Block*> matches;
        for (const auto& b : blocks_->keys) {
            if (!b.bounds || select(*b.bounds)) {
                matches.push_back(&b);
            }
        }
        VisitRuns(matches,
                  [&](size_t, const Cell* cell) { query(*cell->values); });
    }

    std::shared_ptr<const Directory> blocks_;
    IndexMetadata metadata_;
    OpContext* ctx_;
};

template <typename T>
class BlockedSortedIndex final : public IIndex {
 public:
    BlockedSortedIndex(std::shared_ptr<const SortedBlockDirectory<T>> blocks,
                       IndexMetadata metadata)
        : blocks_(std::move(blocks)), metadata_(metadata) {
    }
    IndexMetadata
    Metadata() const override {
        return metadata_;
    }
    IIndexReaderBasePtr
    CreateReader(OpContext* ctx) const override {
        return std::make_unique<BlockedSortedReader<T>>(
            blocks_, metadata_, ctx);
    }
    void
    CancelWarmup() const override {
        blocks_->slot->CancelWarmup();
    }

 private:
    std::shared_ptr<const SortedBlockDirectory<T>> blocks_;
    IndexMetadata metadata_;
};

}  // namespace milvus::index
