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
#include "index/scalar/sort/SortedIndexFormat.h"
#include "index/scalar/sort/SortedIndexReader.h"

namespace milvus::index {

// The index owns one child per row block. Borrow a child reader only for the
// operation that needs it, so broad scans can release pins between blocks.
template <typename T>
struct SortedRowBlock {
    std::shared_ptr<SortedIndex<T>> index;
    int64_t start;
    size_t count;
    size_t bytes;
    size_t valid_count;
    std::optional<std::pair<owned_t<T>, owned_t<T>>> bounds;
};

template <typename T>
class BlockedSortedReader final
    : public IIndexReaderBase,
      public IScalarPredicateReader<T>,
      public IScalarValueReader<T>,
      public INullReader,
      public PatternMatchReaderAdapter<BlockedSortedReader<T>, T> {
 public:
    using Blocks = std::vector<SortedRowBlock<T>>;
    BlockedSortedReader(std::shared_ptr<const Blocks> blocks,
                        IndexMetadata metadata,
                        OpContext* ctx,
                        size_t pin_budget)
        : blocks_(std::move(blocks)),
          metadata_(metadata),
          ctx_(ctx),
          pin_budget_(pin_budget) {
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

    TargetBitmap
    In(size_t n, const T* keys) const override {
        return Membership(n, keys, false);
    }
    TargetBitmap
    NotIn(size_t n, const T* keys) const override {
        return Membership(n, keys, true);
    }
    TargetBitmap
    Range(const T& value, CompareOp op) const override {
        if (op == CompareOp::NotEqual) {
            return NotIn(1, &value);
        }
        return Filter(
            [&](const auto& b) {
                switch (op) {
                    case CompareOp::LessThan:
                        return !(b.first >= value);
                    case CompareOp::LessEqual:
                        return !(b.first > value);
                    case CompareOp::GreaterThan:
                        return !(b.second <= value);
                    case CompareOp::GreaterEqual:
                        return !(b.second < value);
                    default:
                        return !(value < b.first || b.second < value);
                }
            },
            [&](const auto& r) { return r.Range(value, op); });
    }
    TargetBitmap
    Range(const T& lo, bool lo_inc, const T& hi, bool hi_inc) const override {
        return Filter(
            [&](const auto& b) {
                return !(b.second < lo || hi < b.first ||
                         (!lo_inc && b.second == lo) ||
                         (!hi_inc && b.first == hi));
            },
            [&](const auto& r) { return r.Range(lo, lo_inc, hi, hi_inc); });
    }
    TargetBitmap
    IsNull() const override {
        auto result = IsNotNull();
        result.flip();
        return result;
    }
    TargetBitmap
    IsNotNull() const override {
        return Scan([](const auto&) { return false; },
                    [](const auto& reader) { return reader.IsNotNull(); },
                    true);
    }
    TargetBitmap
    PatternMatchImpl(std::string_view value, PatternOp op) const {
        return All([&](const auto& r) { return r.PatternMatch(value, op); });
    }
    bool
    HasValueLookup() const override {
        // All blocks use the same parsed coordinate domain. Unlike lazy
        // fallback indexes, loading a cell cannot change reverse lookup.
        return metadata_.caps.value_lookup;
    }
    std::optional<owned_t<T>>
    Lookup(int64_t row) const override {
        if (!HasValueLookup()) {
            return std::nullopt;
        }
        const auto id = BlockFor(row);
        auto reader = (*blocks_)[id].index->CreateReader(ctx_);
        return static_cast<const SortedIndexReader<T>&>(*reader).Lookup(
            row - (*blocks_)[id].start);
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
        if (count == 0) {
            return;
        }
        if (blocks_->size() == 1) {
            // Global and local offsets coincide. Let the child validate the
            // offsets and pin its storage once for the entire gather.
            auto reader = blocks_->front().index->CreateReader(ctx_);
            static_cast<const SortedIndexReader<T>&>(*reader).Gather(
                rows, count, out);
            return;
        }
        // Preserve callback order and the synchronous lifetime of string views.
        // Batch whole runs in input order so callbacks retain their ordering
        // and string views stay pinned for the entire callback.
        struct Run {
            size_t id;
            int64_t begin;
            int64_t end;
        };
        std::vector<Run> runs;
        std::vector<int64_t> local;
        std::vector<cachinglayer::uid_t> ids;
        for (int64_t i = 0; i < count;) {
            size_t bytes = 0;
            runs.clear();
            ids.clear();
            while (i < count) {
                const auto id = BlockFor(rows[i]);
                const auto& block = (*blocks_)[id];
                if (!ids.empty() && bytes + block.bytes > pin_budget_) {
                    break;
                }
                bytes += block.bytes;
                ids.push_back(id);
                const auto begin = i;
                const auto end =
                    block.start + static_cast<int64_t>(block.count);
                do {
                    ++i;
                } while (i < count && rows[i] >= block.start && rows[i] < end);
                runs.push_back({id, begin, i});
            }
            auto pins = PinBatch(ids);
            for (const auto& run : runs) {
                local.clear();
                for (auto j = run.begin; j < run.end; ++j) {
                    local.push_back(rows[j] - (*blocks_)[run.id].start);
                }
                auto reader = ReaderFor(run.id, pins);
                static_cast<const SortedIndexReader<T>&>(*reader).Gather(
                    local.data(),
                    local.size(),
                    [&](int64_t j, const T* v, bool valid) {
                        out(run.begin + j, v, valid);
                    });
            }
        }
    }

 private:
    using Pins =
        std::shared_ptr<cachinglayer::CellAccessor<SortedIndexStorage<T>>>;

    Pins
    PinBatch(const std::vector<cachinglayer::uid_t>& ids) const {
        if (ids.size() < 2) {
            return {};
        }
        const auto& cached = std::get<typename SortedIndex<T>::CachedStorage>(
            blocks_->front().index->storage_);
        return cachinglayer::SemiInlineGet(cached.slot->PinCells(ctx_, ids));
    }

    IIndexReaderBasePtr
    ReaderFor(size_t id, const Pins& pins) const {
        if (!pins) {
            return (*blocks_)[id].index->CreateReader(ctx_);
        }
        std::shared_ptr<const SortedIndexStorage<T>> storage(
            pins, pins->get_ith_cell(id));
        return std::make_shared<SortedIndex<T>>(std::move(storage))
            ->CreateReader(ctx_);
    }

    TargetBitmap
    Membership(size_t n, const T* keys, bool negate) const {
        AssertInfo(!n || keys, "sorted membership needs keys");
        if (n == 0) {
            return negate ? IsNotNull() : TargetBitmap(Count(), false);
        }
        return Filter(
            [&](const auto& b) {
                for (size_t i = 0; i < n; ++i) {
                    if (!(keys[i] < b.first || b.second < keys[i])) {
                        return true;
                    }
                }
                return false;
            },
            [&](const auto& r) {
                return negate ? r.NotIn(n, keys) : r.In(n, keys);
            },
            negate);
    }
    size_t
    BlockFor(int64_t row) const {
        AssertInfo(row >= 0 && row < Count(),
                   "sorted row {} is outside [0, {})",
                   row,
                   Count());
        const auto next =
            std::upper_bound(blocks_->begin(),
                             blocks_->end(),
                             row,
                             [](int64_t coordinate, const auto& block) {
                                 return coordinate < block.start;
                             });
        return static_cast<size_t>(next - blocks_->begin() - 1);
    }
    template <typename Select, typename Query>
    TargetBitmap
    Filter(Select select, Query query, bool valid_on_skip = false) const {
        return Scan(
            [&](const auto& block) {
                return block.valid_count &&
                       (!block.bounds || select(*block.bounds));
            },
            query,
            valid_on_skip);
    }

    template <typename Select, typename Query>
    TargetBitmap
    Scan(Select select, Query query, bool valid_on_skip) const {
        TargetBitmap result;
        result.reserve(Count());
        std::vector<cachinglayer::uid_t> ids;
        std::vector<bool> matches;
        for (size_t first = 0; first < blocks_->size();) {
            ids.clear();
            matches.clear();
            size_t bytes = 0;
            for (size_t id = first; id < blocks_->size(); ++id) {
                const auto& block = (*blocks_)[id];
                const bool selected = select(block);
                const bool mixed =
                    block.valid_count && block.valid_count != block.count;
                if (selected || (valid_on_skip && mixed)) {
                    if (!ids.empty() && bytes + block.bytes > pin_budget_) {
                        break;
                    }
                    ids.push_back(id);
                    bytes += block.bytes;
                }
                matches.push_back(selected);
            }
            auto pins = PinBatch(ids);
            for (bool selected : matches) {
                const auto id = first++;
                const auto& block = (*blocks_)[id];
                if (!selected && (!valid_on_skip || !block.valid_count ||
                                  block.valid_count == block.count)) {
                    result.resize(result.size() + block.count,
                                  valid_on_skip && block.valid_count);
                    continue;
                }
                auto reader = ReaderFor(id, pins);
                const auto& child =
                    static_cast<const SortedIndexReader<T>&>(*reader);
                result.append(selected ? query(child) : child.IsNotNull());
            }
        }
        return result;
    }
    template <typename Query>
    TargetBitmap
    All(Query query) const {
        return Filter([](const auto&) { return true; }, query);
    }

    std::shared_ptr<const Blocks> blocks_;
    IndexMetadata metadata_;
    OpContext* ctx_;
    size_t pin_budget_;
};

template <typename T>
class BlockedSortedIndex final : public IIndex {
 public:
    using Blocks = typename BlockedSortedReader<T>::Blocks;
    BlockedSortedIndex(Blocks blocks, IndexMetadata metadata, bool async)
        : blocks_(std::make_shared<const Blocks>(std::move(blocks))),
          metadata_(metadata),
          pin_budget_(sort_format::kReadBatchBytes *
                      (async ? sort_format::kMaxConcurrentBatches : 1)) {
    }
    IndexMetadata
    Metadata() const override {
        return metadata_;
    }
    IIndexReaderBasePtr
    CreateReader(OpContext* ctx) const override {
        return std::make_unique<BlockedSortedReader<T>>(
            blocks_, metadata_, ctx, pin_budget_);
    }
    void
    CancelWarmup() const override {
        blocks_->front().index->CancelWarmup();
    }

 private:
    std::shared_ptr<const Blocks> blocks_;
    IndexMetadata metadata_;
    size_t pin_budget_;
};

}  // namespace milvus::index
