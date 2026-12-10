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

#include "index/scalar/sort/SortedIndexFormat.h"
#include "index/scalar/sort/SortedIndexReader.h"

namespace milvus::index {

// The index owns one child per row block. Borrow a child reader only for the
// operation that needs it, so broad scans can release pins between blocks.
template <typename T>
struct SortedRowBlock {
    std::shared_ptr<SortedIndex<T>> index;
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
        TargetBitmap result;
        result.reserve(Count());
        for (const auto& block : *blocks_) {
            AppendValidity(result, block);
        }
        return result;
    }
    TargetBitmap
    PatternMatchImpl(std::string_view value, PatternOp op) const {
        return All([&](const auto& r) { return r.PatternMatch(value, op); });
    }
    std::optional<owned_t<T>>
    Lookup(int64_t row) const override {
        if (!metadata_.caps.value_lookup) {
            return std::nullopt;
        }
        const auto id = BlockFor(row);
        auto reader = (*blocks_)[id].index->CreateReader(ctx_);
        return static_cast<const SortedIndexReader<T>&>(*reader).Lookup(
            row % sort_format::kRowsPerBlock);
    }
    void
    Gather(const int64_t* rows,
           int64_t count,
           const std::function<void(int64_t, const T*, bool)>& out)
        const override {
        AssertInfo(count >= 0 && (!count || rows),
                   "sorted Gather needs offsets");
        if (!metadata_.caps.value_lookup) {
            for (int64_t i = 0; i < count; ++i) {
                out(i, nullptr, false);
            }
            return;
        }
        // Preserve callback order and the synchronous lifetime of string views.
        std::vector<int64_t> local;
        for (int64_t i = 0; i < count;) {
            const auto id = BlockFor(rows[i]);
            const int64_t start = id * sort_format::kRowsPerBlock;
            const int64_t end = start + *(*blocks_)[id].index->Metadata().count;
            const auto begin = i;
            local.clear();
            do {
                local.push_back(rows[i++] - start);
            } while (i < count && rows[i] >= start && rows[i] < end);
            auto reader = (*blocks_)[id].index->CreateReader(ctx_);
            static_cast<const SortedIndexReader<T>&>(*reader).Gather(
                local.data(),
                local.size(),
                [&](int64_t j, const T* v, bool valid) {
                    out(begin + j, v, valid);
                });
        }
    }

 private:
    void
    AppendValidity(TargetBitmap& result, const SortedRowBlock<T>& block) const {
        const auto count = static_cast<size_t>(*block.index->Metadata().count);
        if (block.valid_count == 0 || block.valid_count == count) {
            result.resize(result.size() + count, block.valid_count != 0);
        } else {
            auto reader = block.index->CreateReader(ctx_);
            result.append(
                static_cast<const SortedIndexReader<T>&>(*reader).IsNotNull());
        }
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
        return static_cast<size_t>(row) / sort_format::kRowsPerBlock;
    }
    template <typename Select, typename Query>
    TargetBitmap
    Filter(Select select, Query query, bool valid_on_skip = false) const {
        TargetBitmap result;
        result.reserve(Count());
        for (const auto& block : *blocks_) {
            if (block.valid_count == 0 ||
                (block.bounds && !select(*block.bounds))) {
                if (valid_on_skip) {
                    AppendValidity(result, block);
                } else {
                    result.resize(
                        result.size() + *block.index->Metadata().count, false);
                }
            } else {
                auto reader = block.index->CreateReader(ctx_);
                result.append(
                    query(static_cast<const SortedIndexReader<T>&>(*reader)));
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
};

template <typename T>
class BlockedSortedIndex final : public IIndex {
 public:
    using Blocks = typename BlockedSortedReader<T>::Blocks;
    BlockedSortedIndex(Blocks blocks, IndexMetadata metadata)
        : blocks_(std::make_shared<const Blocks>(std::move(blocks))),
          metadata_(metadata) {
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
        blocks_->front().index->CancelWarmup();
    }

 private:
    std::shared_ptr<const Blocks> blocks_;
    IndexMetadata metadata_;
};

}  // namespace milvus::index
