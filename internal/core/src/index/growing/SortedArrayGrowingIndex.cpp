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

#include "index/growing/SortedArrayGrowingIndex.h"

#include <algorithm>
#include <array>
#include <limits>
#include <tuple>

#include "common/EasyAssert.h"
#include "index/scalar/sort/SortedMembership.h"
#include "index/growing/GrowingScalarSource.h"

namespace milvus::index {

SortedStringArraySnapshot::SortedStringArraySnapshot(
    std::shared_ptr<const GrowingStringSource::View> source,
    size_t row_end,
    ValidityView validity,
    std::shared_ptr<std::pmr::memory_resource> memory,
    const SortedStringArraySnapshot* previous)
    : memory_(std::move(memory)),
      source_(std::move(source)),
      rows_(row_end),
      entries_(memory_ ? memory_.get() : std::pmr::get_default_resource()),
      validity_(entries_.get_allocator().resource()) {
    AssertInfo(source_ && rows_ <= std::numeric_limits<uint32_t>::max(),
               "invalid sorted string source or row domain");
    const auto begin = previous ? previous->Count() : 0;
    AssertInfo(begin <= rows_, "sorted string rebuild must extend its prefix");
    const bool nullable = validity || source_->IsNullable() ||
                          (previous && !previous->validity_.empty());
    if (nullable) {
        validity_.resize((rows_ + 63) / 64, ~uint64_t{0});
        if (previous && !previous->validity_.empty())
            std::copy(previous->validity_.begin(),
                      previous->validity_.end(),
                      validity_.begin());
        std::array<bool, 4096> batch;
        for (size_t row = begin; row < rows_;) {
            const auto n = std::min(batch.size(), rows_ - row);
            if (!validity)
                source_->CopyValidity(row, n, batch.data());
            for (size_t i = 0; i < n; ++i) {
                const auto offset = row + i;
                const auto mask = uint64_t{1} << (offset % 64);
                if (validity ? validity[offset] : batch[i])
                    validity_[offset / 64] |= mask;
                else
                    validity_[offset / 64] &= ~mask;
            }
            row += n;
        }
    }
    auto is_valid = [&](size_t row) {
        return validity_.empty() ||
               (validity_[row / 64] & (uint64_t{1} << (row % 64))) != 0;
    };
    size_t non_null = 0;
    for (size_t row = begin; row < rows_; ++row) non_null += is_valid(row);
    std::pmr::vector<Entry> tail(entries_.get_allocator().resource());
    auto& added = previous ? tail : entries_;
    added.reserve(non_null);
    source_->VisitRange(begin, rows_, [&](int64_t start, auto values) {
        for (size_t i = 0; i < values.size(); ++i) {
            const auto row = start + i;
            if (is_valid(row)) {
                AssertInfo(
                    values[i].size() <= std::numeric_limits<uint32_t>::max(),
                    "sorted string length exceeds uint32 domain");
                added.push_back({values[i].data(),
                                 static_cast<uint32_t>(values[i].size()),
                                 static_cast<uint32_t>(row)});
            }
        }
    });
    auto less = [](const Entry& a, const Entry& b) {
        return std::tuple(a.Value(), a.offset) <
               std::tuple(b.Value(), b.offset);
    };
    std::sort(added.begin(), added.end(), less);
    if (previous) {
        entries_.reserve(previous->entries_.size() + tail.size());
        std::merge(previous->entries_.begin(),
                   previous->entries_.end(),
                   tail.begin(),
                   tail.end(),
                   std::back_inserter(entries_),
                   less);
    }
}

size_t
SortedStringArraySnapshot::MemoryUsage() const {
    return sizeof(*this) + entries_.capacity() * sizeof(Entry) +
           validity_.capacity() * sizeof(uint64_t);
}

size_t
SortedStringArraySnapshot::KeyCount() const {
    return entries_.size();
}

std::string_view
SortedStringArraySnapshot::Value(size_t index) const {
    return entries_[index].Value();
}

size_t
SortedStringArraySnapshot::Bound(std::string_view value, bool upper) const {
    size_t first = 0, last = KeyCount();
    while (first < last) {
        const auto middle = first + (last - first) / 2;
        if (upper ? Value(middle) <= value : Value(middle) < value)
            first = middle + 1;
        else
            last = middle;
    }
    return first;
}

template <bool Set>
void
SortedStringArraySnapshot::Emit(size_t begin,
                                size_t end,
                                CustomBitset& result) const {
    auto emit = [&](uint32_t offset) {
        if (offset < result.size()) {
            if constexpr (Set)
                result.set(offset);
            else
                result.reset(offset);
        }
    };
    for (auto i = begin; i < end; ++i) emit(entries_[i].offset);
}

CustomBitset
SortedStringArraySnapshot::IsNotNull(size_t row_end) const {
    row_end = std::min(rows_, row_end);
    CustomBitset result(row_end, validity_.empty());
    if (!validity_.empty())
        std::copy_n(validity_.begin(), (row_end + 63) / 64, result.data());
    return result;
}

CustomBitset
SortedStringArraySnapshot::IsNull(size_t row_end) const {
    auto result = IsNotNull(row_end);
    result.flip();
    return result;
}

CustomBitset
SortedStringArraySnapshot::Interval(size_t first,
                                    size_t last,
                                    size_t row_end) const {
    row_end = std::min(rows_, row_end);
    const auto begin = first, end = last;
    const auto non_null = entries_.size();
    if (end - begin > non_null / 2) {
        auto result = IsNotNull(row_end);
        Emit<false>(0, begin, result);
        Emit<false>(end, non_null, result);
        return result;
    }
    CustomBitset result(row_end, false);
    Emit<true>(begin, end, result);
    return result;
}

CustomBitset
SortedStringArraySnapshot::In(size_t n,
                              const std::string_view* values,
                              size_t row_end) const {
    AssertInfo(n == 0 || values, "sorted string membership has null terms");
    CustomBitset result(std::min(rows_, row_end), false);
    detail::VisitSortedStringMatches(
        KeyCount(),
        n,
        values,
        [&](size_t key) { return Value(key); },
        [&](size_t key) { Emit<true>(key, key + 1, result); });
    return result;
}

CustomBitset
SortedStringArraySnapshot::NotIn(size_t n,
                                 const std::string_view* values,
                                 size_t row_end) const {
    auto result = In(n, values, row_end);
    result.flip();
    if (!validity_.empty())
        result &= IsNotNull(row_end);
    return result;
}

CustomBitset
SortedStringArraySnapshot::Range(std::string_view value,
                                 bitset::CompareOpType op,
                                 size_t row_end) const {
    switch (op) {
        case bitset::CompareOpType::EQ:
            return Interval(Bound(value, false), Bound(value, true), row_end);
        case bitset::CompareOpType::NE:
            return NotIn(1, &value, row_end);
        case bitset::CompareOpType::LT:
            return Interval(0, Bound(value, false), row_end);
        case bitset::CompareOpType::LE:
            return Interval(0, Bound(value, true), row_end);
        case bitset::CompareOpType::GT:
            return Interval(Bound(value, true), KeyCount(), row_end);
        case bitset::CompareOpType::GE:
            return Interval(Bound(value, false), KeyCount(), row_end);
    }
    ThrowInfo(UnexpectedError, "invalid sorted string comparison");
}

CustomBitset
SortedStringArraySnapshot::Range(std::string_view lo,
                                 bool lo_inc,
                                 std::string_view hi,
                                 bool hi_inc,
                                 size_t row_end) const {
    if (lo > hi || (lo == hi && (!lo_inc || !hi_inc)))
        return CustomBitset(std::min(rows_, row_end), false);
    return Interval(Bound(lo, !lo_inc), Bound(hi, hi_inc), row_end);
}

CustomBitset
SortedStringArraySnapshot::Prefix(std::string_view prefix,
                                  size_t row_end) const {
    const auto [first, last] = detail::SortedStringPrefixRange(
        KeyCount(), prefix, [&](std::string_view value) {
            return Bound(value, false);
        });
    return Interval(first, last, row_end);
}

}  // namespace milvus::index
