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
#include <limits>
#include <tuple>

#include "common/EasyAssert.h"
#include "index/scalar/sort/SortedMembership.h"
#include "index/growing/GrowingScalarSource.h"

namespace milvus::index {

SortedArraySnapshot::SortedArraySnapshot(
    const ScalarBuildInput<int64_t>& input,
    std::shared_ptr<std::pmr::memory_resource> memory)
    : memory_(std::move(memory)),
      entries_(memory_ ? memory_.get() : std::pmr::get_default_resource()),
      validity_(entries_.get_allocator().resource()) {
    size_t valid_count = 0;
    for (const auto& batch : input.batches) {
        AssertInfo(
            batch.values.size() <= std::numeric_limits<uint32_t>::max() - rows_,
            "sorted array exceeds the uint32 row domain");
        rows_ += batch.values.size();
        if (!batch.validity) {
            valid_count += batch.values.size();
        } else {
            for (size_t i = 0; i < batch.values.size(); ++i) {
                valid_count += batch.validity[i];
            }
        }
    }
    entries_.reserve(valid_count);
    if (valid_count != rows_)
        validity_.resize((rows_ + 63) / 64, 0);
    size_t row = 0;
    for (const auto& batch : input.batches) {
        AppendValues(batch.values, batch.validity, row);
        row += batch.values.size();
    }
    Sort();
}

SortedArraySnapshot::SortedArraySnapshot(
    const GrowingScalarSource& source,
    size_t row_end,
    ValidityView validity,
    std::shared_ptr<std::pmr::memory_resource> memory)
    : memory_(std::move(memory)),
      rows_(row_end),
      entries_(memory_ ? memory_.get() : std::pmr::get_default_resource()),
      validity_(entries_.get_allocator().resource()) {
    AssertInfo(rows_ <= std::numeric_limits<uint32_t>::max(),
               "sorted array exceeds the uint32 row domain");
    size_t valid_count = rows_;
    if (validity) {
        valid_count = 0;
        for (size_t row = 0; row < rows_; ++row) valid_count += validity[row];
    }
    entries_.reserve(valid_count);
    if (valid_count != rows_)
        validity_.resize((rows_ + 63) / 64, 0);
    source.VisitRange(
        0, rows_, [&](int64_t begin, std::span<const int64_t> values) {
            AppendValues(values,
                         validity ? validity.Subview(begin) : ValidityView{},
                         begin);
        });
    Sort();
}

void
SortedArraySnapshot::AppendValues(std::span<const int64_t> values,
                                  ValidityView validity,
                                  size_t row_begin) {
    for (size_t i = 0; i < values.size(); ++i) {
        const auto row = row_begin + i;
        if (!validity || validity[i]) {
            entries_.push_back({values[i], static_cast<uint32_t>(row)});
            if (!validity_.empty())
                validity_[row / 64] |= uint64_t{1} << (row % 64);
        }
    }
}

void
SortedArraySnapshot::Sort() {
    std::sort(
        entries_.begin(), entries_.end(), [](const Entry& a, const Entry& b) {
            return std::tie(a.a_, a.idx_) < std::tie(b.a_, b.idx_);
        });
}

size_t
SortedArraySnapshot::MemoryUsage() const {
    return sizeof(*this) + entries_.capacity() * sizeof(Entry) +
           validity_.capacity() * sizeof(uint64_t);
}

size_t
SortedArraySnapshot::EntryBytes() {
    return sizeof(Entry);
}

CustomBitset
SortedArraySnapshot::IsNotNull(size_t row_end) const {
    row_end = std::min(rows_, row_end);
    CustomBitset result(row_end, validity_.empty());
    if (!validity_.empty())
        std::copy_n(validity_.begin(), (row_end + 63) / 64, result.data());
    return result;
}

CustomBitset
SortedArraySnapshot::IsNull(size_t row_end) const {
    auto result = IsNotNull(row_end);
    result.flip();
    return result;
}

CustomBitset
SortedArraySnapshot::In(size_t n, const int64_t* values, size_t row_end) const {
    row_end = std::min(rows_, row_end);
    AssertInfo(n == 0 || values != nullptr,
               "sorted membership has null values");
    CustomBitset result(row_end, false);
    detail::VisitSortedMatches(
        entries_.begin(), entries_.end(), n, values, [&](uint32_t row) {
            if (row < row_end)
                result.set(row);
        });
    return result;
}

CustomBitset
SortedArraySnapshot::NotIn(size_t n,
                           const int64_t* values,
                           size_t row_end) const {
    row_end = std::min(rows_, row_end);
    AssertInfo(n == 0 || values != nullptr,
               "sorted membership has null values");
    auto result = IsNotNull(row_end);
    detail::VisitSortedMatches(
        entries_.begin(), entries_.end(), n, values, [&](uint32_t row) {
            if (row < row_end)
                result.reset(row);
        });
    return result;
}

SortedArraySnapshot::Iterator
SortedArraySnapshot::LowerBound(int64_t value) const {
    return std::lower_bound(
        entries_.begin(), entries_.end(), value, [](const Entry& e, int64_t v) {
            return e.a_ < v;
        });
}

SortedArraySnapshot::Iterator
SortedArraySnapshot::UpperBound(int64_t value) const {
    return std::upper_bound(
        entries_.begin(), entries_.end(), value, [](int64_t v, const Entry& e) {
            return v < e.a_;
        });
}

CustomBitset
SortedArraySnapshot::Interval(Iterator first,
                              Iterator last,
                              size_t row_end) const {
    row_end = std::min(rows_, row_end);
    // Random-access distances are constant time: no counting scan. Compare
    // non-NULL entries on both sides so NULL-heavy fields remain correct.
    if (static_cast<size_t>(last - first) > entries_.size() / 2) {
        auto result = IsNotNull(row_end);
        for (auto it = entries_.begin(); it != first; ++it)
            if (it->idx_ < row_end)
                result.reset(it->idx_);
        for (auto it = last; it != entries_.end(); ++it)
            if (it->idx_ < row_end)
                result.reset(it->idx_);
        return result;
    }
    CustomBitset result(row_end, false);
    for (auto it = first; it != last; ++it)
        if (it->idx_ < row_end)
            result.set(it->idx_);
    return result;
}

CustomBitset
SortedArraySnapshot::Range(int64_t value,
                           bitset::CompareOpType op,
                           size_t row_end) const {
    switch (op) {
        case bitset::CompareOpType::EQ:
            return Interval(LowerBound(value), UpperBound(value), row_end);
        case bitset::CompareOpType::NE:
            return NotIn(1, &value, row_end);
        case bitset::CompareOpType::LT:
            return Interval(entries_.begin(), LowerBound(value), row_end);
        case bitset::CompareOpType::LE:
            return Interval(entries_.begin(), UpperBound(value), row_end);
        case bitset::CompareOpType::GT:
            return Interval(UpperBound(value), entries_.end(), row_end);
        case bitset::CompareOpType::GE:
            return Interval(LowerBound(value), entries_.end(), row_end);
    }
    ThrowInfo(UnexpectedError, "invalid sorted array comparison operator");
}

CustomBitset
SortedArraySnapshot::Range(
    int64_t lo, bool lo_inc, int64_t hi, bool hi_inc, size_t row_end) const {
    row_end = std::min(rows_, row_end);
    if (lo > hi || (lo == hi && (!lo_inc || !hi_inc))) {
        return CustomBitset(row_end, false);
    }
    return Interval(lo_inc ? LowerBound(lo) : UpperBound(lo),
                    hi_inc ? UpperBound(hi) : LowerBound(hi),
                    row_end);
}

}  // namespace milvus::index
