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
#include <memory>
#include <memory_resource>
#include <vector>

#include "common/CustomBitset.h"
#include "index/contracts/build/ScalarBuildInput.h"

namespace milvus::index {

class GrowingScalarSource;
class IGrowingIndex;

struct SortedArrayOptions {
    size_t rebuild_rows{10000};
    int64_t segment_id{-1};
    int64_t field_id{-1};
};

std::unique_ptr<IGrowingIndex>
CreateSortedArrayGrowingIndex(std::shared_ptr<const GrowingScalarSource> source,
                              SortedArrayOptions options = {});

// Immutable INT64 query kernel for the SortedArray growing backend.
// Input is borrowed during construction only. Queries return original-row
// bitmaps, including NULL rows in the domain but excluding them from ordinary
// predicates. CustomBitset is the underlying type of TargetBitmap.
// The growing reader combines this immutable prefix with a borrowed raw tail.
class SortedArraySnapshot {
 public:
    explicit SortedArraySnapshot(
        const ScalarBuildInput<int64_t>& input,
        std::shared_ptr<std::pmr::memory_resource> memory = {});

    SortedArraySnapshot(const GrowingScalarSource& source,
                        size_t row_end,
                        ValidityView validity,
                        std::shared_ptr<std::pmr::memory_resource> memory);

    static constexpr size_t kAllRows = std::numeric_limits<size_t>::max();

    size_t
    Count() const {
        return rows_;
    }

    // Owned object + vector capacities; excludes allocator headers and RSS.
    size_t
    MemoryUsage() const;

    static size_t
    EntryBytes();

    CustomBitset
    In(size_t n, const int64_t* values, size_t row_end = kAllRows) const;

    CustomBitset
    NotIn(size_t n, const int64_t* values, size_t row_end = kAllRows) const;

    CustomBitset
    Range(int64_t value,
          bitset::CompareOpType op,
          size_t row_end = kAllRows) const;

    CustomBitset
    Range(int64_t lo,
          bool lo_inc,
          int64_t hi,
          bool hi_inc,
          size_t row_end = kAllRows) const;

    CustomBitset
    IsNull(size_t row_end = kAllRows) const;

    CustomBitset
    IsNotNull(size_t row_end = kAllRows) const;

 private:
    struct Entry {
        int64_t a_;
        uint32_t idx_;
    };
    using Iterator = std::pmr::vector<Entry>::const_iterator;

    void
    AppendValues(std::span<const int64_t> values,
                 ValidityView validity,
                 size_t row_begin);

    void
    Sort();

    Iterator
    LowerBound(int64_t value) const;

    Iterator
    UpperBound(int64_t value) const;

    CustomBitset
    Interval(Iterator first, Iterator last, size_t row_end) const;

    // The resource must outlive both vector deallocations, including old pins.
    std::shared_ptr<std::pmr::memory_resource> memory_;
    size_t rows_{0};
    std::pmr::vector<Entry> entries_;
    std::pmr::vector<uint64_t> validity_;
};

}  // namespace milvus::index
