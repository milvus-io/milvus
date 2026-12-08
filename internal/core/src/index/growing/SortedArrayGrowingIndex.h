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
#include <string_view>
#include <vector>

#include "common/CustomBitset.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/growing/GrowingScalarSource.h"

namespace folly {
class Executor;
}

namespace milvus::index {

class IGrowingIndex;

inline constexpr size_t kMinSortedArrayStringRows = 100000;
inline constexpr size_t kDefaultSortedArrayStringRebuildRows = 50000;

struct SortedArrayOptions {
    size_t rebuild_rows{kDefaultSortedArrayStringRebuildRows};
    int64_t segment_id{-1};
    int64_t field_id{-1};
    // Optional executor override; must outlive submitted work. Default: LOW pool.
    folly::Executor* build_executor{nullptr};
};

std::unique_ptr<IGrowingIndex>
CreateSortedArrayGrowingIndex(std::shared_ptr<const GrowingStringSource> source,
                              SortedArrayOptions options = {});

// Immutable VARCHAR entries borrow raw character payload through source_.
// One contiguous (string view, row offset) array represents the sorted prefix.
class SortedStringArraySnapshot {
 public:
    static constexpr size_t kAllRows = std::numeric_limits<size_t>::max();

    SortedStringArraySnapshot(
        std::shared_ptr<const GrowingStringSource::View> source,
        size_t row_end,
        ValidityView validity,
        std::shared_ptr<std::pmr::memory_resource> memory = {},
        const SortedStringArraySnapshot* previous = nullptr);

    size_t
    Count() const {
        return rows_;
    }
    size_t
    MemoryUsage() const;

    CustomBitset
    In(size_t n,
       const std::string_view* values,
       size_t row_end = kAllRows) const;
    CustomBitset
    NotIn(size_t n,
          const std::string_view* values,
          size_t row_end = kAllRows) const;
    CustomBitset
    Range(std::string_view value,
          bitset::CompareOpType op,
          size_t row_end = kAllRows) const;
    CustomBitset
    Range(std::string_view lo,
          bool lo_inc,
          std::string_view hi,
          bool hi_inc,
          size_t row_end = kAllRows) const;
    CustomBitset
    Prefix(std::string_view prefix, size_t row_end = kAllRows) const;
    CustomBitset
    IsNull(size_t row_end = kAllRows) const;
    CustomBitset
    IsNotNull(size_t row_end = kAllRows) const;

 private:
    struct Entry {
        const char* data;
        uint32_t length;
        uint32_t offset;

        std::string_view
        Value() const {
            return {data, length};
        }
    };
    static_assert(sizeof(Entry) == 16);
    size_t
    KeyCount() const;
    std::string_view
    Value(size_t index) const;
    size_t
    Bound(std::string_view value, bool upper) const;
    template <bool Set>
    void
    Emit(size_t begin, size_t end, CustomBitset& result) const;
    CustomBitset
    Interval(size_t first, size_t last, size_t row_end) const;

    const std::shared_ptr<std::pmr::memory_resource> memory_;
    const std::shared_ptr<const GrowingStringSource::View> source_;
    const size_t rows_;
    std::pmr::vector<Entry> entries_;
    std::pmr::vector<uint64_t> validity_;
};

}  // namespace milvus::index
