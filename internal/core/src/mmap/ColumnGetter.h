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

#include <map>
#include <optional>
#include <string>
#include <type_traits>

#include "mmap/ColumnInterface.h"

namespace milvus {

enum class GetterPinPolicy { Cache, Transient, Auto };

// Single-threaded random access within one request. The column and context
// outlive the getter. Borrowed values remain valid until getter destruction.
template <typename T>
class ColumnGetter {
    using ReadMode = ColumnInterface::ChunkReadMode;

 public:
    using Owned =
        std::conditional_t<std::is_same_v<T, std::string_view>, std::string, T>;
    static_assert((std::is_arithmetic_v<T> && HasTargetType<T>) ||
                  std::is_same_v<T, std::string_view> ||
                  std::is_same_v<T, Json>);

    ColumnGetter(OpContext* ctx,
                 const ColumnInterface& column,
                 GetterPinPolicy policy = GetterPinPolicy::Cache)
        : ctx_(ctx),
          column_(&column),
          policy_(policy),
          read_mode_(column.GetChunkReadMode(TargetTypeOf<T>())) {
        AssertInfo(std::is_arithmetic_v<T> || read_mode_ != ReadMode::SingleRow,
                   "SingleRow reads require a fixed-width scalar");
        if (read_mode_ == ReadMode::Direct) {
            // Direct reads are lazy. Open once to retain the published row
            // bound and storage generation even for transient reads.
            OpenRange();
        }
    }

    std::optional<T>
    Get(int64_t row) {
        AssertInfo(policy_ != GetterPinPolicy::Transient,
                   "transient getter requires GetOwn");
        return Read(row);
    }

    std::optional<Owned>
    GetOwn(int64_t row) {
        if (policy_ == GetterPinPolicy::Transient &&
            read_mode_ == ReadMode::Block) {
            // Keep the one-row result alive until borrowed bytes are copied.
            auto result = Take(OffsetView::From(&row, 1));
            return Own(result->template Get<T>(0).value);
        }
        return Own(Read(row));
    }

 private:
    struct CachedBlock {
        TakeResultPtr result;
        TakeResult::TypedAccessor<T> accessor = result->template Access<T>();
    };

    static std::optional<Owned>
    Own(std::optional<T> value) {
        if constexpr (std::is_same_v<T, Json>) {
            if (!value) {
                return std::nullopt;
            }
            const std::string_view bytes(*value);
            return Json(simdjson::padded_string(bytes.data(), bytes.size()));
        } else {
            return std::optional<Owned>(std::move(value));
        }
    }

    TakeResultPtr
    Take(OffsetView offsets) const {
        auto result = column_->Take(ctx_, {offsets, TargetTypeOf<T>()});
        AssertInfo(result && result->Size() == offsets.size,
                   "incomplete scalar Take");
        return result;
    }

    void
    OpenRange() {
        range_ = Take(OffsetView::Range(0, column_->NumRows()));
        range_accessor_.emplace(range_->template Access<T>());
    }

    std::optional<T>
    Read(int64_t row) {
        if (read_mode_ == ReadMode::Direct) {
            AssertInfo(row >= 0 && row < range_accessor_->Size(),
                       "take result index {} out of range {}",
                       row,
                       range_accessor_->Size());
            return (*range_accessor_)[row].value;
        }
        if constexpr (std::is_arithmetic_v<T>) {
            if (read_mode_ == ReadMode::SingleRow &&
                policy_ != GetterPinPolicy::Cache) {
                // Delay metadata preparation until the first read. Reuse the
                // offset resolver, but never keep the source Cell between rows.
                if (!range_accessor_) {
                    OpenRange();
                }
                return range_accessor_->GetTransient(row).value;
            }
        }
        auto it = blocks_.upper_bound(row);
        if (it != blocks_.begin()) {
            --it;
            const auto local = row - it->first;
            const auto& accessor = it->second.accessor;
            if (local < accessor.Size()) {
                return accessor[local].value;
            }
        }
        const auto [first, count] = column_->GetChunkRowRange(ctx_, row);
        AssertInfo(first >= 0 && first <= row && row - first < count,
                   "invalid read range for row {}",
                   row);
        // Publish only after the first read has pinned or decoded the range.
        // A failed read cannot leave a partially initialized cache entry.
        CachedBlock block{Take(OffsetView::Range(first, count))};
        auto value = block.accessor[row - first].value;
        const bool inserted = blocks_.emplace(first, std::move(block)).second;
        AssertInfo(inserted, "inconsistent read range for row {}", row);
        return value;
    }

    OpContext* ctx_;
    const ColumnInterface* column_;
    GetterPinPolicy policy_;
    ReadMode read_mode_;
    TakeResultPtr range_;
    std::optional<TakeResult::TypedAccessor<T>> range_accessor_;
    std::map<int64_t, CachedBlock> blocks_;
};

}  // namespace milvus
