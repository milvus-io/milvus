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

#include <folly/small_vector.h>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>

#include "common/BitUtil.h"

namespace milvus {

using GroupByValueType = std::optional<std::variant<std::monostate,
                                                    int8_t,
                                                    int16_t,
                                                    int32_t,
                                                    int64_t,
                                                    bool,
                                                    std::string>>;

// Hash function for GroupByValueType
struct GroupByValueHash {
    size_t
    operator()(const GroupByValueType& value) const {
        if (!value.has_value()) {
            return std::hash<int>{}(0);
        }
        return std::visit(
            [](const auto& v) -> size_t {
                using T = std::decay_t<decltype(v)>;
                if constexpr (std::is_same_v<T, std::monostate>) {
                    return std::hash<int>{}(0);
                } else {
                    return std::hash<T>{}(v);
                }
            },
            value.value());
    }
};

// Composite key for multi-field group by.
// Uses folly::small_vector with inline storage for N=4, which covers >99%
// of real requests (typical group_by has 1-4 fields). Avoids heap alloc
// on the hot scan path and preserves scratch-key inline storage across
// moves (see GroupIteratorResult's scratch_key reuse pattern).
struct CompositeGroupKey {
    folly::small_vector<GroupByValueType, 4> values_;

    CompositeGroupKey() = default;

    explicit CompositeGroupKey(size_t reserve_size) {
        values_.reserve(reserve_size);
    }

    void
    Add(GroupByValueType value) {
        values_.push_back(std::move(value));
    }

    void
    Clear() {
        values_.clear();
    }

    // Reserve capacity for n elements. Idempotent guard avoids the (already
    // cheap) reserve call when capacity is sufficient; kept explicit so future
    // callers do not need to know std::vector::reserve no-op semantics.
    void
    Reserve(size_t n) {
        if (values_.capacity() < n) {
            values_.reserve(n);
        }
    }

    size_t
    Size() const {
        return values_.size();
    }

    const GroupByValueType&
    operator[](size_t i) const {
        return values_[i];
    }

    bool
    operator==(const CompositeGroupKey& other) const {
        return values_ == other.values_;
    }
};

// Hash function for CompositeGroupKey
// Uses bits::hashMix for consistency with VectorHasher in HashTable.h
struct CompositeGroupKeyHash {
    size_t
    operator()(const CompositeGroupKey& key) const {
        uint64_t hash = 0;
        GroupByValueHash value_hash;
        for (const auto& v : key.values_) {
            hash = bits::hashMix(hash, value_hash(v));
        }
        return hash;
    }
};

}  // namespace milvus
