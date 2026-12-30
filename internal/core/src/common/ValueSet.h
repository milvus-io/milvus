// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
#pragma once

#include <ankerl/unordered_dense.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "common/Types.h"

namespace milvus {

// An immutable set of distinct int64 or string values decoded from an MVS1
// blob. docs/design-docs/design_docs/20261222-membership-value-set.md describes
// the format.
//
// A plan or boost filter decodes the blob once, and all segments share the
// instance. The values are kept sorted for index lookups.
class ValueSet {
 public:
    enum class Type : uint16_t { Int64 = 1, String = 2 };

    using Int64Table = ankerl::unordered_dense::set<int64_t>;
    using StringTable = ankerl::unordered_dense::set<std::string_view>;

    static std::shared_ptr<const ValueSet>
    Parse(std::shared_ptr<const std::string> blob);

    // Drops the integers that a column of this type cannot hold, because they match
    // no row. Without any it returns the set as it is.
    static std::shared_ptr<const ValueSet>
    FitTo(std::shared_ptr<const ValueSet> set, DataType column);

    ValueSet(const ValueSet&) = delete;
    ValueSet&
    operator=(const ValueSet&) = delete;

    Type
    type() const {
        return type_;
    }

    size_t
    size() const {
        return type_ == Type::Int64 ? ints_.size() : strings_.size();
    }

    // Strictly ascending. Empty when the set has the other type.
    const std::vector<int64_t>&
    ints() const {
        return ints_;
    }

    // Strictly ascending bytewise. Remains valid for the life of the set,
    // including while another segment builds the hash table.
    std::span<const std::string_view>
    strings() const {
        return strings_;
    }

    // The hash table to test the next `rows` rows with, or nullptr while so few rows
    // are to be tested that a binary search in the values costs less than building
    // the table. `later` is an estimate of the rows that the caller tests after them.
    const Int64Table*
    Int64Hash(size_t rows, size_t later = 0) const;

    const StringTable*
    StringHash(size_t rows, size_t later = 0) const;

 private:
    ValueSet() = default;

    std::shared_ptr<const std::string> blob_;
    Type type_{Type::Int64};
    std::vector<int64_t> ints_;
    // Parse publishes the span once. Readers never inspect the vector
    // whose storage passes to string_hash_ under hash_mutex_.
    std::span<const std::string_view> strings_;
    mutable std::vector<std::string_view> string_storage_;

    mutable std::mutex hash_mutex_;
    mutable size_t rows_tested_{0};
    mutable std::optional<Int64Table> int_hash_;
    mutable std::unique_ptr<StringTable> string_hash_;
};

}  // namespace milvus
