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
#include "common/ValueSet.h"

#include <bit>
#include <cstring>
#include <utility>

#include "common/EasyAssert.h"

namespace milvus {
namespace {

static_assert(std::endian::native == std::endian::little,
              "MVS1 is decoded by copying little-endian integers");

constexpr std::string_view kMagic = "MVS1";
constexpr uint16_t kVersion = 1;
constexpr size_t kHeaderSize = 32;

template <typename T>
T
Load(const char* data) {
    T value;
    std::memcpy(&value, data, sizeof(T));
    return value;
}

// The proxy has built the blob, or has checked one that a client built. So a
// malformed one is a server-side fault and must not be reported as bad input.
void
Check(bool ok, const char* what) {
    if (!ok) {
        ThrowInfo(UnexpectedError, "malformed value set: {}", what);
    }
}

// A binary search takes as long as adding about 10 integers or 20 to 40 strings to
// a hash table.
constexpr size_t kValuesPerSearch = 32;

template <typename Table, typename T>
const Table*
BuildIfWorthwhile(std::optional<Table>& result,
                  const std::vector<T>& values,
                  size_t rows) {
    if (!result) {
        if (rows < values.size() / kValuesPerSearch) {
            return nullptr;
        }
        Table table;
        // A fuller table made the row probe up to three times slower.
        table.max_load_factor(0.5F);
        table.reserve(values.size());
        for (const auto& value : values) {
            table.insert(value);
        }
        result = std::move(table);
    }
    return &*result;
}

}  // namespace

std::shared_ptr<const ValueSet>
ValueSet::Parse(std::shared_ptr<const std::string> blob) {
    AssertInfo(blob != nullptr, "value set blob must not be null");
    const std::string_view data(*blob);
    Check(data.size() >= kHeaderSize && data.substr(0, 4) == kMagic, "magic");
    Check(Load<uint16_t>(data.data() + 4) == kVersion, "version");
    const auto type = Load<uint16_t>(data.data() + 6);
    const auto count = Load<uint64_t>(data.data() + 8);
    const auto body = data.substr(kHeaderSize);
    Check(Load<uint64_t>(data.data() + 16) == body.size(), "body length");
    Check(Load<uint64_t>(data.data() + 24) == 0, "reserved field");

    std::shared_ptr<ValueSet> set(new ValueSet());
    if (type == static_cast<uint16_t>(Type::Int64)) {
        Check(body.size() % sizeof(int64_t) == 0 &&
                  count == body.size() / sizeof(int64_t),
              "value count");
        set->type_ = Type::Int64;
        set->ints_.resize(count);
        if (count > 0) {
            std::memcpy(set->ints_.data(), body.data(), body.size());
        }
        for (size_t i = 1; i < count; ++i) {
            Check(set->ints_[i - 1] < set->ints_[i], "value order");
        }
        return set;
    }

    Check(type == static_cast<uint16_t>(Type::String), "value type");
    // count + 1 offsets follow the value bytes. Compare by division: count is
    // untrusted and the product could wrap.
    Check(body.size() >= sizeof(uint32_t) &&
              count <= body.size() / sizeof(uint32_t) - 1,
          "value count");
    const auto bytes =
        body.substr(0, body.size() - (count + 1) * sizeof(uint32_t));
    const auto* offsets = bytes.data() + bytes.size();
    set->type_ = Type::String;
    set->strings_.reserve(count);
    auto begin = Load<uint32_t>(offsets);
    Check(begin == 0, "value offsets");
    for (size_t i = 0; i < count; ++i) {
        const auto end = Load<uint32_t>(offsets + (i + 1) * sizeof(uint32_t));
        Check(begin <= end && end <= bytes.size(), "value offsets");
        const auto value = bytes.substr(begin, end - begin);
        Check(i == 0 || set->strings_.back() < value, "value order");
        set->strings_.push_back(value);
        begin = end;
    }
    Check(begin == bytes.size(), "value offsets");
    set->blob_ = std::move(blob);
    return set;
}

const ValueSet::Int64Table*
ValueSet::Int64Hash(size_t rows, size_t later) const {
    std::lock_guard lock(hash_mutex_);
    rows_tested_ += rows;
    return BuildIfWorthwhile(int_hash_, ints_, rows_tested_ + later);
}

const ValueSet::StringTable*
ValueSet::StringHash(size_t rows, size_t later) const {
    std::lock_guard lock(hash_mutex_);
    rows_tested_ += rows;
    return BuildIfWorthwhile(string_hash_, strings_, rows_tested_ + later);
}

}  // namespace milvus
