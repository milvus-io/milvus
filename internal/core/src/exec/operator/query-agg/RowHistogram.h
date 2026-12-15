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
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace milvus::exec::histogram {

// The views in the lookup table point to owned keys, never to a pinned chunk.
class Dictionary {
 public:
    uint32_t
    Intern(std::string_view value) {
        // Consecutive rows may use different labels, but most rows repeat a few.
        auto& hit = recent_[std::hash<std::string_view>{}(value) % kSlots];
        if (hit.key.data() && hit.key == value) {
            return hit.code;
        }
        auto it = codes_.find(value);
        if (it == codes_.end()) {
            const auto code = static_cast<uint32_t>(keys.size());
            keys.emplace_back(value);
            it = codes_.emplace(keys.back(), code).first;
            bytes += sizeof(std::string) + keys.back().capacity() + 1;
        }
        hit = {it->first, it->second};
        return hit.code;
    }

    bool
    Contains(std::string_view value) const {
        return codes_.contains(value);
    }

    std::deque<std::string> keys;
    size_t bytes = 0;

 private:
    struct Lookup {
        std::string_view key;
        uint32_t code;
    };
    static constexpr size_t kSlots = 2048;
    std::unique_ptr<Lookup[]> recent_ = std::make_unique<Lookup[]>(kSlots);
    std::unordered_map<std::string_view, uint32_t> codes_;
};

// A row's range stores (code, multiplicity) pairs. Split long runs at UINT16_MAX.
// Never cache the calling query's MVCC or predicate bitmap.
struct Rows {
    struct Entry {
        uint16_t code;
        uint16_t count;
    };
    std::deque<std::string> keys;
    std::vector<Entry> entries;
    std::vector<uint32_t> ends;
    size_t key_bytes = 0;

    size_t
    Bytes() const {
        return sizeof(Rows) + 1024 + key_bytes +
               entries.capacity() * sizeof(Entry) +
               ends.capacity() * sizeof(uint32_t);
    }

    void
    AddRow(size_t row, std::vector<int64_t>& counts) const {
        for (auto i = row == 0 ? 0U : ends[row - 1]; i < ends[row]; ++i) {
            const auto& e = entries[i];
            counts[e.code] += e.count;
        }
    }
};

template <typename Mask, typename Check>
std::vector<int64_t>
SumRows(const Rows& rows, const Mask& excluded, Check&& check) {
    std::vector<int64_t> totals(rows.keys.size());
    for (size_t i = 0; i < rows.ends.size(); ++i) {
        if (i % 2048 == 0) {
            check();
        }
        if (!excluded[i]) {
            rows.AddRow(i, totals);
        }
    }
    return totals;
}

struct Counts {
    Dictionary dict;
    std::vector<int64_t> values;

    bool
    Add(std::string_view key, int64_t count = 1) {
        auto code = dict.Intern(key);
        if (code == values.size()) {
            values.push_back(count);
            return true;
        }
        values[code] += count;
        return false;
    }

    void
    Merge(const std::deque<std::string>& keys,
          const std::vector<int64_t>& partial) {
        for (size_t i = 0; i < partial.size(); ++i) {
            if (partial[i]) {
                Add(keys[i], partial[i]);
            }
        }
    }
};

// On rejection, only completed rows can be used to resume a direct scan.
class Builder {
 public:
    // Half of the estimate is available to entries. Split the remainder
    // between row boundaries and owned strings.
    static constexpr size_t kMaxBytes = 8U << 20;
    static constexpr size_t kKeyBytes = kMaxBytes / 4;
    static constexpr int64_t kMaxRows = kMaxBytes / 4 / sizeof(uint32_t);
    static constexpr size_t kMaxEntries = kMaxBytes / 2 / sizeof(Rows::Entry);
    static constexpr size_t kMinCompression = 4;
    static constexpr size_t kMaxKeys = 4096;
    static_assert(kMaxKeys <= std::numeric_limits<uint16_t>::max());

    explicit Builder(size_t rows) {
        data_.ends.reserve(rows);
    }

    bool
    Add(std::string_view key) {
        // A repeated label needs no additional dictionary storage.
        if (key.size() > kKeyBytes - dict_.bytes && !dict_.Contains(key)) {
            return false;
        }
        const auto code = dict_.Intern(key);
        if (code == positions_.size()) {
            if (code >= kMaxKeys || dict_.bytes > kKeyBytes) {
                return false;
            }
            positions_.push_back(0);
        }
        auto& index = positions_[code];
        if (index < begin_ || index >= data_.entries.size() ||
            data_.entries[index].code != code ||
            data_.entries[index].count ==
                std::numeric_limits<uint16_t>::max()) {
            if (data_.entries.size() >= kMaxEntries) {
                return false;
            }
            index = static_cast<uint32_t>(data_.entries.size());
            data_.entries.push_back({static_cast<uint16_t>(code), 0});
        }
        ++data_.entries[index].count;
        ++elements_;
        return true;
    }

    bool
    EndRow() {
        begin_ = static_cast<uint32_t>(data_.entries.size());
        data_.ends.push_back(begin_);
        return elements_ < 8192 || kMinCompression * begin_ <= elements_;
    }

    std::shared_ptr<const Rows>
    Finish() {
        if (elements_ == 0 ||
            kMinCompression * data_.entries.size() > elements_) {
            return nullptr;
        }
        return TakeCompletedRows();
    }

    std::shared_ptr<const Rows>
    TakeCompletedRows() {
        data_.entries.resize(begin_);
        data_.key_bytes = dict_.bytes;
        data_.keys.swap(dict_.keys);
        return std::make_shared<const Rows>(std::move(data_));
    }

 private:
    Rows data_;
    Dictionary dict_;
    uint32_t begin_ = 0;
    uint64_t elements_ = 0;
    std::vector<uint32_t> positions_;
};

inline int64_t
SampleStride(int64_t length) {
    return 1 + std::max<int64_t>(0, length - 1) / 256;
}

// Probe short bands across the column so a dense prefix cannot mask a sparse tail.
// The caller caps each row's sample. Only admission, never query results, uses it.
template <typename Read>
bool
WorthBuilding(int64_t rows, Read&& read) {
    constexpr int64_t bands = 8;
    constexpr int64_t width = 16;
    if (rows <= 0 || rows > Builder::kMaxRows) {
        return false;
    }
    Builder sample(bands * width);
    if (rows <= bands * width) {
        return read(0, rows, sample) && sample.Finish() != nullptr;
    }
    for (int64_t b = 0; b < bands; ++b) {
        const auto first = b * (rows - width) / (bands - 1);
        if (!read(first, first + width, sample)) {
            return false;
        }
    }
    auto preview = sample.Finish();
    return preview && preview->entries.size() * static_cast<size_t>(rows) <=
                          Builder::kMaxEntries * preview->ends.size();
}

}  // namespace milvus::exec::histogram
