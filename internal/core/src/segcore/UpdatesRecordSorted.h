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
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <chrono>
#include <functional>
#include <memory>
#include <numeric>
#include <tuple>
#include <vector>

namespace milvus::segcore::update_detail {
struct UpdateMemory {
    std::atomic<size_t> bytes{0}, peak_bytes{0}, scratch_bytes{0};
    void
    Add(size_t size) {
        const auto total = bytes.fetch_add(size) + size;
        auto peak = peak_bytes.load();
        while (peak < total && !peak_bytes.compare_exchange_weak(peak, total)) {
        }
    }
};

using RecordID = uint32_t;

inline uint8_t
PackedWidth(uint64_t value) {
    return value ? static_cast<uint8_t>((64 - __builtin_clzll(value) + 7) / 8)
                 : 1;
}
inline uint64_t
ReadPacked(const uint8_t* at, uint8_t width) {
    uint64_t result = 0;
    for (uint8_t i = 0; i < width; ++i) result |= uint64_t{at[i]} << (8 * i);
    return result;
}
inline void
WritePacked(uint8_t* at, uint8_t width, uint64_t value) {
    for (uint8_t i = 0; i < width; ++i)
        at[i] = static_cast<uint8_t>(value >> (8 * i));
}

// Both the raw tail and immutable value-sorted prefix only own record IDs.
struct UpdateRecordIndex {
    static constexpr uint32_t kBlockCapacity = 4096;
    explicit UpdateRecordIndex(std::shared_ptr<UpdateMemory> memory = {})
        : memory(std::move(memory)) {
    }
    ~UpdateRecordIndex() {
        if (memory)
            memory->bytes.fetch_sub(accounted);
    }
    UpdateRecordIndex(const UpdateRecordIndex&) = delete;
    UpdateRecordIndex&
    operator=(const UpdateRecordIndex&) = delete;
    std::shared_ptr<UpdateMemory> memory;
    std::vector<RecordID> ids;
    size_t non_null_count = 0, accounted = 0;
    size_t
    Size() const {
        return ids.size();
    }
    size_t
    Capacity() const {
        return ids.capacity();
    }
    RecordID
    Id(size_t i) const {
        return ids[i];
    }
    size_t
    Bytes() const {
        return ids.capacity() * sizeof(RecordID);
    }
    void
    Account() {
        const auto bytes = Bytes();
        if (memory)
            memory->Add(bytes - accounted);
        accounted = bytes;
    }
    void
    Reserve(size_t n) {
        ids.reserve(n);
        Account();
    }
    void
    Append(RecordID id, bool is_null) {
        ids.push_back(id);
        non_null_count += !is_null;
    }
};

struct UpdateSortValue {
    int64_t value = 0;
    bool is_null = false;
};
struct BuildTiming {
    uint64_t sort_nanos = 0, merge_nanos = 0;
};
using ReadUpdateValues = std::function<void(
    const UpdateRecordIndex&, size_t, size_t, UpdateSortValue*)>;

inline std::shared_ptr<const UpdateRecordIndex>
MergeSortedUpdates(const std::shared_ptr<const UpdateRecordIndex>& previous,
                   const std::shared_ptr<const UpdateRecordIndex>& tail,
                   const ReadUpdateValues& read_values,
                   BuildTiming* timing = nullptr,
                   const std::function<bool()>& cancelled = {}) {
    const auto stopped = [&] { return cancelled && cancelled(); };
    if (stopped())
        return {};
    const size_t count = tail->Size(),
                 old_size = previous ? previous->Size() : 0;
    auto memory = tail->memory;
    struct Scratch {
        std::shared_ptr<UpdateMemory> memory;
        size_t bytes = 0;
        void
        Add(size_t n) {
            bytes += n;
            if (memory)
                memory->scratch_bytes.fetch_add(n);
        }
        ~Scratch() {
            if (memory)
                memory->scratch_bytes.fetch_sub(bytes);
        }
    } scratch{memory};
    std::vector<UpdateSortValue> values(count);
    std::vector<RecordID> order(count);
    scratch.Add(values.capacity() * sizeof(UpdateSortValue) +
                order.capacity() * sizeof(RecordID));
    constexpr size_t batch_size = UpdateRecordIndex::kBlockCapacity;
    for (size_t i = 0; i < count; i += batch_size) {
        if (stopped())
            return {};
        read_values(
            *tail, i, std::min(batch_size, count - i), values.data() + i);
    }
    std::iota(order.begin(), order.end(), 0);
    const auto less = [](const UpdateSortValue& x,
                         RecordID xi,
                         const UpdateSortValue& y,
                         RecordID yi) {
        if (x.is_null != y.is_null)
            return !x.is_null;
        if (!x.is_null && x.value != y.value)
            return x.value < y.value;
        return xi < yi;
    };
    const auto sort_start = std::chrono::steady_clock::now();
    std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
        return less(values[a], tail->Id(a), values[b], tail->Id(b));
    });
    const auto merge_start = std::chrono::steady_clock::now();
    if (stopped())
        return {};
    auto result = std::make_shared<UpdateRecordIndex>(memory);
    result->Reserve(old_size + count);
    std::array<UpdateSortValue, batch_size> old_values;
    scratch.Add(sizeof(old_values));
    size_t old = 0, next = 0, cached_end = 0;
    while (old < old_size || next < count) {
        if ((result->Size() % batch_size) == 0 && stopped())
            return {};
        if (old < old_size && old == cached_end) {
            cached_end = std::min(old_size, old + batch_size);
            read_values(*previous, old, cached_end - old, old_values.data());
        }
        const auto t = next < count ? order[next] : 0;
        const bool use_old =
            old < old_size &&
            (next == count || !less(values[t],
                                    tail->Id(t),
                                    old_values[old % batch_size],
                                    previous->Id(old)));
        if (use_old) {
            result->Append(previous->Id(old),
                           old_values[old % batch_size].is_null);
            ++old;
        } else {
            result->Append(tail->Id(t), values[t].is_null);
            ++next;
        }
    }
    if (timing) {
        const auto now = std::chrono::steady_clock::now();
        timing->sort_nanos =
            std::chrono::duration_cast<std::chrono::nanoseconds>(merge_start -
                                                                 sort_start)
                .count();
        timing->merge_nanos =
            std::chrono::duration_cast<std::chrono::nanoseconds>(now -
                                                                 merge_start)
                .count();
    }
    return result;
}
}  // namespace milvus::segcore::update_detail
