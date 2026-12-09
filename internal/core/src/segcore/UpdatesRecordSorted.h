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
#include <atomic>
#include <cstdint>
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

template <typename T>
struct UpdateSoA {
    explicit UpdateSoA(std::shared_ptr<UpdateMemory> memory = {})
        : memory(std::move(memory)) {
    }
    ~UpdateSoA() {
        if (memory)
            memory->bytes.fetch_sub(accounted);
    }
    UpdateSoA(const UpdateSoA&) = delete;
    UpdateSoA&
    operator=(const UpdateSoA&) = delete;
    std::shared_ptr<UpdateMemory> memory;
    size_t accounted = 0;
    std::vector<T> values;
    std::vector<uint64_t> timestamps;
    std::vector<uint32_t> offsets;
    std::vector<uint64_t> nulls;
    size_t non_null_count = 0;
    size_t
    Size() const {
        return values.size();
    }
    bool
    IsNull(size_t i) const {
        return (nulls[i / 64] >> (i % 64)) & 1;
    }
    size_t
    Bytes() const {
        return values.capacity() * sizeof(T) + timestamps.capacity() * 8 +
               offsets.capacity() * 4 + nulls.capacity() * 8;
    }
    void
    Reserve(size_t n) {
        const auto account = [&] {
            const auto bytes = Bytes();
            if (memory)
                memory->Add(bytes - accounted);
            accounted = bytes;
        };
        try {
            values.reserve(n);
            timestamps.reserve(n);
            offsets.reserve(n);
            nulls.reserve((n + 63) / 64);
        } catch (...) {
            account();
            throw;
        }
        account();
    }
    void
    Append(T value, uint64_t ts, uint32_t offset, bool is_null) {
        const auto i = Size();
        if (i % 64 == 0)
            nulls.push_back(0);
        if (is_null)
            nulls.back() |= uint64_t(1) << (i % 64);
        values.push_back(value);
        timestamps.push_back(ts);
        offsets.push_back(offset);
        non_null_count += !is_null;
    }
    void
    AppendFrom(const UpdateSoA& input, size_t i) {
        Append(input.values[i],
               input.timestamps[i],
               input.offsets[i],
               input.IsNull(i));
    }
};

struct BuildTiming {
    uint64_t sort_nanos = 0;
    uint64_t merge_nanos = 0;
};

template <typename T>
std::shared_ptr<const UpdateSoA<T>>
MergeSortedUpdates(const std::shared_ptr<const UpdateSoA<T>>& previous,
                   const std::shared_ptr<const UpdateSoA<T>>& tail,
                   BuildTiming* timing = nullptr,
                   const std::function<bool()>& cancelled = {}) {
    struct Ref {
        const UpdateSoA<T>* data;
        size_t index;
    };
    const auto less = [](const Ref& a, const Ref& b) {
        const auto& x = *a.data;
        const auto& y = *b.data;
        const bool xn = x.IsNull(a.index), yn = y.IsNull(b.index);
        if (xn != yn)
            return !xn;
        if (!xn && x.values[a.index] != y.values[b.index])
            return x.values[a.index] < y.values[b.index];
        return std::tie(x.timestamps[a.index], x.offsets[a.index]) <
               std::tie(y.timestamps[b.index], y.offsets[b.index]);
    };
    const auto stopped = [&] { return cancelled && cancelled(); };
    if (stopped())
        return {};
    const size_t count = tail ? tail->Size() : 0;
    auto memory = previous ? previous->memory : (tail ? tail->memory : nullptr);
    struct Scratch {
        std::shared_ptr<UpdateMemory> memory;
        size_t bytes;
        ~Scratch() {
            if (memory)
                memory->scratch_bytes.fetch_sub(bytes);
        }
    } scratch{memory, count * sizeof(size_t)};
    if (memory)
        memory->scratch_bytes.fetch_add(scratch.bytes);
    std::vector<size_t> order;
    order.reserve(count);
    for (size_t i = 0; i < count; ++i) order.push_back(i);
    const auto sort_start = std::chrono::steady_clock::now();
    std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
        return less({tail.get(), a}, {tail.get(), b});
    });
    const auto merge_start = std::chrono::steady_clock::now();
    if (stopped())
        return {};
    auto result = std::make_shared<UpdateSoA<T>>(memory);
    const size_t old_size = previous ? previous->Size() : 0;
    result->Reserve(old_size + count);
    size_t old = 0, next = 0;
    while (old < old_size || next < count) {
        if (result->Size() % 16384 == 0 && stopped())
            return {};
        if (old < old_size && (next == count || !less({tail.get(), order[next]},
                                                      {previous.get(), old}))) {
            result->AppendFrom(*previous, old++);
        } else {
            result->AppendFrom(*tail, order[next++]);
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
