// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

#include "DistinctAggregate.h"

#include <algorithm>
#include <array>
#include <bit>
#include <climits>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "Aggregate.h"
#include "ankerl/unordered_dense.h"
#include "exec/expression/Element.h"
#include "segcore/SegcoreConfig.h"

namespace milvus::exec {

// Widening is lossless and keeps the wire types aligned with SUM/AVG.
DataType
DistinctElementType(DataType input) {
    switch (input) {
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32:
        case DataType::INT64:
            return DataType::INT64;
        case DataType::FLOAT:
        case DataType::DOUBLE:
            return DataType::DOUBLE;
        case DataType::VARCHAR:
            return DataType::VARCHAR;
        default:
            ThrowInfo(DataTypeInvalid, "Unsupported DISTINCT input {}", input);
    }
}

namespace {

// The projected input already accounts for filtering and visibility. Keep
// only non-null values and export an empty, valid cell for an all-null group.
template <typename Input, typename T>
class DistinctAggregate final : public Aggregate {
    static constexpr size_t kCheckInterval = 1024;
    static constexpr bool kInt8 = std::is_same_v<Input, int8_t>;
    // Transparent lookup lets unordered_dense probe before copying a string.
    using Set = std::conditional_t<
        std::is_same_v<Input, std::string>,
        ankerl::unordered_dense::set<Input, StringHash, std::equal_to<>>,
        ankerl::unordered_dense::set<Input>>;
    using State = std::conditional_t<kInt8, std::array<uint64_t, 4>, Set*>;

 public:
    explicit DistinctAggregate(const folly::CancellationToken& token)
        : Aggregate(DataType::ARRAY), token_(token) {
    }

    bool
    isFixedSize() const override {
        return kInt8;
    }

    int32_t
    accumulatorFixedWidthSize() const override {
        return sizeof(State);
    }

    int32_t
    accumulatorAlignmentSize() const override {
        return alignof(State);
    }

    void
    destroy(char* group) noexcept override {
        auto& state = *value<State>(group);
        if constexpr (kInt8) {
            for (auto& word : state) {
                retained_ -= std::popcount(word);
                word = 0;
            }
        } else if (state) {
            retained_ -= state->size();
            delete state;
            state = nullptr;
        }
    }

    void
    addSingleGroupRawInput(char* group,
                           int64_t rows,
                           const std::vector<VectorPtr>& input) override {
        auto& column = *static_cast<ColumnVector*>(input.at(0).get());
        for (int64_t i = 0; i < rows; ++i) {
            if constexpr (kInt8) {
                if (i % kCheckInterval == 0) {
                    const auto& bits = *value<State>(group);
                    if (std::all_of(
                            bits.begin(), bits.end(), [](uint64_t word) {
                                return word == UINT64_MAX;
                            })) {
                        checkCancelled();
                        return;
                    }
                }
            }
            add(group, column, i);
        }
    }

    void
    addRawInput(char** groups,
                int rows,
                const std::vector<VectorPtr>& input) override {
        auto& column = *static_cast<ColumnVector*>(input.at(0).get());
        for (int i = 0; i < rows; ++i) {
            add(groups[i], column, i);
        }
    }

    void
    extractValues(char** groups, int32_t count, VectorPtr* result) override {
        auto column = std::static_pointer_cast<ColumnVector>(*result);
        for (int i = 0; i < count; ++i) {
            checkCancelled();
            const auto& state = *value<State>(groups[i]);
            column->SetValueAt<Array>(i, encode(state, column->element_type()));
        }
    }

 protected:
    void
    initializeNewGroupsInternal(
        char** groups, folly::Range<const vector_size_t*> indices) override {
        for (auto i : indices) {
            *value<State>(groups[i]) = {};
        }
    }

 private:
    void
    checkCancelled() const {
        if (token_.isCancellationRequested()) {
            ThrowInfo(FollyCancel, "DISTINCT aggregation cancelled");
        }
    }

    void
    add(char* group, ColumnVector& column, size_t row) {
        if (row % kCheckInterval == 0) {
            checkCancelled();
        }
        if (!column.ValidAt(row)) {
            return;
        }
        auto& state = *value<State>(group);
        const auto& x = column.ValueAtRef<Input>(row);
        if constexpr (kInt8) {
            // Map signed order to bit positions 0..255.
            const int bit = x - INT8_MIN;
            const auto mask = uint64_t{1} << (bit % 64);
            auto& word = state[bit / 64];
            if (!(word & mask)) {
                checkLimit();
                word |= mask;
                ++retained_;
            }
        } else {
            if constexpr (std::is_floating_point_v<T>) {
                if (!std::isfinite(x)) {
                    ThrowInfo(DataFormatBroken,
                              "DISTINCT requires finite values");
                }
                insert(state, x == 0 ? 0 : x);
            } else {
                insert(state, x);
            }
        }
    }

    void
    checkLimit() const {
        if (retained_ >= limit_) {
            ThrowInfo(UnexpectedError,
                      "DISTINCT exceeds common.groupBy.maxDistinctValues ({})",
                      limit_);
        }
    }

    void
    insert(Set*& state, const Input& x) {
        // Only probe twice at the limit, where a duplicate is still legal.
        if (retained_ >= limit_) {
            if (state && state->contains(x)) {
                return;
            }
            checkLimit();
        }
        if (!state) {
            state = new Set();
        }
        retained_ += state->insert(x).second;
    }

    Array
    encode(const State& state, DataType type) const {
        if constexpr (std::is_same_v<T, std::string>) {
            const auto* set = state;
            const size_t count = set ? set->size() : 0;
            if (count > INT_MAX / sizeof(uint32_t)) {
                ThrowInfo(RetrieveError, "Too many DISTINCT strings");
            }
            size_t total_bytes = 0;
            if (set) {
                for (const auto& s : set->values()) {
                    if (s.size() > INT_MAX - total_bytes) {
                        ThrowInfo(RetrieveError,
                                  "DISTINCT strings exceed ARRAY size");
                    }
                    total_bytes += s.size();
                }
                checkCancelled();
            }
            auto offsets = std::make_unique_for_overwrite<uint32_t[]>(count);
            auto bytes = std::make_unique_for_overwrite<char[]>(total_bytes);
            size_t pos = 0;
            for (size_t i = 0; i < count; ++i) {
                const auto& s = set->values()[i];
                offsets[i] = pos;
                std::memcpy(bytes.get() + pos, s.data(), s.size());
                pos += s.size();
            }
            return Array(
                std::move(bytes), count, total_bytes, type, std::move(offsets));
        } else if constexpr (kInt8) {
            size_t count = 0;
            for (auto word : state) {
                count += std::popcount(word);
            }
            const size_t size = count * sizeof(T);
            auto bytes = std::make_unique_for_overwrite<char[]>(size);
            auto* out = reinterpret_cast<T*>(bytes.get());
            int base = INT8_MIN;
            for (auto word : state) {
                while (word != 0) {
                    *out++ = base + std::countr_zero(word);
                    word &= word - 1;
                }
                base += 64;
            }
            return Array(std::move(bytes), count, size, type, nullptr);
        } else {
            const size_t count = state ? state->size() : 0;
            if (count > INT_MAX / sizeof(T)) {
                ThrowInfo(RetrieveError, "DISTINCT values exceed ARRAY size");
            }
            // Copy or widen directly into the output row's storage.
            const size_t size = count * sizeof(T);
            auto bytes = std::make_unique_for_overwrite<char[]>(size);
            if (state) {
                const auto& keys = state->values();
                std::uninitialized_copy(keys.begin(),
                                        keys.end(),
                                        reinterpret_cast<T*>(bytes.get()));
                checkCancelled();
            }
            return Array(std::move(bytes), count, size, type, nullptr);
        }
    }

    folly::CancellationToken token_;
    const int64_t limit_ =
        segcore::SegcoreConfig::default_config().get_max_distinct_values();
    int64_t retained_ = 0;
};
}  // namespace

void
registerDistinctAggregate() {
    registerAggregateFunction(
        "distinct_set",
        [](const std::vector<DataType>& types,
           const AggregateFunctionContext& context)
            -> std::unique_ptr<Aggregate> {
            AssertInfo(types.size() == 1, "DISTINCT requires one input");
            const auto& token = context.cancellation_token;
            switch (types[0]) {
                case DataType::INT8:
                    return std::make_unique<DistinctAggregate<int8_t, int64_t>>(
                        token);
                case DataType::INT16:
                    return std::make_unique<
                        DistinctAggregate<int16_t, int64_t>>(token);
                case DataType::INT32:
                    return std::make_unique<
                        DistinctAggregate<int32_t, int64_t>>(token);
                case DataType::INT64:
                    return std::make_unique<
                        DistinctAggregate<int64_t, int64_t>>(token);
                case DataType::FLOAT:
                    return std::make_unique<DistinctAggregate<float, double>>(
                        token);
                case DataType::DOUBLE:
                    return std::make_unique<DistinctAggregate<double, double>>(
                        token);
                case DataType::VARCHAR:
                    return std::make_unique<
                        DistinctAggregate<std::string, std::string>>(token);
                default:
                    ThrowInfo(DataTypeInvalid,
                              "Unsupported DISTINCT input {}",
                              types[0]);
            }
        });
}

}  // namespace milvus::exec
