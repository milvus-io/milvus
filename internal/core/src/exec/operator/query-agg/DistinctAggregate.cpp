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
#include <climits>
#include <cmath>
#include <string>
#include <type_traits>
#include <vector>

#include "Aggregate.h"
#include "ankerl/unordered_dense.h"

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
    using Set = ankerl::unordered_dense::set<T>;

 public:
    explicit DistinctAggregate(const folly::CancellationToken& token)
        : Aggregate(DataType::ARRAY), token_(token) {
    }

    bool
    isFixedSize() const override {
        return false;
    }

    int32_t
    accumulatorFixedWidthSize() const override {
        return sizeof(Set*);
    }

    int32_t
    accumulatorAlignmentSize() const override {
        return alignof(Set*);
    }

    void
    destroy(char* group) noexcept override {
        auto& set = *value<Set*>(group);
        delete set;
        set = nullptr;
    }

    void
    addSingleGroupRawInput(char* group,
                           int64_t rows,
                           const std::vector<VectorPtr>& input) override {
        auto& column = *static_cast<ColumnVector*>(input.at(0).get());
        for (int64_t i = 0; i < rows; ++i) {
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
            auto* set = *value<Set*>(groups[i]);
            std::vector<T> sorted;
            if (set != nullptr) {
                sorted = set->values();
                checkCancelled();
                std::sort(sorted.begin(), sorted.end());
                checkCancelled();
            }
            column->SetValueAt<Array>(i,
                                      encode(sorted, column->element_type()));
        }
    }

 protected:
    void
    initializeNewGroupsInternal(
        char** groups, folly::Range<const vector_size_t*> indices) override {
        for (auto i : indices) {
            *value<Set*>(groups[i]) = nullptr;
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
        if ((row & 1023) == 0) {
            checkCancelled();
        }
        if (!column.ValidAt(row)) {
            return;
        }
        auto& set = *value<Set*>(group);
        if (!set) {
            set = new Set();
        }
        const auto& x = column.ValueAtRef<Input>(row);
        if constexpr (std::is_floating_point_v<T>) {
            if (!std::isfinite(x)) {
                ThrowInfo(DataFormatBroken, "DISTINCT requires finite values");
            }
            set->insert(x == 0 ? 0 : x);
        } else {
            set->insert(x);
        }
    }

    Array
    encode(std::vector<T>& values, DataType type) const {
        if constexpr (std::is_same_v<T, std::string>) {
            if (values.size() > INT_MAX / sizeof(uint32_t)) {
                ThrowInfo(RetrieveError, "Too many DISTINCT strings");
            }
            std::vector<uint32_t> offsets(std::max<size_t>(1, values.size()));
            std::string bytes;
            for (size_t i = 0; i < values.size(); ++i) {
                if (values[i].size() > INT_MAX - bytes.size()) {
                    ThrowInfo(RetrieveError,
                              "DISTINCT strings exceed ARRAY size");
                }
                offsets[i] = bytes.size();
                bytes.append(values[i]);
            }
            return Array(bytes.data(),
                         values.size(),
                         bytes.size(),
                         type,
                         offsets.data());
        } else {
            if (values.size() > INT_MAX / sizeof(T)) {
                ThrowInfo(RetrieveError, "DISTINCT values exceed ARRAY size");
            }
            T empty{};
            return Array(reinterpret_cast<char*>(
                             values.empty() ? &empty : values.data()),
                         values.size(),
                         values.size() * sizeof(T),
                         type,
                         nullptr);
        }
    }

    folly::CancellationToken token_;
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
