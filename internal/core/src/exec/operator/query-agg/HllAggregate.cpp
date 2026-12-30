// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

#include "HllAggregate.h"

#include <hll.hpp>

#include <bit>
#include <cmath>
#include <cstring>
#include <type_traits>

#include "Aggregate.h"

namespace milvus::exec {
namespace {

using Sketch = datasketches::hll_sketch;
constexpr int kLgK = 12;

// Match internal/agg/hll.go. The first word counts compact bytes, excluding
// zero padding in the last word. DataSketches requires little-endian hosts.
Sketch::vector_bytes
EncodeSketch(const Sketch& sketch) {
    static_assert(std::endian::native == std::endian::little);
    constexpr auto word = sizeof(int64_t);
    auto bytes = sketch.serialize_compact(word);
    const int64_t length = bytes.size() - word;
    std::memcpy(bytes.data(), &length, word);
    bytes.resize((bytes.size() + word - 1) / word * word, 0);
    return bytes;
}

Array
SketchCell(Sketch::vector_bytes& bytes) {
    return Array(reinterpret_cast<char*>(bytes.data()),
                 bytes.size() / sizeof(int64_t),
                 bytes.size(),
                 DataType::INT64,
                 nullptr);
}

template <typename T>
class HllAggregate final : public Aggregate {
 public:
    explicit HllAggregate(const folly::CancellationToken& token)
        : Aggregate(DataType::ARRAY), token_(token) {
    }

    bool
    isFixedSize() const override {
        return false;
    }

    int32_t
    accumulatorFixedWidthSize() const override {
        return sizeof(Sketch*);
    }

    int32_t
    accumulatorAlignmentSize() const override {
        return alignof(Sketch*);
    }

    void
    destroy(char* group) noexcept override {
        auto& sketch = *value<Sketch*>(group);
        delete sketch;
        sketch = nullptr;
    }

    void
    addSingleGroupRawInput(char* group,
                           int64_t rows,
                           const std::vector<VectorPtr>& input) override {
        auto& column = *static_cast<ColumnVector*>(input.at(0).get());
        const auto* values = inputValues(column, rows);
        for (int64_t i = 0; i < rows; ++i) {
            add(group, column, values, i);
        }
    }

    void
    addRawInput(char** groups,
                int rows,
                const std::vector<VectorPtr>& input) override {
        auto& column = *static_cast<ColumnVector*>(input.at(0).get());
        const auto* values = inputValues(column, rows);
        for (int i = 0; i < rows; ++i) {
            add(groups[i], column, values, i);
        }
    }

    void
    extractValues(char** groups, int32_t count, VectorPtr* result) override {
        auto column = std::static_pointer_cast<ColumnVector>(*result);
        AssertInfo(column->type() == DataType::ARRAY &&
                       column->element_type() == DataType::INT64 &&
                       count >= 0 &&
                       static_cast<size_t>(count) <= column->size(),
                   "Invalid HLL output column");
        auto* cells = column->RawAsValues<Array>();
        Sketch::vector_bytes empty_bytes;
        for (int i = 0; i < count; ++i) {
            checkCancelled();
            const auto* sketch = *value<Sketch*>(groups[i]);
            if (sketch) {
                auto bytes = EncodeSketch(*sketch);
                cells[i] = SketchCell(bytes);
            } else {
                if (empty_bytes.empty()) {
                    empty_bytes =
                        EncodeSketch(Sketch(kLgK, datasketches::HLL_8));
                }
                cells[i] = SketchCell(empty_bytes);
            }
        }
    }

 protected:
    void
    initializeNewGroupsInternal(
        char** groups, folly::Range<const vector_size_t*> indices) override {
        for (auto i : indices) {
            *value<Sketch*>(groups[i]) = nullptr;
        }
    }

 private:
    void
    checkCancelled() const {
        if (token_.isCancellationRequested()) {
            ThrowInfo(FollyCancel, "HLL aggregation cancelled");
        }
    }

    static const T*
    inputValues(const ColumnVector& column, int64_t rows) {
        AssertInfo(rows >= 0 && static_cast<size_t>(rows) <= column.size(),
                   "Invalid HLL input row count");
        return column.RawAsValues<T>();
    }

    void
    add(char* group, ColumnVector& column, const T* values, size_t row) {
        if ((row & 1023) == 0) {
            checkCancelled();
        }
        if (!column.ValidAt(row)) {
            return;
        }
        auto& sketch = *value<Sketch*>(group);
        if (!sketch) {
            sketch = new Sketch(kLgK, datasketches::HLL_8);
        }
        const auto& x = values[row];
        if constexpr (std::is_same_v<T, std::string>) {
            // The std::string overload ignores the empty string.
            sketch->update(x.data(), x.size());
        } else if constexpr (std::is_floating_point_v<T>) {
            // Reject non-finite stored values instead of silently undercounting.
            if (!std::isfinite(x)) {
                ThrowInfo(DataFormatBroken, "Non-finite HLL input");
            }
            sketch->update(x == 0 ? 0.0 : static_cast<double>(x));
        } else {
            sketch->update(static_cast<int64_t>(x));
        }
    }

    folly::CancellationToken token_;
};
}  // namespace

void
registerHllAggregate() {
    registerAggregateFunction(
        "hll",
        [](const std::vector<DataType>& types,
           const AggregateFunctionContext& context)
            -> std::unique_ptr<Aggregate> {
            AssertInfo(types.size() == 1, "HLL requires one input");
            const auto& token = context.cancellation_token;
            switch (types[0]) {
                case DataType::INT8:
                    return std::make_unique<HllAggregate<int8_t>>(token);
                case DataType::INT16:
                    return std::make_unique<HllAggregate<int16_t>>(token);
                case DataType::INT32:
                    return std::make_unique<HllAggregate<int32_t>>(token);
                case DataType::INT64:
                    return std::make_unique<HllAggregate<int64_t>>(token);
                case DataType::FLOAT:
                    return std::make_unique<HllAggregate<float>>(token);
                case DataType::DOUBLE:
                    return std::make_unique<HllAggregate<double>>(token);
                case DataType::VARCHAR:
                    return std::make_unique<HllAggregate<std::string>>(token);
                default:
                    ThrowInfo(
                        DataTypeInvalid, "Unsupported HLL input {}", types[0]);
            }
        });
}

}  // namespace milvus::exec
