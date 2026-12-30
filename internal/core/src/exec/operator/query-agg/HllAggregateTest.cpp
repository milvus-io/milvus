// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>
#include <hll.hpp>

#include <limits>
#include <numeric>

#include "Aggregate.h"
#include "HllAggregate.h"

namespace milvus::exec {
namespace {

double
Estimate(const proto::schema::ScalarField& cell) {
    const auto& words = cell.long_data().data();
    return datasketches::hll_sketch::deserialize(words.data() + 1, words.Get(0))
        .get_estimate();
}

template <typename T>
proto::schema::ScalarField
Accumulate(DataType type,
           const std::vector<T>& values,
           const folly::CancellationToken& token = {}) {
    registerHllAggregate();
    auto op = Aggregate::create("hll", {type}, {"key", token, nullptr});
    alignas(16) char storage[64]{};
    char* group = storage;
    op->setOffsets(16, 0, 1, 8);
    std::vector<vector_size_t> indices{0};
    op->initializeNewGroups(&group, indices);
    auto cleanup = folly::makeGuard([&] { op->destroy(group); });
    auto input = std::make_shared<ColumnVector>(type, values.size() + 1);
    for (size_t i = 0; i < values.size(); ++i) {
        input->template SetValueAt<T>(i, values[i]);
    }
    input->nullAt(values.size());
    op->addSingleGroupRawInput(group, input->size(), {input});
    op->addSingleGroupRawInput(group, input->size(), {input});
    auto output = std::make_shared<ColumnVector>(
        DataType::ARRAY, 1, std::nullopt, DataType::INT64);
    VectorPtr result = output;
    op->extractValues(&group, 1, &result);
    op->destroy(group);
    return output->ValueAt<Array>(0).output_data();
}

TEST(HllAggregateTest, RawValuesAndRepeatedBatches) {
    EXPECT_EQ(Estimate(Accumulate<int8_t>(DataType::INT8, {})), 0);
    EXPECT_NEAR(
        Estimate(Accumulate<int8_t>(DataType::INT8, {-1, 0, 1})), 3, 1e-5);
    EXPECT_NEAR(Estimate(Accumulate<int16_t>(DataType::INT16, {-1, 300, 300})),
                2,
                1e-5);
    EXPECT_NEAR(
        Estimate(Accumulate<int32_t>(DataType::INT32, {1, 65537})), 2, 1e-5);
    EXPECT_NEAR(Estimate(Accumulate<int64_t>(DataType::INT64,
                                             {INT64_MAX, INT64_MAX - 1})),
                2,
                1e-5);
    EXPECT_NEAR(
        Estimate(Accumulate<float>(DataType::FLOAT, {-0.0, 0.0})), 1, 1e-5);
    EXPECT_NEAR(
        Estimate(Accumulate<double>(DataType::DOUBLE, {1.25, 1.5})), 2, 1e-5);
    EXPECT_NEAR(Estimate(Accumulate<std::string>(
                    DataType::VARCHAR, {"", "a", std::string("a\0b", 3), ""})),
                3,
                1e-5);
}

TEST(HllAggregateTest, CompactWireFormat) {
    // Same three signed integer keys as the Go TestHLLSegcoreFieldData fixture.
    const auto cell = Accumulate<int16_t>(DataType::INT16, {4, 42, 42, -1});
    const auto& words = cell.long_data().data();
    ASSERT_EQ(words.size(), 4);
    EXPECT_EQ(words.Get(0), 20);
    EXPECT_EQ(words.Get(1), 0x080308030c070102);
    EXPECT_EQ(words.Get(2), 0x05d0bc1a065dbc81);
    EXPECT_EQ(words.Get(3), 0x0be764d9);  // Includes four zero padding bytes.

    // Last SET and first dense image for consecutive integers at lgK 12.
    std::vector<int64_t> values(384);
    std::iota(values.begin(), values.end(), 0);
    auto sparse = Accumulate<int64_t>(DataType::INT64, values);
    EXPECT_EQ(sparse.long_data().data(0), 12 + 4 * 384);
    EXPECT_NEAR(Estimate(sparse), 384, 1);
    values.push_back(384);
    auto dense = Accumulate<int64_t>(DataType::INT64, values);
    EXPECT_EQ(dense.long_data().data(0), 40 + 4096);
    EXPECT_NEAR(Estimate(dense), 385, 20);
}

TEST(HllAggregateTest, GroupsRemainIndependent) {
    registerHllAggregate();
    auto op = Aggregate::create("hll", {DataType::INT64}, {});
    alignas(16) char storage[3][64]{};
    char* groups[] = {storage[0], storage[1], storage[2]};
    op->setOffsets(16, 0, 1, 8);
    std::vector<vector_size_t> indices{0, 1, 2};
    op->initializeNewGroups(groups, indices);
    auto cleanup = folly::makeGuard([&] {
        for (auto* group : groups) {
            op->destroy(group);
        }
    });
    auto input = std::make_shared<ColumnVector>(DataType::INT64, 4);
    for (int i = 0; i < 4; ++i) {
        input->SetValueAt<int64_t>(i, i);
    }
    input->nullAt(2);
    char* rows[] = {groups[0], groups[1], groups[2], groups[0]};
    op->addRawInput(rows, 1, {input});
    VectorPtr wrong = std::make_shared<ColumnVector>(
        DataType::ARRAY, 3, std::nullopt, DataType::DOUBLE);
    EXPECT_ANY_THROW(op->extractValues(groups, 3, &wrong));
    auto out = std::make_shared<ColumnVector>(
        DataType::ARRAY, 3, std::nullopt, DataType::INT64);
    VectorPtr result = out;
    op->extractValues(groups, 3, &result);
    // The two empty groups must own independent copies of the same sketch.
    const auto* cells = out->RawAsValues<Array>();
    EXPECT_NE(cells[1].data(), cells[2].data());
    EXPECT_EQ(Estimate(cells[1].output_data()), 0);
    EXPECT_EQ(Estimate(cells[2].output_data()), 0);

    op->addRawInput(rows, 4, {input});
    op->extractValues(groups, 3, &result);
    for (int i = 0; i < 3; ++i) {
        EXPECT_TRUE(out->ValidAt(i));
        EXPECT_NEAR(
            Estimate(out->ValueAt<Array>(i).output_data()), 2 - i, 1e-5);
    }
}

TEST(HllAggregateTest, InputBatchAccess) {
    class CountingFieldData : public FieldData<int64_t> {
     public:
        using FieldData<int64_t>::FieldData;
        void*
        Data() override {
            ++reads;
            return FieldData<int64_t>::Data();
        }
        int reads = 0;
    };

    registerHllAggregate();
    folly::CancellationSource source;
    auto op = Aggregate::create(
        "hll", {DataType::INT64}, {"key", source.getToken(), nullptr});
    alignas(16) char storage[64]{};
    char* group = storage;
    op->setOffsets(16, 0, 1, 8);
    std::vector<vector_size_t> indices{0};
    op->initializeNewGroups(&group, indices);
    auto cleanup = folly::makeGuard([&] { op->destroy(group); });

    auto data = std::make_shared<CountingFieldData>(DataType::INT64, false);
    const int64_t values[] = {1, 2, 3, 4};
    data->FillFieldData(values, 4);
    auto input = std::make_shared<ColumnVector>(data, TargetBitmap(4, true), 0);
    input->nullAt(1);
    char* groups[] = {group, group, group, group, group};
    data->reads = 0;
    op->addSingleGroupRawInput(group, 3, {input});
    EXPECT_EQ(data->reads, 1);
    op->addRawInput(groups, 4, {input});
    EXPECT_EQ(data->reads, 2);
    EXPECT_ANY_THROW(op->addSingleGroupRawInput(group, -1, {input}));
    EXPECT_ANY_THROW(op->addRawInput(groups, 5, {input}));
    EXPECT_EQ(data->reads, 2);

    VectorPtr result = std::make_shared<ColumnVector>(
        DataType::ARRAY, 1, std::nullopt, DataType::INT64);
    op->extractValues(&group, 1, &result);
    auto out = std::static_pointer_cast<ColumnVector>(result);
    EXPECT_NEAR(Estimate(out->ValueAt<Array>(0).output_data()), 3, 1e-5);

    source.requestCancellation();
    EXPECT_ANY_THROW(op->addSingleGroupRawInput(group, 3, {input}));
    EXPECT_ANY_THROW(op->addRawInput(groups, 4, {input}));
}

TEST(HllAggregateTest, InvalidInputAndCancellation) {
    registerHllAggregate();
    EXPECT_ANY_THROW(Aggregate::create("hll", {DataType::BOOL}, {}));
    EXPECT_ANY_THROW(Accumulate<double>(
        DataType::DOUBLE, {std::numeric_limits<double>::infinity()}));
    EXPECT_ANY_THROW(Accumulate<float>(
        DataType::FLOAT, {std::numeric_limits<float>::quiet_NaN()}));
    folly::CancellationSource source;
    source.requestCancellation();
    EXPECT_ANY_THROW(
        Accumulate<int64_t>(DataType::INT64, {1}, source.getToken()));
}

}  // namespace
}  // namespace milvus::exec
