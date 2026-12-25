// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

#include <gtest/gtest.h>

#include "Aggregate.h"
#include "DistinctAggregate.h"

namespace milvus::exec {
namespace {

template <typename T>
proto::schema::ScalarField
Accumulate(DataType type, const std::vector<T>& data) {
    registerDistinctAggregate();
    auto agg = Aggregate::create("distinct_set", {type}, {});
    alignas(16) char storage[64]{};
    char* group = storage;
    agg->setOffsets(16, 0, 1, 8);
    std::vector<vector_size_t> indices{0};
    agg->initializeNewGroups(&group, indices);
    auto input = std::make_shared<ColumnVector>(type, data.size() + 1);
    for (size_t i = 0; i < data.size(); ++i) {
        input->template SetValueAt<T>(i, data[i]);
    }
    input->nullAt(data.size());
    agg->addSingleGroupRawInput(group, input->size(), {input});
    agg->addSingleGroupRawInput(group, input->size(), {input});
    auto output = std::make_shared<ColumnVector>(
        DataType::ARRAY, 1, std::nullopt, DistinctElementType(type));
    VectorPtr result = output;
    agg->extractValues(&group, 1, &result);
    agg->destroy(group);
    // Cleanup can run again when group storage is released.
    agg->destroy(group);
    return output->ValueAt<Array>(0).output_data();
}

TEST(DistinctAggregateTest, TransferArrayStorageToColumn) {
    ColumnVector output(DataType::ARRAY, 1, std::nullopt, DataType::VARCHAR);
    char bytes[] = "abc";
    uint32_t offsets[] = {0, 1};
    Array cell(bytes, 2, 3, DataType::VARCHAR, offsets);
    const auto* payload = cell.data();
    const auto* positions = cell.get_offsets_data();
    EXPECT_ANY_THROW(output.SetValueAt<Array>(1, std::move(cell)));
    ColumnVector wrong(DataType::ARRAY, 1, std::nullopt, DataType::INT64);
    EXPECT_ANY_THROW(wrong.SetValueAt<Array>(0, std::move(cell)));
    output.SetValueAt<Array>(0, std::move(cell));
    const auto& stored = output.ValueAtRef<Array>(0);
    EXPECT_EQ(stored.data(), payload);
    EXPECT_EQ(stored.get_offsets_data(), positions);
    EXPECT_EQ(stored.output_data().string_data().data(1), "bc");
}

TEST(DistinctAggregateTest, TypedSortedSnapshotAcrossBatches) {
    auto ints = Accumulate<int16_t>(DataType::INT16, {9, -7, 9, 3});
    ASSERT_EQ(ints.long_data().data_size(), 3);
    EXPECT_EQ(ints.long_data().data(0), -7);
    EXPECT_EQ(ints.long_data().data(2), 9);
    auto floats = Accumulate<float>(DataType::FLOAT, {1.25f, -0.f, 0.f, 1.25f});
    ASSERT_EQ(floats.double_data().data_size(), 2);
    EXPECT_EQ(floats.double_data().data(1), 1.25);
    auto strings = Accumulate<std::string>(DataType::VARCHAR,
                                           {"apple", "", "pear", "apple"});
    ASSERT_EQ(strings.string_data().data_size(), 3);
    EXPECT_EQ(strings.string_data().data(0), "");
    EXPECT_EQ(strings.string_data().data(2), "pear");
    EXPECT_TRUE(Accumulate<int64_t>(DataType::INT64, {}).has_long_data());
    EXPECT_TRUE(
        Accumulate<std::string>(DataType::VARCHAR, {}).has_string_data());
}

TEST(DistinctAggregateTest, GroupsAndCancellationBeforeExport) {
    registerDistinctAggregate();
    folly::CancellationSource source;
    AggregateFunctionContext context{"price", source.getToken(), nullptr};
    auto agg = Aggregate::create("distinct_set", {DataType::INT64}, context);
    alignas(16) char first[64]{}, second[64]{};
    char* groups[] = {first, second, first, second};
    agg->setOffsets(16, 0, 1, 8);
    std::vector<vector_size_t> indices{0, 1};
    agg->initializeNewGroups(groups, indices);
    auto input = std::make_shared<ColumnVector>(DataType::INT64, 4);
    input->SetValueAt<int64_t>(0, 7);
    input->SetValueAt<int64_t>(1, 9);
    input->SetValueAt<int64_t>(2, 7);
    input->nullAt(3);
    agg->addRawInput(groups, 4, {input});
    auto output = std::make_shared<ColumnVector>(
        DataType::ARRAY, 2, std::nullopt, DataType::INT64);
    VectorPtr result = output;
    agg->extractValues(groups, 2, &result);
    EXPECT_EQ(output->ValueAt<Array>(0).output_data().long_data().data(0), 7);
    EXPECT_EQ(output->ValueAt<Array>(1).output_data().long_data().data(0), 9);
    source.requestCancellation();
    EXPECT_THROW(agg->extractValues(groups, 2, &result), SegcoreError);
    agg->destroy(first);
    agg->destroy(second);
}
}  // namespace
}  // namespace milvus::exec
