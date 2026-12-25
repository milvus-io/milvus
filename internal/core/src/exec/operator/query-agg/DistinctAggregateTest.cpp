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

#include <algorithm>
#include <cmath>
#include <initializer_list>
#include <limits>

#include "Aggregate.h"
#include "DistinctAggregate.h"
#include "segcore/SegcoreConfig.h"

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
    auto cleanup = folly::makeGuard([&] { agg->destroy(group); });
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
    // The scope guard also exercises repeated cleanup.
    return output->ValueAt<Array>(0).output_data();
}

TEST(DistinctAggregateTest, LimitCountsNewKeysAcrossGroupsAndBatches) {
    auto& config = segcore::SegcoreConfig::default_config();
    const auto previous = config.get_max_distinct_values();
    auto restore =
        folly::makeGuard([&] { config.set_max_distinct_values(previous); });
    config.set_max_distinct_values(2);
    EXPECT_NO_THROW(Accumulate<double>(DataType::DOUBLE, {0., 1., -0.}));
    EXPECT_NO_THROW(Accumulate<std::string>(DataType::VARCHAR, {"", "x", ""}));
    EXPECT_ANY_THROW(
        Accumulate<std::string>(DataType::VARCHAR, {"", "x", "y"}));
    EXPECT_ANY_THROW(Accumulate<int8_t>(DataType::INT8, {-128, 0, 127}));

    for (auto type : {DataType::INT8, DataType::INT64}) {
        auto agg = Aggregate::create("distinct_set", {type}, {});
        agg->setOffsets(16, 0, 1, 8);
        alignas(16) char storage[2][64]{};
        char* groups[] = {storage[0], storage[1]};
        std::vector<vector_size_t> indices{0, 1};
        agg->initializeNewGroups(groups, indices);
        auto input = std::make_shared<ColumnVector>(type, 2);
        auto put = [&](int i, int x) {
            if (type == DataType::INT8) {
                input->SetValueAt<int8_t>(i, x);
            } else {
                input->SetValueAt<int64_t>(i, x);
            }
        };
        put(0, 1);
        put(1, 1);
        agg->addRawInput(groups, 2, {input});
        EXPECT_NO_THROW(agg->addRawInput(groups, 2, {input}));
        put(0, 2);
        EXPECT_ANY_THROW(agg->addRawInput(groups, 2, {input}));
        agg->destroy(groups[1]);
        EXPECT_NO_THROW(agg->addSingleGroupRawInput(groups[0], 1, {input}));
        agg->destroy(groups[0]);
    }
}

TEST(DistinctAggregateTest, TransferArrayStorageToColumn) {
    ColumnVector output(DataType::ARRAY, 1, std::nullopt, DataType::VARCHAR);
    char bytes[] = "abc";
    uint32_t offsets[] = {0, 1};
    Array cell(bytes, 2, 3, DataType::VARCHAR, offsets);
    const auto* payload = cell.data();
    const auto* positions = cell.get_offsets_data();
    ColumnVector copy(DataType::ARRAY, 1, std::nullopt, DataType::VARCHAR);
    copy.SetValueAt<Array>(0, cell);
    EXPECT_NE(copy.ValueAtRef<Array>(0).data(), payload);
    EXPECT_NE(copy.ValueAtRef<Array>(0).get_offsets_data(), positions);
    EXPECT_ANY_THROW(output.SetValueAt<Array>(1, std::move(cell)));
    ColumnVector wrong(DataType::ARRAY, 1, std::nullopt, DataType::INT64);
    EXPECT_ANY_THROW(wrong.SetValueAt<Array>(0, std::move(cell)));
    output.SetValueAt<Array>(0, std::move(cell));
    const auto& stored = output.ValueAtRef<Array>(0);
    EXPECT_EQ(stored.data(), payload);
    EXPECT_EQ(stored.get_offsets_data(), positions);
    EXPECT_EQ(stored.output_data().string_data().data(1), "bc");
    EXPECT_EQ(copy.ValueAtRef<Array>(0).output_data().string_data().data(1),
              "bc");
}

// Compare multiplicities as well as membership. A repeated input or batch
// must never produce a duplicate, even when a single cell bypasses merge.
template <typename Values>
void
ExpectMembers(const Values& actual,
              std::initializer_list<typename Values::value_type> expected) {
    EXPECT_TRUE(std::is_permutation(
        actual.begin(), actual.end(), expected.begin(), expected.end()));
}

TEST(DistinctAggregateTest, UniqueSnapshotAcrossBatches) {
    auto ints = Accumulate<int16_t>(DataType::INT16, {9, -7, 9, 3});
    ExpectMembers(ints.long_data().data(), {-7, 3, 9});
    auto wide =
        Accumulate<int32_t>(DataType::INT32, {INT32_MAX, INT32_MIN, INT32_MAX});
    ExpectMembers(wide.long_data().data(), {INT32_MIN, INT32_MAX});
    auto floats = Accumulate<float>(DataType::FLOAT, {1.25f, -0.f, 0.f, 1.25f});
    ExpectMembers(floats.double_data().data(), {0.0, 1.25});
    for (auto x : floats.double_data().data()) {
        EXPECT_FALSE(std::signbit(x));
    }
    auto tiny =
        Accumulate<double>(DataType::DOUBLE, {0x1.8p-537, 0.0, 0x1.8p-537});
    ExpectMembers(tiny.double_data().data(), {0.0, 0x1.8p-537});
    auto strings = Accumulate<std::string>(DataType::VARCHAR,
                                           {"pear", "", "apple", "pear"});
    ExpectMembers(strings.string_data().data(), {"", "apple", "pear"});
    EXPECT_TRUE(Accumulate<int64_t>(DataType::INT64, {}).has_long_data());
    EXPECT_TRUE(
        Accumulate<std::string>(DataType::VARCHAR, {}).has_string_data());
}

TEST(DistinctAggregateTest, SameWidthSnapshotAfterDestroy) {
    auto ints = Accumulate<int64_t>(
        DataType::INT64, {INT64_MIN, INT64_MAX, INT64_MAX - 1, INT64_MIN});
    ExpectMembers(ints.long_data().data(),
                  {INT64_MIN, INT64_MAX, INT64_MAX - 1});
    const double next = std::nextafter(1.0, 2.0);
    auto doubles =
        Accumulate<double>(DataType::DOUBLE, {1.0, next, -0.0, 0.0, next});
    ExpectMembers(doubles.double_data().data(), {1.0, next, 0.0});
    EXPECT_TRUE(Accumulate<double>(DataType::DOUBLE, {}).has_double_data());
}

TEST(DistinctAggregateTest, WidenedSnapshotAfterDestroy) {
    auto ints = Accumulate<int16_t>(DataType::INT16, {INT16_MIN, INT16_MAX, 0});
    ExpectMembers(ints.long_data().data(), {INT16_MIN, INT16_MAX, 0});
    const float next = std::nextafter(1.0f, 2.0f);
    auto floats =
        Accumulate<float>(DataType::FLOAT, {1.0f, next, -1.25f, next});
    ExpectMembers(floats.double_data().data(), {1.0, next, -1.25});
    EXPECT_TRUE(Accumulate<int32_t>(DataType::INT32, {}).has_long_data());
    EXPECT_TRUE(Accumulate<float>(DataType::FLOAT, {}).has_double_data());
}

TEST(DistinctAggregateTest, Int8ExportsEveryValueInSignedOrder) {
    std::vector<int8_t> values;
    for (int x = INT8_MAX; x >= INT8_MIN; --x) {
        values.push_back(static_cast<int8_t>(x));
    }
    // Accumulate feeds the same batch twice and appends a null row.
    const auto cell = Accumulate<int8_t>(DataType::INT8, values);
    ASSERT_TRUE(cell.has_long_data());
    ASSERT_EQ(cell.long_data().data_size(), 256);
    for (int i = 0; i < 256; ++i) {
        EXPECT_EQ(cell.long_data().data(i), INT8_MIN + i);
    }
}

TEST(DistinctAggregateTest, Int8SingleGroupSaturation) {
    registerDistinctAggregate();
    folly::CancellationSource source;
    AggregateFunctionContext context{"value", source.getToken(), nullptr};
    auto agg = Aggregate::create("distinct_set", {DataType::INT8}, context);
    alignas(16) char storage[64]{};
    char* group = storage;
    agg->setOffsets(16, 0, 1, 8);
    std::vector<vector_size_t> indices{0};
    agg->initializeNewGroups(&group, indices);
    auto cleanup = folly::makeGuard([&] { agg->destroy(group); });

    // Three words are full at the first checkpoint. The final key arrives
    // later, and subsequent batches must still observe cancellation.
    auto input = std::make_shared<ColumnVector>(DataType::INT8, 4096);
    for (int i = 0; i < 4096; ++i) {
        input->SetValueAt<int8_t>(i, INT8_MIN + i % 255);
    }
    input->SetValueAt<int8_t>(1025, INT8_MAX);
    agg->addSingleGroupRawInput(group, input->size(), {input});
    auto output = std::make_shared<ColumnVector>(
        DataType::ARRAY, 1, std::nullopt, DataType::INT64);
    VectorPtr result = output;
    agg->extractValues(&group, 1, &result);
    EXPECT_EQ(output->ValueAtRef<Array>(0).length(), 256);

    source.requestCancellation();
    EXPECT_THROW(agg->addSingleGroupRawInput(group, input->size(), {input}),
                 SegcoreError);
}

TEST(DistinctAggregateTest, Int8GroupsResetAndExportIndependently) {
    registerDistinctAggregate();
    auto agg = Aggregate::create("distinct_set", {DataType::INT8}, {});
    ASSERT_TRUE(agg->isFixedSize());
    ASSERT_EQ(agg->accumulatorFixedWidthSize(), 32);
    alignas(16) char storage[3][64]{};
    char* groups[] = {storage[0], storage[1], storage[2]};
    agg->setOffsets(16, 0, 1, 8);
    std::vector<vector_size_t> indices{0, 1, 2};
    agg->initializeNewGroups(groups, indices);

    const std::vector<int8_t> values{127, -1, -128, 0, -1, 64, -64, 7};
    auto input = std::make_shared<ColumnVector>(DataType::INT8, values.size());
    for (size_t i = 0; i < values.size(); ++i) {
        input->SetValueAt<int8_t>(i, values[i]);
    }
    input->nullAt(7);
    char* rows[] = {groups[0],
                    groups[1],
                    groups[0],
                    groups[1],
                    groups[1],
                    groups[0],
                    groups[0],
                    groups[2]};
    agg->addRawInput(rows, values.size(), {input});
    auto output = std::make_shared<ColumnVector>(
        DataType::ARRAY, 3, std::nullopt, DataType::INT64);
    VectorPtr result = output;
    const auto read = [&](size_t i) {
        const auto& array = output->ValueAtRef<Array>(i);
        EXPECT_EQ(array.get_element_type(), DataType::INT64);
        EXPECT_EQ(array.byte_size(), array.length() * sizeof(int64_t));
        const auto cell = array.output_data();
        EXPECT_TRUE(cell.has_long_data());
        const auto& data = cell.long_data().data();
        return std::vector<int64_t>(data.begin(), data.end());
    };
    agg->extractValues(groups, 3, &result);
    EXPECT_EQ(read(0), (std::vector<int64_t>{-128, -64, 64, 127}));
    EXPECT_EQ(read(1), (std::vector<int64_t>{-1, 0}));
    EXPECT_TRUE(read(2).empty());

    // Export must not consume the bitmap. Reinitialize only the first group.
    agg->destroy(groups[0]);
    indices = {0};
    agg->initializeNewGroups(groups, indices);
    agg->extractValues(groups, 3, &result);
    EXPECT_TRUE(read(0).empty());
    EXPECT_EQ(read(1), (std::vector<int64_t>{-1, 0}));
    for (auto* group : groups) {
        agg->destroy(group);
    }
}

TEST(DistinctAggregateTest, StringSnapshotOwnsBytesAfterDestroy) {
    const std::string prefix(128, 'x');
    const auto with_null = prefix + std::string("\0z", 2);
    const auto utf8 = prefix + "茶";
    const auto snapshot = Accumulate<std::string>(
        DataType::VARCHAR, {utf8, with_null, "", prefix, with_null});
    const auto& strings = snapshot.string_data();
    ExpectMembers(strings.data(), {"", prefix, with_null, utf8});
}

TEST(DistinctAggregateTest, EmptyStringIsOneValue) {
    const auto snapshot = Accumulate<std::string>(DataType::VARCHAR, {"", ""});
    ASSERT_EQ(snapshot.string_data().data_size(), 1);
    EXPECT_EQ(snapshot.string_data().data(0), "");
}

TEST(DistinctAggregateTest, ExportBufferDoesNotLeakAcrossGroups) {
    registerDistinctAggregate();
    auto agg = Aggregate::create("distinct_set", {DataType::VARCHAR}, {});
    alignas(16) char storage[4][64]{};
    char* groups[] = {storage[0], storage[1], storage[2], storage[3]};
    agg->setOffsets(16, 0, 1, 8);
    std::vector<vector_size_t> indices{0, 1, 2, 3};
    agg->initializeNewGroups(groups, indices);
    const std::string large(256, 'z');
    const std::string embedded("a\0b", 3);
    const std::vector<std::string> values{
        large, "", embedded, large, "x", "b", "a"};
    auto input =
        std::make_shared<ColumnVector>(DataType::VARCHAR, values.size());
    for (size_t i = 0; i < values.size(); ++i) {
        input->SetValueAt<std::string>(i, values[i]);
    }
    char* destinations[] = {groups[0],
                            groups[0],
                            groups[0],
                            groups[0],
                            groups[2],
                            groups[3],
                            groups[3]};
    agg->addRawInput(destinations, values.size(), {input});
    VectorPtr result = std::make_shared<ColumnVector>(
        DataType::ARRAY, 4, std::nullopt, DataType::VARCHAR);
    agg->extractValues(groups, 4, &result);
    for (auto* group : groups) {
        agg->destroy(group);
    }

    auto column = std::static_pointer_cast<ColumnVector>(result);
    const std::vector<std::vector<std::string>> expected{
        {"", embedded, large}, {}, {"x"}, {"a", "b"}};
    for (size_t i = 0; i < expected.size(); ++i) {
        const auto cell = column->ValueAtRef<Array>(i).output_data();
        ASSERT_TRUE(cell.has_string_data());
        const auto& strings = cell.string_data().data();
        EXPECT_TRUE(std::is_permutation(strings.begin(),
                                        strings.end(),
                                        expected[i].begin(),
                                        expected[i].end()));
    }
}

TEST(DistinctAggregateTest, RejectInvalidInputs) {
    registerDistinctAggregate();
    EXPECT_THROW(DistinctElementType(DataType::BOOL), SegcoreError);
    EXPECT_THROW(Aggregate::create("distinct_set", {DataType::BOOL}, {}),
                 SegcoreError);
    auto agg = Aggregate::create("distinct_set", {DataType::DOUBLE}, {});
    alignas(16) char storage[64]{};
    char* group = storage;
    agg->setOffsets(16, 0, 1, 8);
    std::vector<vector_size_t> indices{0};
    agg->initializeNewGroups(&group, indices);
    auto input = std::make_shared<ColumnVector>(DataType::DOUBLE, 1);
    for (double x : {std::numeric_limits<double>::quiet_NaN(),
                     std::numeric_limits<double>::infinity(),
                     -std::numeric_limits<double>::infinity()}) {
        input->SetValueAt<double>(0, x);
        EXPECT_THROW(agg->addSingleGroupRawInput(group, 1, {input}),
                     SegcoreError);
    }
    agg->destroy(group);
}

TEST(DistinctAggregateTest, GroupsAndCancellationBeforeExport) {
    registerDistinctAggregate();
    folly::CancellationSource source;
    AggregateFunctionContext context{"price", source.getToken(), nullptr};
    auto agg = Aggregate::create("distinct_set", {DataType::INT64}, context);
    alignas(16) char first[64]{}, second[64]{}, empty[64]{};
    char* groups[] = {first, second, empty, first};
    agg->setOffsets(16, 0, 1, 8);
    std::vector<vector_size_t> indices{0, 1, 2};
    agg->initializeNewGroups(groups, indices);
    auto input = std::make_shared<ColumnVector>(DataType::INT64, 4);
    input->SetValueAt<int64_t>(0, 7);
    input->SetValueAt<int64_t>(1, 9);
    input->nullAt(2);
    input->SetValueAt<int64_t>(3, 3);
    agg->addRawInput(groups, 4, {input});
    auto output = std::make_shared<ColumnVector>(
        DataType::ARRAY, 3, std::nullopt, DataType::INT64);
    VectorPtr result = output;
    agg->extractValues(groups, 3, &result);
    const auto first_cell = output->ValueAtRef<Array>(0).output_data();
    ExpectMembers(first_cell.long_data().data(), {3, 7});
    EXPECT_EQ(output->ValueAtRef<Array>(1).length(), 1);
    EXPECT_EQ(output->ValueAtRef<Array>(1).output_data().long_data().data(0),
              9);
    EXPECT_EQ(output->ValueAtRef<Array>(2).length(), 0);
    source.requestCancellation();
    EXPECT_THROW(agg->addRawInput(groups, 4, {input}), SegcoreError);
    EXPECT_THROW(agg->extractValues(groups, 3, &result), SegcoreError);
    agg->destroy(first);
    agg->destroy(second);
    agg->destroy(empty);
}
}  // namespace
}  // namespace milvus::exec
