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

#include <cstdint>
#include <limits>
#include <vector>

#include "Percentile.h"

namespace milvus::exec {
namespace {
template <typename T>
void
CheckAccumulator(DataType type) {
    alignas(16) char buffer[64]{};
    char* group = buffer;
    std::vector<vector_size_t> indices{0};
    auto aggregate = CreatePercentileAggregate(type, "amount");
    aggregate->setOffsets(16, 0, 1, 8);
    aggregate->initializeNewGroups(&group, indices);
    auto column = std::make_shared<ColumnVector>(type, 4);
    auto* values = static_cast<T*>(column->GetRawData());
    values[0] = 3;
    values[1] = 1;
    values[2] = 2;
    values[3] = 9;
    column->nullAt(3);
    aggregate->addSingleGroupRawInput(group, 4, {column});
    auto element_type = DataType::INT64;
    auto output = std::make_shared<ColumnVector>(
        DataType::ARRAY, 1, std::nullopt, element_type);
    VectorPtr result = output;
    aggregate->extractValues(&group, 1, &result);
    const auto samples = output->ValueAt<Array>(0).output_data();
    ASSERT_EQ(samples.long_data().data_size(), 9);
    EXPECT_EQ(samples.long_data().data(0), 3);
    EXPECT_EQ(samples.long_data().data(2), 3);
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(samples.long_data().data(4 + 2 * i), 1);
    }
    aggregate->destroy(group);
    aggregate->destroy(group);
}

template <typename T>
void
CheckFloatingWords(DataType type) {
    const T nan = std::numeric_limits<T>::quiet_NaN();
    const T inf = std::numeric_limits<T>::infinity();
    const std::vector<T> input{nan, inf, -inf, -nan, -T(0), T(0), T(3), nan};
    for (bool grouped : {false, true}) {
        alignas(16) char buffer[64]{};
        char* group = buffer;
        std::vector<vector_size_t> indices{0};
        auto aggregate = CreatePercentileAggregate(type, "amount");
        aggregate->setOffsets(16, 0, 1, 8);
        aggregate->initializeNewGroups(&group, indices);
        auto column = std::make_shared<ColumnVector>(type, input.size());
        for (size_t i = 0; i < input.size(); ++i) {
            column->template SetValueAt<T>(i, input[i]);
        }
        column->nullAt(input.size() - 1);
        if (grouped) {
            std::vector<char*> rows(input.size(), group);
            aggregate->addRawInput(rows.data(), rows.size(), {column});
        } else {
            aggregate->addSingleGroupRawInput(group, input.size(), {column});
        }
        auto element_type = DataType::INT64;
        auto output = std::make_shared<ColumnVector>(
            DataType::ARRAY, 1, std::nullopt, element_type);
        VectorPtr result = output;
        aggregate->extractValues(&group, 1, &result);
        const auto samples = output->ValueAt<Array>(0).output_data();
        aggregate->destroy(group);
        // Wire values are signed sortable double words. Zero and NaN each
        // have a single encoding, with NaN immediately after all numbers.
        const auto& words = samples.long_data();
        ASSERT_EQ(words.data_size(), 17);
        EXPECT_EQ(words.data(0), 7);
        EXPECT_EQ(words.data(2), 7);
        EXPECT_EQ(words.data(1), words.data(3));
        EXPECT_EQ(words.data(3), -INT64_C(0x7ff0000000000001));
        EXPECT_EQ(words.data(5), 0);
        EXPECT_EQ(words.data(7), 0);
        EXPECT_EQ(words.data(9), INT64_C(0x4008000000000000));
        EXPECT_EQ(words.data(11), INT64_C(0x7ff0000000000000));
        EXPECT_EQ(words.data(13), std::numeric_limits<int64_t>::max());
        EXPECT_EQ(words.data(15), std::numeric_limits<int64_t>::max());
    }
}

TEST(Percentile, FloatingSamplesUseScalarOrder) {
    CheckFloatingWords<float>(DataType::FLOAT);
    CheckFloatingWords<double>(DataType::DOUBLE);
}

TEST(Percentile, SixNumericAccumulatorsSkipNullsAndRelease) {
    CheckAccumulator<int8_t>(DataType::INT8);
    CheckAccumulator<int16_t>(DataType::INT16);
    CheckAccumulator<int32_t>(DataType::INT32);
    CheckAccumulator<int64_t>(DataType::INT64);
    CheckAccumulator<float>(DataType::FLOAT);
    CheckAccumulator<double>(DataType::DOUBLE);
}
}  // namespace
}  // namespace milvus::exec
