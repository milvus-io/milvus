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

#include <cmath>
#include <limits>

#include "ExactPercentile.h"

namespace milvus::exec {
namespace {
template <typename T>
void
CheckAccumulator(DataType type) {
    alignas(16) char buffer[64]{};
    char* group = buffer;
    std::vector<vector_size_t> indices{0};
    auto aggregate = CreateExactPercentileAggregate(type, "amount");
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

TEST(ExactPercentile, StoredNonFiniteSampleKeepsFieldAndSystemCode) {
    for (double sample : {std::numeric_limits<double>::infinity(),
                          -std::numeric_limits<double>::infinity(),
                          std::numeric_limits<double>::quiet_NaN()}) {
        alignas(16) char buffer[64]{};
        char* group = buffer;
        std::vector<vector_size_t> indices{0};
        auto aggregate =
            CreateExactPercentileAggregate(DataType::DOUBLE, "amount");
        aggregate->setOffsets(16, 0, 1, 8);
        aggregate->initializeNewGroups(&group, indices);
        auto column = std::make_shared<ColumnVector>(DataType::DOUBLE, 1);
        column->SetValueAt<double>(0, sample);
        try {
            aggregate->addSingleGroupRawInput(group, 1, {column});
            FAIL() << "Expected non-finite input to fail";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
            EXPECT_NE(std::string(error.what()).find("amount"),
                      std::string::npos);
        }
        aggregate->destroy(group);
    }
}

TEST(ExactPercentile, SixNumericAccumulatorsSkipNullsAndRelease) {
    CheckAccumulator<int8_t>(DataType::INT8);
    CheckAccumulator<int16_t>(DataType::INT16);
    CheckAccumulator<int32_t>(DataType::INT32);
    CheckAccumulator<int64_t>(DataType::INT64);
    CheckAccumulator<float>(DataType::FLOAT);
    CheckAccumulator<double>(DataType::DOUBLE);
}
}  // namespace
}  // namespace milvus::exec
