// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <arrow/api.h>
#include <gtest/gtest.h>
#include "arrow_input.h"
#include "common/EasyAssert.h"

namespace avocet::internal {
namespace {

TEST(ArrowInput, ValidatesOnlyTheSelectedLargeListValues) {
    arrow::StringBuilder values;
    ASSERT_TRUE(values.Append("\xff").ok());
    ASSERT_TRUE(values.Append("yes").ok());
    auto child = values.Finish().ValueOrDie();
    arrow::Int64Builder offsets;
    ASSERT_TRUE(offsets.AppendValues({0, 1, 2}).ok());
    auto lists = arrow::LargeListArray::FromArrays(
                     *offsets.Finish().ValueOrDie(), *child)
                     .ValueOrDie();
    auto selected = lists->Slice(1);
    auto slice = ValidateArrowList(
        static_cast<const arrow::LargeListArray&>(*selected), nullptr);
    EXPECT_EQ(slice.first, 1);
    EXPECT_EQ(slice.values->length(), 1);
    EXPECT_NO_THROW(
        ValidateArrowValues(*slice.values, ArrowKeyType<Utf8>(), nullptr));
    EXPECT_THROW(ValidateArrowValues(*child, ArrowKeyType<Utf8>(), nullptr),
                 milvus::SegcoreError);
}

TEST(ArrowInput, AcceptsLargeOffsetsOnlyForTheSameKeyType) {
    EXPECT_TRUE(
        MatchesArrowType(arrow::Type::LARGE_STRING, ArrowKeyType<Utf8>()));
    EXPECT_TRUE(
        MatchesArrowType(arrow::Type::LARGE_BINARY, ArrowKeyType<Bytes>()));
    EXPECT_FALSE(
        MatchesArrowType(arrow::Type::LARGE_STRING, ArrowKeyType<Bytes>()));
    EXPECT_FALSE(
        MatchesArrowType(arrow::Type::UINT32, ArrowKeyType<int32_t>()));
}

}  // namespace
}  // namespace avocet::internal
