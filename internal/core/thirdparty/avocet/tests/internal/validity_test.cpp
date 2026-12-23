// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "row_validity.h"

#include <algorithm>
#include <array>

#include <gtest/gtest.h>

#include "avocet/component_sink.h"
#include "filemanager/impl/MemoryOutputStream.h"

namespace avocet::internal {
namespace {

TEST(ValidityEncoding, AcceptsAnIndependentFamilySlot) {
    enum class Field { Nullability = 11 };
    milvus::MemoryOutputStream output;
    const ComponentSink<Field> sink = [&](Field field, const auto& produce) {
        EXPECT_EQ(field, Field::Nullability);
        produce(output);
    };
    std::array<uint8_t, 33> bitmap{};
    bitmap[0] = 0x55;
    bitmap.back() = 0xff;
    const auto view = ValidityView::Create(bitmap, 257).value();
    WriteComponent(
        sink,
        Field::Nullability,
        [&](auto& out) { EncodeValidity(out, view, nullptr); },
        nullptr);

    std::array<uint8_t, 49> expected{
        'A', 'V', 'V', 'A', 'L', 'I', 'D', 1, 1, 1};
    expected[16] = 0x55;
    expected.back() = 1;
    EXPECT_TRUE(std::ranges::equal(expected, output.GetData()));
    EXPECT_EQ(bitmap.back(), 0xff);
}

TEST(ValidityEncoding, EmptyBitmapStillHasAHeader) {
    milvus::MemoryOutputStream output;
    EncodeValidity(output, ValidityView::Create({}, 0).value(), nullptr);
    const std::array<uint8_t, 16> expected{
        'A', 'V', 'V', 'A', 'L', 'I', 'D', 1};
    EXPECT_TRUE(std::ranges::equal(expected, output.GetData()));
}

}  // namespace
}  // namespace avocet::internal
