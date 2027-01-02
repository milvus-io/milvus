// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "row_validity.h"

#include <algorithm>
#include <array>
#include <string>

#include <gtest/gtest.h>

#include "avocet/component.h"
#include "common/EasyAssert.h"
#include "file_key.h"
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
    auto decoded = DecodeValidity(output.GetData(), 0);
    ASSERT_TRUE(decoded);
    EXPECT_EQ(decoded->View().RowCount(), 0);
    EXPECT_TRUE(decoded->View().DenseBitmap().empty());
}

TEST(ValidityEncoding, DecodesAndValidatesEncodedPayload) {
    milvus::MemoryOutputStream output;
    std::array<uint8_t, 2> bitmap{0b10101010, 0b11111101};
    const auto view = ValidityView::Create(bitmap, 10).value();
    EncodeValidity(output, view, nullptr);

    const auto span = output.GetData();
    const std::vector<uint8_t> bytes(span.begin(), span.end());
    ASSERT_EQ(bytes.size(), 18u);
    auto decoded = DecodeValidity(bytes, 10);
    ASSERT_TRUE(decoded);
    EXPECT_EQ(decoded->View().RowCount(), 10);
    EXPECT_FALSE(decoded->View().IsValid(0).value());
    EXPECT_TRUE(decoded->View().IsValid(1).value());
    EXPECT_TRUE(decoded->View().IsValid(8).value());
    EXPECT_FALSE(decoded->View().IsValid(9).value());
    EXPECT_EQ(decoded->View().DenseBitmap().back(), 0b00000001);

    // Truncated header.
    EXPECT_THROW((void)DecodeValidity(std::span(bytes).first(15), 10),
                 milvus::SegcoreError);
    // Row count mismatch.
    EXPECT_THROW((void)DecodeValidity(bytes, 11), milvus::SegcoreError);
    // Bad version byte.
    auto bad_header = bytes;
    bad_header[7] = 2;
    EXPECT_THROW((void)DecodeValidity(bad_header, 10), milvus::SegcoreError);
    // Non-zero tail padding bits.
    auto dirty_tail = bytes;
    dirty_tail.at(17) |= 0x80;
    EXPECT_THROW((void)DecodeValidity(dirty_tail, 10), milvus::SegcoreError);
    // Wrong bitmap byte length.
    auto trailing = bytes;
    trailing.push_back(0);
    EXPECT_THROW((void)DecodeValidity(trailing, 10), milvus::SegcoreError);
}

TEST(FileKeyAccess, ExposesExactKeyBytesInternally) {
    const std::string raw("01234567\0abcdefg", 16);
    auto key = FileKey::FromBytes(raw).value();
    const auto bytes = FileKey::Access::Bytes(*key);
    ASSERT_EQ(bytes.size(), 16);
    EXPECT_TRUE(std::ranges::equal(
        bytes,
        std::span<const uint8_t>(
            reinterpret_cast<const uint8_t*>(raw.data()), raw.size())));
}

}  // namespace
}  // namespace avocet::internal
