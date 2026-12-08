// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "properties_convert.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <optional>
#include <string_view>

namespace avocet::detail {
namespace {

TEST(AvocetPropertiesConvert, IntegerConsumesWholeValueAndChecksRange) {
    EXPECT_EQ(ParseInteger<int32_t>("-2147483648"),
              std::numeric_limits<int32_t>::min());
    EXPECT_EQ(ParseInteger<uint64_t>("18446744073709551615"),
              std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(ParseInteger<uint64_t>("0"), 0);
    EXPECT_EQ(ParseInteger<int32_t>(std::string_view{}), std::nullopt);
    for (const std::string_view input :
         {"42bytes", " 42", "42 ", "+42", "2147483648", "-2147483649"}) {
        EXPECT_EQ(ParseInteger<int32_t>(input), std::nullopt) << input;
    }
    EXPECT_EQ(ParseInteger<uint64_t>("-1"), std::nullopt);
    EXPECT_EQ(ParseInteger<uint64_t>("18446744073709551616"), std::nullopt);
}

TEST(AvocetPropertiesConvert, BooleanUsesExactLiterals) {
    EXPECT_EQ(ParseBool("true"), true);
    EXPECT_EQ(ParseBool("false"), false);
    for (const std::string_view input : {"", "1", "0", "TRUE", "true "}) {
        EXPECT_EQ(ParseBool(input), std::nullopt) << input;
    }
}

}  // namespace
}  // namespace avocet::detail
