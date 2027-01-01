// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>

#include <map>
#include <string>
#include <string_view>
#include <vector>

#include "common/EasyAssert.h"
#include "exec/operator/JsonSortKey.h"

namespace milvus::exec {
namespace {

std::string
NumberKey(std::string_view token) {
    std::string key;
    EXPECT_TRUE(AppendJsonNumberSortKey(token, key)) << token;
    return key;
}

std::map<size_t, std::string>
ReadKeys(JsonSortKeyReader& reader, std::string_view json) {
    std::map<size_t, std::string> keys;
    reader.Read(json, [&](size_t path, std::string&& key) {
        keys[path] = std::move(key);
    });
    return keys;
}

template <typename Function>
void
ExpectDataFormatBroken(Function&& function, std::string_view input) {
    try {
        function();
        FAIL() << "accepted: " << input;
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken) << input;
    }
}

}  // namespace

TEST(JsonSortKeyTest, NumbersSortByExactValue) {
    // Strictly ascending. Several neighbours are equal as doubles.
    const std::vector<std::string> ascending = {
        "-1e400",
        "-1.7976931348623157e308",
        "-18446744073709551616",
        "-9223372036854775808",
        "-9007199254740993",
        "-9007199254740992",
        "-123",
        "-12.5",
        "-12",
        "-1.01",
        "-1",
        "-0.5",
        "-0.05",
        "-1e-400",
        "0",
        "1e-400",
        "0.05",
        "0.1",
        "0.10000000000000000001",
        "0.5",
        "1",
        "1.01",
        "2",
        "9.99",
        "10",
        "12",
        "12.5",
        "100",
        "123",
        "9007199254740992",
        "9007199254740992.5",
        "9007199254740993",
        "9223372036854775807",
        "9223372036854775808",
        "18446744073709551615",
        "18446744073709551616",
        "1.7976931348623157e308",
        "1e400",
    };
    for (size_t i = 0; i < ascending.size(); ++i) {
        for (size_t j = 0; j < ascending.size(); ++j) {
            EXPECT_EQ(NumberKey(ascending[i]) < NumberKey(ascending[j]), i < j)
                << ascending[i] << " vs " << ascending[j];
        }
    }
}

TEST(JsonSortKeyTest, EqualNumbersShareOneKey) {
    const std::vector<std::vector<std::string>> groups = {
        {"0", "-0", "0.0", "-0.000", "0e5", "0E-7", "0e99999999999999999999"},
        {"1", "1.0", "1.000", "10e-1", "0.1e1", "0.01E+2", "1 ", "1\r\n"},
        {"-120", "-120.0", "-1.2e2", "-12E1", "-0.12e+3"},
        {"9007199254740993", "9007199254740993.0", "9.007199254740993e15"},
    };
    for (const auto& group : groups) {
        for (const auto& token : group) {
            EXPECT_EQ(NumberKey(token), NumberKey(group[0])) << token;
        }
    }
}

TEST(JsonSortKeyTest, ExponentsAreExactUpToTheBounds) {
    // Ascending magnitudes, from the smallest to the largest exponent.
    const std::vector<std::string> ascending = {
        "1e-2147483649",
        "9e-2147483649",
        "1e-2147483648",
        "1e-400",
        "1e400",
        "9e2147483645",
        "1e2147483646",
        "9.99e2147483646",
    };
    for (size_t i = 0; i + 1 < ascending.size(); ++i) {
        const auto& small = ascending[i];
        const auto& large = ascending[i + 1];
        EXPECT_LT(NumberKey(small), NumberKey(large)) << small;
        EXPECT_LT(NumberKey("-" + large), NumberKey("-" + small)) << small;
    }
    EXPECT_LT(NumberKey("0"), NumberKey(ascending.front()));
    EXPECT_LT(NumberKey("-" + ascending.front()), NumberKey("0"));

    // The bounds hold for the value and not for the exponent in the text.
    EXPECT_EQ(NumberKey("0.1e2147483647"), NumberKey("1e2147483646"));
    EXPECT_EQ(NumberKey("10e-2147483650"), NumberKey("1e-2147483649"));
}

TEST(JsonSortKeyTest, NumbersBeyondTheExponentBoundsHaveNoKey) {
    for (const std::string sign : {"", "-"}) {
        for (const std::string& number : {std::string("1e2147483647"),
                                          std::string("9e2147483647"),
                                          std::string("1e2147483648"),
                                          std::string("0.1e2147483648"),
                                          std::string("9e-2147483650"),
                                          std::string("1e-2147483650"),
                                          "1e" + std::string(200, '9'),
                                          "1e-" + std::string(200, '9')}) {
            std::string key = "unchanged";
            EXPECT_FALSE(AppendJsonNumberSortKey(sign + number, key))
                << sign << number;
            EXPECT_EQ(key, "unchanged") << sign << number;
        }
    }

    // Only a path that is read is checked. The error names it.
    const std::string json = R"({"v":1,"w":1e2147483648})";
    JsonSortKeyReader other({"/v"});
    EXPECT_EQ(ReadKeys(other, json)[0], NumberKey("1"));
    JsonSortKeyReader reader({"/v", "/w"});
    try {
        ReadKeys(reader, json);
        FAIL() << "accepted: " << json;
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::InvalidParameter);
        EXPECT_NE(std::string_view(error.what()).find("JSON path /w"),
                  std::string_view::npos)
            << error.what();
    }
}

TEST(JsonSortKeyTest, MalformedNumbersAreRejected) {
    for (const auto* token : {"",
                              " ",
                              "-",
                              "+1",
                              "01",
                              "-01",
                              "1.",
                              ".5",
                              "1e",
                              "1e+",
                              "1x",
                              "1 2",
                              "0x10",
                              "NaN"}) {
        std::string key;
        ExpectDataFormatBroken(
            [&] { (void)AppendJsonNumberSortKey(token, key); }, token);
    }
}

TEST(JsonSortKeyTest, TypesSortBoolThenNumberThenString) {
    JsonSortKeyReader reader({"/v"});
    const std::vector<std::string> ascending = {
        R"({"v":false})",
        R"({"v":true})",
        R"({"v":-5})",
        R"({"v":0})",
        R"({"v":5})",
        R"({"v":""})",
        R"({"v":"10"})",
        R"({"v":"9"})",
        R"({"v":"a"})",
        R"({"v":"a\u0000"})",
        R"({"v":"ab"})",
        R"({"v":"\u4e2d"})",
    };
    std::string previous;
    for (const auto& json : ascending) {
        auto keys = ReadKeys(reader, json);
        ASSERT_EQ(keys.size(), 1) << json;
        EXPECT_LT(previous, keys[0]) << json;
        previous = keys[0];
    }
    // An escaped string equals the same text written directly.
    EXPECT_EQ(ReadKeys(reader, R"({"v":"\u4e2d"})"),
              ReadKeys(reader, R"({"v":"中"})"));
}

TEST(JsonSortKeyTest, ValuesWithoutAScalarAreNull) {
    JsonSortKeyReader reader({"/a/b"});
    for (const auto* json : {"",
                             "{}",
                             "null",
                             "3",
                             "[1,2]",
                             R"({"a":null})",
                             R"({"a":1})",
                             R"({"a":"b"})",
                             R"({"a":[1]})",
                             R"({"a":{}})",
                             R"({"a":{"c":1}})",
                             R"({"a":{"b":null}})",
                             R"({"a":{"b":{}}})",
                             R"({"a":{"b":{"c":1}}})",
                             R"({"a":{"b":[1]}})"}) {
        EXPECT_TRUE(ReadKeys(reader, json).empty()) << json;
    }
    EXPECT_EQ(ReadKeys(reader, R"({"a":{"b":1}})")[0], NumberKey("1"));
}

TEST(JsonSortKeyTest, ReadsSeveralPathsInAnyOrder) {
    // The order of the paths differs from the order in the document. "/s" is
    // read before "/t", so its decoded text must survive the next read.
    JsonSortKeyReader reader(
        {"/t", "/s", "/missing", "/list/1", "/a~1b/c~0d", "/s"});
    const std::string json =
        R"({"list":[1,2.5],"s":"x\ny","a/b":{"c~d":true},"t":"\u0041"})";
    for (int round = 0; round < 2; ++round) {
        auto keys = ReadKeys(reader, json);
        ASSERT_EQ(keys.size(), 5);
        EXPECT_EQ(keys[0], "sA");
        EXPECT_EQ(keys[1], "sx\ny");
        EXPECT_EQ(keys.count(2), 0);
        EXPECT_EQ(keys[3], NumberKey("2.5"));
        EXPECT_EQ(keys[4], "b1");
        EXPECT_EQ(keys[5], keys[1]);
        // A shorter document must not see bytes of the previous one.
        EXPECT_TRUE(ReadKeys(reader, "{}").empty());
    }
}

TEST(JsonSortKeyTest, CorruptedDocumentsAreRejected) {
    JsonSortKeyReader reader({"/v"});
    for (const auto* json : {R"({"v")",
                             R"({"v":1x})",
                             R"({"v":nul})",
                             R"({"v":tru})",
                             "{\"v\":\"\xff\"}"}) {
        ExpectDataFormatBroken([&] { ReadKeys(reader, json); }, json);
    }
    // The reader stays usable after an error.
    EXPECT_EQ(ReadKeys(reader, R"({"v":7})")[0], NumberKey("7"));
}

}  // namespace milvus::exec
