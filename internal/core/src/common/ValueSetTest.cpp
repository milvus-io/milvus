// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
#include <gtest/gtest.h>

#include <algorithm>
#include <barrier>
#include <cstdint>
#include <future>
#include <memory>
#include <numeric>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/ValueSet.h"

namespace milvus {
namespace {

// Encoded by pkg/util/valueset; see TestGolden there.
constexpr std::string_view kGoldenInt64 =
    "4d565331010001000300000000000000180000000000000000000000"
    "00000000ffffffffffffffff00000000000000000700000000000000";
constexpr std::string_view kGoldenString =
    "4d565331010002000300000000000000130000000000000000000000"
    "0000000061626200000000000000000100000003000000";

std::string
FromHex(std::string_view hex) {
    std::string bytes;
    for (size_t i = 0; i < hex.size(); i += 2) {
        bytes.push_back(static_cast<char>(
            std::stoi(std::string(hex.substr(i, 2)), nullptr, 16)));
    }
    return bytes;
}

std::shared_ptr<const ValueSet>
Parse(std::string blob) {
    return ValueSet::Parse(
        std::make_shared<const std::string>(std::move(blob)));
}

TEST(ValueSetTest, DecodesInt64) {
    auto set = Parse(FromHex(kGoldenInt64));
    EXPECT_EQ(set->type(), ValueSet::Type::Int64);
    EXPECT_EQ(set->size(), 3);
    EXPECT_EQ(set->ints(), (std::vector<int64_t>{-1, 0, 7}));
    EXPECT_TRUE(set->Int64Hash(1)->contains(-1));
    EXPECT_FALSE(set->Int64Hash(1)->contains(1));
}

TEST(ValueSetTest, DecodesStrings) {
    auto set = Parse(FromHex(kGoldenString));
    EXPECT_EQ(set->type(), ValueSet::Type::String);
    EXPECT_EQ(set->size(), 3);
    const auto& values = set->strings();
    ASSERT_EQ(values.size(), 3);
    EXPECT_EQ(values[0], "");
    EXPECT_EQ(values[1], "a");
    EXPECT_EQ(values[2], "bb");
    EXPECT_TRUE(set->StringHash(1)->contains(""));
    EXPECT_TRUE(set->StringHash(1)->contains("bb"));
    EXPECT_FALSE(set->StringHash(1)->contains("b"));
}

template <typename T>
std::string
Bytes(const std::vector<T>& values) {
    return {reinterpret_cast<const char*>(values.data()),
            values.size() * sizeof(T)};
}

// A blob whose body length is right.
std::string
Blob(uint16_t type, uint64_t count, const std::string& body) {
    return "MVS1" + Bytes<uint16_t>({1, type}) +
           Bytes<uint64_t>({count, body.size(), 0}) + body;
}

std::string
Ints(uint64_t count, const std::vector<int64_t>& values) {
    return Blob(1, count, Bytes(values));
}

std::string
Strings(uint64_t count,
        const std::string& bytes,
        const std::vector<uint32_t>& offsets) {
    return Blob(2, count, bytes + Bytes(offsets));
}

// A boost filter tests a few rows per segment. The hash table of a large set
// would take far longer to build than that.
TEST(ValueSetTest, BuildsHashTableOnceItPaysOff) {
    std::vector<int64_t> values(3200);
    std::iota(values.begin(), values.end(), 0);
    auto set = Parse(Ints(values.size(), values));
    EXPECT_EQ(set->Int64Hash(60), nullptr);
    // Rows that may come later are not counted as tested.
    EXPECT_EQ(set->Int64Hash(20, 19), nullptr);
    EXPECT_EQ(set->Int64Hash(10, 9), nullptr);
    const auto* table = set->Int64Hash(1, 9);
    ASSERT_NE(table, nullptr);
    EXPECT_EQ(table->size(), values.size());
    // From then on everyone gets it. The data would move if it were built again.
    const auto* data = table->values().data();
    EXPECT_EQ(set->Int64Hash(1)->values().data(), data);

    std::string bytes;
    std::vector<uint32_t> offsets{0};
    for (int i = 1000; i < 4200; ++i) {
        bytes += std::to_string(i);
        offsets.push_back(bytes.size());
    }
    set = Parse(Strings(3200, bytes, offsets));
    EXPECT_EQ(set->StringHash(99), nullptr);
    ASSERT_NE(set->StringHash(1), nullptr);
    EXPECT_EQ(set->StringHash(0)->size(), 3200);
}

TEST(ValueSetTest, StringHashReusesSortedStorage) {
    const auto set = Parse(Strings(3, std::string("a\0bz", 4), {0, 0, 3, 4}));
    const auto* data = set->strings().data();
    const auto* table = set->StringHash(1);
    ASSERT_NE(table, nullptr);
    EXPECT_EQ(table->values().data(), data);
    EXPECT_EQ(set->strings().data(), data);
    ASSERT_EQ(set->size(), 3);
    EXPECT_EQ(set->strings()[0], "");
    EXPECT_EQ(set->strings()[1], std::string_view("a\0b", 3));
    EXPECT_EQ(set->strings()[2], "z");
    EXPECT_TRUE(table->contains(""));
    EXPECT_TRUE(table->contains(std::string_view("a\0b", 3)));
    EXPECT_FALSE(table->contains("a"));
    EXPECT_EQ(set->StringHash(0), table);
}

// One segment can still be using the sorted values when another builds
// the hash table. Neither the storage nor its order may change.
TEST(ValueSetTest, SortedReadersOverlapStringHashBuild) {
    std::string bytes;
    std::vector<uint32_t> offsets{0};
    for (int i = 10000; i < 20000; ++i) {
        bytes += std::to_string(i);
        offsets.push_back(bytes.size());
    }
    const auto set = Parse(Strings(10000, bytes, offsets));
    EXPECT_EQ(set->StringHash(1), nullptr);
    const auto* data = set->strings().data();
    constexpr int kReaders = 4;
    std::barrier start(kReaders + 1);
    std::vector<std::future<const ValueSet::StringTable*>> readers;
    for (int i = 0; i < kReaders; ++i) {
        readers.push_back(std::async(std::launch::async, [&, i] {
            const auto& values = set->strings();
            start.arrive_and_wait();
            for (int j = i; j < 10000; j += kReaders) {
                EXPECT_TRUE(std::binary_search(
                    values.begin(), values.end(), std::to_string(10000 + j)));
            }
            const auto* table = set->StringHash(10000);
            EXPECT_EQ(values.data(), data);
            EXPECT_EQ(set->strings().data(), data);
            EXPECT_EQ(set->strings().size(), 10000);
            return table;
        }));
    }
    start.arrive_and_wait();
    const auto* table = set->StringHash(10000);
    ASSERT_NE(table, nullptr);
    for (auto& reader : readers) {
        EXPECT_EQ(reader.get(), table);
    }
    EXPECT_EQ(table->values().data(), data);
    EXPECT_EQ(set->strings().size(), 10000);
}

// The segments of a query run in parallel and share the set.
TEST(ValueSetTest, ThreadsShareTheHashTable) {
    std::vector<int64_t> values(100000);
    std::iota(values.begin(), values.end(), 0);
    const auto set = Parse(Ints(values.size(), values));
    std::vector<std::future<const int64_t*>> seen;
    for (int64_t thread = 0; thread < 8; ++thread) {
        seen.push_back(std::async(std::launch::async, [&, thread] {
            const ValueSet::Int64Table* table = nullptr;
            while (table == nullptr) {
                table = set->Int64Hash(100);
            }
            EXPECT_TRUE(table->contains(thread * 10000));
            EXPECT_FALSE(table->contains(-1 - thread));
            return table->values().data();
        }));
    }
    const auto* data = set->Int64Hash(values.size())->values().data();
    for (auto& other : seen) {
        EXPECT_EQ(other.get(), data);
    }
}

TEST(ValueSetTest, RejectsMalformedBlobs) {
    const auto valid = Ints(2, {1, 2});
    EXPECT_NO_THROW(Parse(valid));
    EXPECT_NO_THROW(Parse(Strings(2, "abc", {0, 1, 3})));
    // Bytes are unsigned: a multi-byte character sorts after ASCII.
    EXPECT_NO_THROW(Parse(Strings(2, "z\xc3\xa9", {0, 1, 3})));
    const auto with = [&](size_t at, char byte) {
        auto blob = valid;
        blob[at] = byte;
        return blob;
    };
    struct Case {
        const char* name;
        std::string blob;
        // The check that must reject it; no other one would.
        const char* check;
    };
    const std::vector<Case> cases = {
        {"empty", "", "magic"},
        {"short header", valid.substr(0, 31), "magic"},
        {"magic", with(0, 'X'), "magic"},
        {"version", with(4, 2), "version"},
        {"type", Blob(3, 2, "abc" + Bytes<uint32_t>({0, 1, 3})), "value type"},
        {"body length", with(16, 8), "body length"},
        {"truncated body", valid.substr(0, valid.size() - 1), "body length"},
        {"reserved", with(24, 1), "reserved field"},
        {"int64 count", Ints(3, {1, 2}), "value count"},
        {"part of an int64", Blob(1, 1, std::string(9, 1)), "value count"},
        {"descending int64", Ints(2, {2, 1}), "value order"},
        {"duplicate int64", Ints(2, {5, 5}), "value order"},
        {"no string offset", Blob(2, 0, "ab"), "value count"},
        {"string count", Strings(4, "abc", {0, 0, 1, 3}), "value count"},
        {"string count wraps",
         Strings(uint64_t{1} << 62, "abc", {0, 1, 3}),
         "value count"},
        {"first offset", Strings(2, "abc", {1, 2, 3}), "value offsets"},
        {"offset past the end", Strings(2, "abc", {0, 9, 10}), "value offsets"},
        {"decreasing offset", Strings(3, "adc", {0, 2, 1, 3}), "value offsets"},
        {"unused value bytes", Strings(2, "abc", {0, 1, 2}), "value offsets"},
        {"descending strings", Strings(2, "ba", {0, 1, 2}), "value order"},
        {"duplicate strings", Strings(2, "aa", {0, 1, 2}), "value order"},
        {"signed byte order",
         Strings(2, "\xc3\xa9z", {0, 2, 3}),
         "value order"},
    };
    for (const auto& [name, blob, check] : cases) {
        try {
            Parse(blob);
            ADD_FAILURE() << name << " was accepted";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::UnexpectedError)
                << name;
            EXPECT_NE(std::string_view(error.what()).find(check),
                      std::string_view::npos)
                << name << ": " << error.what();
        }
    }
}

}  // namespace
}  // namespace milvus
