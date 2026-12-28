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
#include <limits>

#include "common/Json.h"
#include "expr/ITypeExpr.h"

namespace milvus {
namespace {
JsonPath
KeyPath(std::string key) {
    return JsonPath(JsonPath::Steps{std::move(key)});
}
}  // namespace

TEST(TypedJsonPathTest, ContainerConstraintsPreserveKeyMatching) {
    Json object(simdjson::padded_string(std::string(
        R"({"a":{"1":7},"\u0062":[8],"a/b":{"~":[9]},"":10,"a][b":11,"a\"b":12})")));
    Json array(simdjson::padded_string(std::string(R"({"a":[0,7]})")));
    JsonPath key(JsonPath::Steps{std::string("a"), std::string("1")});
    JsonPath index(JsonPath::Steps{std::string("a"), int64_t{1}});
    EXPECT_EQ(object.at<int64_t>(key).value(), 7);
    EXPECT_TRUE(object.at<int64_t>(index).error());
    EXPECT_EQ(array.at<int64_t>(index).value(), 7);
    EXPECT_TRUE(array.at<int64_t>(key).error());
    JsonPath escaped(JsonPath::Steps{std::string("b"), int64_t{0}});
    EXPECT_TRUE(object.at<int64_t>(escaped).error());
    EXPECT_TRUE(object.at<int64_t>("/b/0").error());
    // Mixed-value contains uses the DOM reader; preserve its legacy behavior.
    EXPECT_EQ(object.array_at(KeyPath("b")).value().at(0).get_int64().value(),
              8);
    EXPECT_EQ(object.array_at("/b").value().at(0).get_int64().value(), 8);
    EXPECT_EQ(object
                  .at<int64_t>(JsonPath(JsonPath::Steps{
                      std::string("a/b"), std::string("~"), int64_t{0}}))
                  .value(),
              9);
    EXPECT_EQ(object.at<int64_t>(KeyPath("")).value(), 10);
    EXPECT_EQ(object.at<int64_t>(KeyPath("a][b")).value(), 11);
    EXPECT_TRUE(object.at<int64_t>(KeyPath("a\"b")).error());
    EXPECT_EQ(object.at<int64_t>(KeyPath(R"(a\"b)")).value(), 12);
    EXPECT_TRUE(array
                    .at<int64_t>(JsonPath(JsonPath::Steps{
                        std::string("a"), std::numeric_limits<int64_t>::max()}))
                    .error());
    EXPECT_EQ(object.at<int64_t>("/a/1").value(), 7);
    EXPECT_EQ(array.at<int64_t>("/a/1").value(), 7);
}

TEST(TypedJsonPathTest, ExistingLeafEmptinessContract) {
    for (const auto& value : {"null", "{}", "[]", "[null]", "{\"x\":[]}"}) {
        Json json(
            simdjson::padded_string("{\"a\":" + std::string(value) + "}"));
        EXPECT_FALSE(json.exist(KeyPath("a"))) << value;
    }
    for (const auto& value : {"0", "false", "\"\"", "[0]", "{\"x\":false}"}) {
        Json json(
            simdjson::padded_string("{\"a\":" + std::string(value) + "}"));
        EXPECT_TRUE(json.exist(KeyPath("a"))) << value;
    }
}

TEST(TypedJsonPathTest, CanonicalIdentityAndLegacyIndexWhitelist) {
    auto key = KeyPath("1");
    JsonPath index(JsonPath::Steps{int64_t{1}});
    JsonPath legacy(std::vector<std::string>{"1"});
    EXPECT_NE(key.Identity(), index.Identity());
    EXPECT_NE(key.Identity(), legacy.Identity());
    EXPECT_NE(index.Identity(), legacy.Identity());
    EXPECT_FALSE(key.CanUseLegacyIndex());
    EXPECT_FALSE(index.CanUseLegacyIndex());
    for (const auto& key : {"a", "01", "-1", "+1", "", "a/b", "~"}) {
        EXPECT_TRUE(KeyPath(key).CanUseLegacyIndex()) << key;
    }
    EXPECT_FALSE(KeyPath("999999999999999999999999999").CanUseLegacyIndex());
    expr::ColumnInfo a(FieldId(101), DataType::JSON, {"a"});
    expr::ColumnInfo b(FieldId(101), DataType::JSON, {"a", "b"});
    EXPECT_FALSE(a == b);
    EXPECT_FALSE(b == a);
}

TEST(TypedJsonPathTest, RejectMalformedProtocol) {
    proto::plan::ColumnInfo col;
    col.set_data_type(proto::schema::DataType::JSON);
    col.mutable_access_path();
    EXPECT_THROW(expr::ColumnInfo{col}, SegcoreError);
    auto* step = col.mutable_access_path()->add_steps();
    EXPECT_THROW(expr::ColumnInfo{col}, SegcoreError);
    step->set_array_index(-1);
    EXPECT_THROW(expr::ColumnInfo{col}, SegcoreError);
    step->set_array_index(0);
    EXPECT_NO_THROW(expr::ColumnInfo{col});
    col.add_nested_path("0");
    EXPECT_THROW(expr::ColumnInfo{col}, SegcoreError);
    col.clear_nested_path();
    col.set_data_type(proto::schema::DataType::Array);
    EXPECT_THROW(expr::ColumnInfo{col}, SegcoreError);
}

}  // namespace milvus
