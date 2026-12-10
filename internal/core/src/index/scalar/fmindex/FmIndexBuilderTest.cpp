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

#include <array>
#include <string>
#include <string_view>
#include <utility>

#include "index/Families.h"
#include "index/Meta.h"
#include "index/contracts/Registry.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/scalar/fmindex/FmIndexBuilder.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/ScalarTestData.h"

namespace milvus::index::test {
namespace {

using StringBuilder = BuilderRegistry<ScalarBuildInput<std::string_view>>;

TEST(FmIndexBuilderTest, RejectsInvalidNumericParametersWithInputCode) {
    const std::array<Config, 7> bad_values = {Config("abc"),
                                              Config("3"),
                                              Config("257"),
                                              Config("8junk"),
                                              Config(-1),
                                              Config(8.5),
                                              Config(true)};
    for (const auto& value : bad_values) {
        SCOPED_TRACE(value.dump());
        const Config params = {{FM_SA_SAMPLE_RATE, value}};
        ExpectSegcoreError(ErrorCode::InvalidParameter, [&] {
            static_cast<void>(
                StringBuilder::Instance().Create(families::kFmIndex, params));
        });
    }
    for (const auto& value : {Config("abc"),
                              Config("4"),
                              Config("24"),
                              Config("256"),
                              Config("64junk"),
                              Config(-1),
                              Config(64.5),
                              Config(false)}) {
        SCOPED_TRACE(value.dump());
        const Config params = {{FM_BLOCK_BYTES, value}};
        ExpectSegcoreError(ErrorCode::InvalidParameter, [&] {
            static_cast<void>(
                StringBuilder::Instance().Create(families::kFmIndex, params));
        });
    }
}

TEST(FmIndexBuilderTest, ConstructorRejectsInvalidNumericParameters) {
    for (const auto params : {FmIndexBuildParams{.sa_sample_rate = 3},
                              FmIndexBuildParams{.sa_sample_rate = 257},
                              FmIndexBuildParams{.block_bytes = 24},
                              FmIndexBuildParams{.block_bytes = 256}}) {
        ExpectSegcoreError(ErrorCode::InvalidParameter,
                           [&] { static_cast<void>(FmIndexBuilder(params)); });
    }
}

TEST(FmIndexBuilderTest, NonNullableRejectsNullInLaterBatch) {
    ScalarTestData<std::string_view> data({"", "invalid"});
    data.batch_sizes = {1, 1};
    data.validity.reset(1);
    const ScalarTestInput<std::string_view> input(data);
    FmIndexBuilder builder({});
    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { std::move(builder).Build(input.View()); });
}

TEST(FmIndexBuilderTest, TextArtifactOwnsMultiBatchInputAfterBuild) {
    BackendCatalog catalog;
    catalog.Add<std::string_view>({.name = "FmIndexText",
                                   .family = families::kFmIndex,
                                   .nullable = true,
                                   .field_type = DataType::TEXT,
                                   .value_type = DataType::TEXT});
    const auto& backend = catalog.Get<std::string_view>("FmIndexText");
    auto artifact = [&] {
        ScalarTestData<std::string_view> data({"",
                                               "ignored",
                                               std::string(64, 'a') + "雪",
                                               std::string("x\0y", 3)});
        data.batch_sizes = {1, 0, 3};
        data.validity.reset(1);
        const ScalarTestInput<std::string_view> input(data);
        return backend.Build(input.View());
    }();
    const auto persisted = SerializeV3(*artifact);
    artifact.reset();
    const auto reader = OpenV3(backend, persisted, {.row_count = 4});
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(reader->ValueType(), DataType::TEXT);
    const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
    ASSERT_NE(nulls, nullptr);
    const auto bitmap = nulls->IsNull();
    ASSERT_EQ(bitmap.size(), 4);
    EXPECT_EQ(bitmap.count(), 1);
    EXPECT_TRUE(bitmap[1]);
    const auto* pattern =
        dynamic_cast<const IPatternMatchReader*>(reader.get());
    ASSERT_NE(pattern, nullptr);
    const auto utf8 = pattern->PatternMatch("雪", PatternOp::PostfixMatch);
    ASSERT_EQ(utf8.size(), 4);
    EXPECT_EQ(utf8.count(), 1);
    EXPECT_TRUE(utf8[2]);
    const auto binary = pattern->PatternMatch(std::string_view("\0y", 2),
                                              PatternOp::InnerMatch);
    ASSERT_EQ(binary.size(), 4);
    EXPECT_EQ(binary.count(), 1);
    EXPECT_TRUE(binary[3]);
}

TEST(FmIndexBuilderTest, AcceptsBoundariesAndLeadingPlusThenBuilds) {
    for (const auto& sample : {"4", "+8", "256"}) {
        for (const auto& block : {"8", "+64", "128"}) {
            SCOPED_TRACE(std::string(sample) + "/" + block);
            const Config params = {{FM_SA_SAMPLE_RATE, sample},
                                   {FM_BLOCK_BYTES, block}};
            auto builder =
                StringBuilder::Instance().Create(families::kFmIndex, params);
            ASSERT_NE(builder, nullptr);
            ScalarTestData<std::string_view> data({"alpha", "beta"});
            data.validity_present = false;
            const ScalarTestInput<std::string_view> input(data);
            auto artifact = std::move(*builder).Build(input.View());
            ASSERT_NE(artifact, nullptr);
            const auto& backend = ScalarReaderBackends().Get<std::string_view>(
                "FmIndexVarcharNonNull");
            auto reader = backend.Open(std::move(artifact), {.row_count = 2});
            ASSERT_NE(reader, nullptr);
            const auto* pattern =
                dynamic_cast<const IPatternMatchReader*>(reader.get());
            ASSERT_NE(pattern, nullptr);
            const auto hits =
                pattern->PatternMatch("alp", PatternOp::PrefixMatch);
            ASSERT_EQ(hits.size(), 2);
            EXPECT_TRUE(hits[0]);
            EXPECT_FALSE(hits[1]);
        }
    }
}

}  // namespace
}  // namespace milvus::index::test
