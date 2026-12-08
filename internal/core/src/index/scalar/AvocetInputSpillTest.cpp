// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "index/test_utils/AvocetTestBackends.h"
#include <gtest/gtest.h>
#include <array>
#include <string_view>

#include "index/Families.h"
#include "index/scalar/ScalarIndexUtils.h"
#include "index/scalar/inverted/InvertedIndexBuilder.h"
#include "index/Meta.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "storage/artifact/LocalDirectory.h"

namespace milvus::index::test {
namespace {
constexpr auto kInputBytes = "avocet_build_input_bytes";
constexpr auto kSpillBytes = "avocet_build_spill_bytes";
const std::array kFamilies = {
    families::kInverted, families::kText, families::kNgram};

TEST(AvocetInputSpillTest, CompleteBuildOptionsRemainStrings) {
    const Config input{{"avocet_backend", "private"},
                       {"private.limit", 42},
                       {"milvus.flag", true}};
    const auto options = AvocetProperties(input);
    EXPECT_EQ(options.size(), input.size());
    EXPECT_EQ(options.at("avocet_backend"), "private");
    EXPECT_EQ(options.at("private.limit"), "42");
    EXPECT_EQ(options.at("milvus.flag"), "true");
    ExpectSegcoreError(InvalidParameter,
                       [&] { (void)AvocetProperties(Config::array()); });
    EXPECT_NO_THROW(ValidateAvocetBackendOptions(input));
    for (const auto key : {"avocet_backend", AVOCET_BUILD_MODE}) {
        ExpectSegcoreError(InvalidParameter, [&] {
            ValidateAvocetBackendOptions({{key, 42}});
        });
    }
}

Config
BuildOptions(std::string_view mode, const std::string& directory) {
    Config result = {
        {FIELD_ID, 101},
        {"field_type", DataType::VARCHAR},
        {"value_type", DataType::VARCHAR},
        {"nested", false},
        {"local_dir", directory},
        {SCALAR_INDEX_ENGINE_VERSION, AVOCET_MINIMUM_SCALAR_INDEX_VERSION},
        {AVOCET_BUILD_MODE, mode},
        {MIN_GRAM, 2},
        {MAX_GRAM, 4}};
    return result;
}

storage::ArtifactPtr
BuildStrings(std::string_view family,
             const Config& params,
             std::span<const std::string_view> values,
             ValidityView validity = {}) {
    auto builder =
        BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance().Create(
            std::string(family), params);
    EXPECT_NE(builder, nullptr);
    const ScalarBuildBatch<std::string_view> batch{values, validity};
    return std::move(*builder).Build({std::span(&batch, 1)});
}

TEST(AvocetInputSpillTest, HostFamiliesEnforceExplicitBudgets) {
    for (const auto family : kFamilies) {
        for (const auto mode : milvus::index::test::AvocetTestBackendIds()) {
            SCOPED_TRACE(std::string(family) + '/' + mode);
            auto root = storage::LocalDirectory::CreateOwned(
                "/tmp", "host-spill-XXXXXX", "Avocet host spill test");
            const std::string_view value = "alpha beta";
            ASSERT_NO_THROW((void)BuildStrings(family,
                                               BuildOptions(mode, root->Path()),
                                               std::span(&value, 1)));
            for (const bool no_input : {false, true}) {
                auto params = BuildOptions(mode, root->Path());
                params[kInputBytes] = no_input ? 0 : 65536;
                params[kSpillBytes] = no_input ? 1048576 : 0;
                ExpectSegcoreError(InsufficientResource, [&] {
                    (void)BuildStrings(family, params, std::span(&value, 1));
                });
                EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
            }
        }
    }
}

TEST(AvocetInputSpillTest, SpillPreservesComponentsAndNullRows) {
    for (const auto family : kFamilies) {
        std::vector<std::string> owned;
        owned.reserve(128);
        for (size_t i = 0; i < 128; ++i) {
            auto value = "alpha beta term" + std::to_string(i % 31);
            owned.push_back(std::move(value));
        }
        std::vector<std::string_view> values(owned.begin(), owned.end());
        std::array<bool, 128> valid;
        for (size_t i = 0; i < valid.size(); ++i) valid[i] = i % 5 != 0;
        const auto validity = ValidityView::FromExpanded(valid.data());
        for (const auto mode : milvus::index::test::AvocetTestBackendIds()) {
            SCOPED_TRACE(std::string(family) + '/' + mode);
            auto root = storage::LocalDirectory::CreateOwned(
                "/tmp", "host-spill-XXXXXX", "Avocet host spill test");
            auto params = BuildOptions(mode, root->Path());
            const auto expected =
                SerializeV3(*BuildStrings(family, params, values, validity));
            params[kInputBytes] = 512;
            params[kSpillBytes] = 1024;
            ExpectSegcoreError(InsufficientResource, [&] {
                (void)BuildStrings(family, params, values, validity);
            });
            EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
            for (const auto budget : {512, 65536}) {
                params[kInputBytes] = std::to_string(budget);
                params[kSpillBytes] = "16777216";
                const auto actual = SerializeV3(
                    *BuildStrings(family, params, values, validity));
                EXPECT_EQ(actual.entries, expected.entries);
                EXPECT_EQ(actual.metadata, expected.metadata);
                EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
            }
            params[kInputBytes] = 0;
            params[kSpillBytes] = 0;
            ASSERT_NO_THROW((void)BuildStrings(family, params, {}));
            valid.fill(false);
            ASSERT_NO_THROW(
                (void)BuildStrings(family, params, values, validity));
            for (size_t i = 0; i < valid.size(); ++i) valid[i] = i % 5 != 0;
            EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
        }
    }
}

TEST(AvocetInputSpillTest, NestedStringsPreserveElementCoordinates) {
    const std::array<std::string_view, 5> values = {
        "alpha", "beta", "", "alpha", "null"};
    // Nested validity belongs to the outer column projection.
    const bool valid[] = {true, true, true, true, true};
    for (const auto mode : milvus::index::test::AvocetTestBackendIds()) {
        auto root = storage::LocalDirectory::CreateOwned(
            "/tmp", "host-spill-XXXXXX", "Avocet host spill test");
        auto params = BuildOptions(mode, root->Path());
        params["field_type"] = DataType::ARRAY;
        params["element_type"] = DataType::VARCHAR;
        params["nested"] = true;
        const auto build = [&] {
            return SerializeV3(
                *BuildStrings(families::kInverted,
                              params,
                              values,
                              ValidityView::FromExpanded(valid)));
        };
        const auto expected = build();
        params[kInputBytes] = 64;
        params[kSpillBytes] = 65536;
        const auto actual = build();
        EXPECT_EQ(actual.entries, expected.entries);
        EXPECT_EQ(actual.metadata, expected.metadata);
        EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
    }
}

template <class T>
class AvocetNumericSpillTest : public testing::Test {};
using NumericTypes =
    testing::Types<bool, int8_t, int16_t, int32_t, int64_t, float, double>;
TYPED_TEST_SUITE(AvocetNumericSpillTest, NumericTypes);
TYPED_TEST(AvocetNumericSpillTest, BudgetsPreserveArtifactsAndNullRows) {
    std::array<TypeParam, 129> values;
    std::array<bool, 129> valid;
    for (size_t i = 0; i < values.size(); ++i) {
        values[i] = static_cast<TypeParam>(i % 17);
        valid[i] = i % 5 != 0;
    }
    for (const auto mode : milvus::index::test::AvocetTestBackendIds()) {
        SCOPED_TRACE(mode);
        auto root = storage::LocalDirectory::CreateOwned(
            "/tmp", "numeric-spill-XXXXXX", "numeric host spill");
        auto params = BuildOptions(mode, root->Path());
        params["field_type"] = params["value_type"] = CppDataType<TypeParam>();
        const auto build = [&] {
            auto builder =
                BuilderRegistry<ScalarBuildInput<TypeParam>>::Instance().Create(
                    families::kInverted, params);
            const ScalarBuildBatch<TypeParam> batch{
                values, ValidityView::FromExpanded(valid.data())};
            return SerializeV3(
                *std::move(*builder).Build({std::span(&batch, 1)}));
        };
        const auto expected = build();
        for (const auto budget : {16, 65536}) {
            params[kInputBytes] = budget;
            params[kSpillBytes] = 16777216;
            const auto actual = build();
            EXPECT_EQ(actual.entries, expected.entries);
            EXPECT_EQ(actual.metadata, expected.metadata);
            EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
        }
        for (const bool no_input : {false, true}) {
            params[kInputBytes] = no_input ? 0 : 65536;
            params[kSpillBytes] = no_input ? 16777216 : 0;
            ExpectSegcoreError(InsufficientResource, [&] { (void)build(); });
            EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
        }
        params[kInputBytes] = params[kSpillBytes] = 0;
        valid.fill(false);
        EXPECT_NO_THROW((void)build());
        EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
        for (size_t i = 0; i < valid.size(); ++i) valid[i] = i % 5 != 0;
    }
}

TEST(AvocetInputSpillTest, RejectsInvalidOrUnsupportedOptions) {
    auto root = storage::LocalDirectory::CreateOwned(
        "/tmp", "host-spill-XXXXXX", "Avocet host spill test");
    const std::vector<Config> invalid = {nullptr,
                                         true,
                                         -1,
                                         1.5,
                                         "",
                                         " 1",
                                         "1 ",
                                         "+1",
                                         "-1",
                                         "1.5",
                                         "9223372036854775808",
                                         UINT64_MAX};
    for (const auto family : kFamilies) {
        SCOPED_TRACE(std::string(family));
        auto create = [&](const Config& params) {
            return BuilderRegistry<
                       ScalarBuildInput<std::string_view>>::Instance()
                .Create(std::string(family), params);
        };
        for (const auto key : {kInputBytes, kSpillBytes}) {
            auto params = BuildOptions("resident", root->Path());
            params[key] = 100;
            ExpectSegcoreError(InvalidParameter, [&] { (void)create(params); });
            for (const auto& value : invalid) {
                params[kInputBytes] = 65536;
                params[kSpillBytes] = 1048576;
                params[key] = value;
                SCOPED_TRACE(std::string(key) + '=' + value.dump());
                ExpectSegcoreError(InvalidParameter,
                                   [&] { (void)create(params); });
            }
        }
        auto params = BuildOptions("resident", root->Path());
        params[kInputBytes] = 65536;
        params[kSpillBytes] = 1048576;
        params[SCALAR_INDEX_ENGINE_VERSION] = 5;
        params.erase(AVOCET_BUILD_MODE);
        ExpectSegcoreError(Unsupported, [&] { (void)create(params); });
        params[SCALAR_INDEX_ENGINE_VERSION] = 6;
        params["local_dir"] = "";
        ExpectSegcoreError(Unsupported, [&] { (void)create(params); });
        EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
    }
    InvertedBuildParams numeric{
        .field_name = "101",
        .field_type = DataType::INT64,
        .value_type = DataType::INT64,
        .local_dir = root->Path(),
        .scalar_version = 6,
        .avocet_input_spill = AvocetInputSpill{65536, 1048576}};
    for (int version : {0, 3, 5}) {
        numeric.scalar_version = version;
        ExpectSegcoreError(Unsupported, [&] {
            InvertedIndexBuilder<int64_t> builder(numeric);
        });
    }
    numeric.scalar_version = 6;
    EXPECT_NO_THROW({ InvertedIndexBuilder<int64_t> builder(numeric); });
    numeric.field_type = numeric.value_type = DataType::VARCHAR;
    for (const auto budget : {AvocetInputSpill{SIZE_MAX, 1048576},
                              AvocetInputSpill{65536, UINT64_MAX}}) {
        numeric.avocet_input_spill = budget;
        ExpectSegcoreError(InvalidParameter, [&] {
            InvertedIndexBuilder<std::string_view> builder(numeric);
        });
    }
}
}  // namespace
}  // namespace milvus::index::test
