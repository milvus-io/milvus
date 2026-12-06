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

#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "common/Types.h"
#include "index/Families.h"
#include "index/IndexTypeAdapter.h"
#include "index/Meta.h"
#include "index/contracts/Registry.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/scalar/bsi/BitSlicedIndex.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/ScalarReaderFactory.h"
#include "index/test_utils/ScalarTestData.h"

// The "bsi" family as the index type adapter and the registries expose it:
// which fields the "BSI" index type is routed for, which parameters the
// builder and the loader accept, and that an index loaded through
// LoaderRegistry answers through the query contracts. That the answers are
// right for every predicate is covered by the shared reader contract tests,
// which run over the Bsi* profiles in ScalarReaderBackends.cpp.

namespace milvus::index::test {
namespace {

Config
OneType(const char* key, DataType type) {
    return {{key, static_cast<int32_t>(type)}};
}

// Rows 0..8 hold 10, 20, ..., 90; rows 3 and 8 are NULL if `nullable`.
template <typename T>
ScalarTestData<T>
NineRows(bool nullable) {
    ScalarTestData<T> data({10, 20, 30, 40, 50, 60, 70, 80, 90});
    if (nullable) {
        data.validity.reset(3);
        data.validity.reset(8);
    } else {
        data.validity_present = false;
    }
    return data;
}

template <typename T>
TestArtifactData
SerializedNineRows(const ReaderBackend& backend) {
    const auto data = NineRows<T>(backend.Nullable());
    const ScalarTestInput<T> input(data);
    return SerializeV3(*backend.Build(input.View()));
}

// The "BSI" index type selects the family on the four signed integer field
// types and names the packed file after it.
TEST(BitSlicedIndexFamilyTest, AdapterRoutesTheBsiIndexType) {
    for (const auto type :
         {DataType::INT8, DataType::INT16, DataType::INT32, DataType::INT64}) {
        SCOPED_TRACE(static_cast<int>(type));
        const auto adapted =
            AdaptIndexType({.index_type = BSI_INDEX_TYPE, .field_type = type});
        EXPECT_EQ(adapted.family, families::kBsi);
        EXPECT_EQ(adapted.value_type, type);
        EXPECT_EQ(adapted.artifact_type, ScalarIndexType::BSI);
        // The parameters the adapter writes are ones the family accepts.
        const auto loader = LoaderRegistry::Instance().Lookup(adapted.family);
        ASSERT_TRUE(loader);
        EXPECT_TRUE(loader.derive_caps(adapted.params).predicate);
    }
    EXPECT_EQ(PackedScalarIndexFileName(ScalarIndexType::BSI),
              "milvus_packed_bsi_index.v3");
}

TEST(BitSlicedIndexFamilyTest, AdapterRejectsOtherFields) {
    struct Field {
        DataType type;
        DataType element_type{DataType::NONE};
        bool nested{false};
        Config params = Config::object();
    };
    const std::vector<Field> rejected{
        {DataType::BOOL},
        {DataType::FLOAT},
        {DataType::DOUBLE},
        {DataType::VARCHAR},
        // Stored as INT64, but not an integer field.
        {DataType::TIMESTAMPTZ},
        {DataType::JSON},
        {DataType::JSON,
         DataType::NONE,
         false,
         Config{{JSON_CAST_TYPE, "DOUBLE"}}},
        {DataType::ARRAY, DataType::INT32},
        {DataType::ARRAY, DataType::INT32, true},
        {DataType::VECTOR_FLOAT},
    };
    for (const auto& field : rejected) {
        SCOPED_TRACE(::testing::Message()
                     << static_cast<int>(field.type) << " element "
                     << static_cast<int>(field.element_type) << " nested "
                     << field.nested);
        ExpectSegcoreError(ErrorCode::Unsupported, [&] {
            static_cast<void>(
                AdaptIndexType({.index_type = BSI_INDEX_TYPE,
                                .field_type = field.type,
                                .element_type = field.element_type,
                                .params = field.params,
                                .is_nested = field.nested}));
        });
    }
}

// The family is selected only by its own index type: the other index types
// an integer field accepts keep their families.
TEST(BitSlicedIndexFamilyTest, OtherIndexTypesKeepTheirFamilies) {
    struct Route {
        const char* index_type;
        IndexFamily family;
    };
    const std::vector<Route> routes{
        {ASCENDING_SORT, families::kSort},
        {BITMAP_INDEX_TYPE, families::kBitmap},
        {INVERTED_INDEX_TYPE, families::kInverted},
        {HYBRID_INDEX_TYPE, families::kHybrid},
    };
    for (const auto type :
         {DataType::INT8, DataType::INT16, DataType::INT32, DataType::INT64}) {
        for (const auto& route : routes) {
            SCOPED_TRACE(::testing::Message()
                         << route.index_type << " " << static_cast<int>(type));
            const auto adapted = AdaptIndexType(
                {.index_type = route.index_type, .field_type = type});
            EXPECT_EQ(adapted.family, route.family);
            EXPECT_NE(adapted.artifact_type, ScalarIndexType::BSI);
        }
    }
}

// The load estimate (LoadResource.cpp) takes the packed file size as the
// resident size of the index.
TEST(BitSlicedIndexFamilyTest, PackedFileIsNoSmallerThanTheLoadedIndex) {
    constexpr size_t rows = 1000;
    ScalarTestData<int64_t> data(std::vector<int64_t>(rows, 0));
    for (size_t row = 0; row < rows; ++row) {
        data.values[row] = static_cast<int64_t>(row * 7919) - 3000000;
    }
    data.validity.reset(5);
    const ScalarTestInput<int64_t> input(data);
    const BitSlicedIndex<int64_t> index(input.View());
    ASSERT_GT(index.SliceCount(), 0U);
    const auto artifact = SerializeV3(
        *ScalarReaderBackends().Get<int64_t>("BsiInt64").Build(input.View()));
    size_t entry_bytes = 0;
    for (const auto& [name, bytes] : artifact.entries) {
        entry_bytes += bytes.size();
    }
    EXPECT_GE(entry_bytes, static_cast<size_t>(index.MemoryUsage()));
}

TEST(BitSlicedIndexFamilyTest, LoaderDerivesPredicateCapsOnly) {
    const auto loader = LoaderRegistry::Instance().Lookup(families::kBsi);
    ASSERT_TRUE(loader);
    for (const auto type :
         {DataType::INT8, DataType::INT16, DataType::INT32, DataType::INT64}) {
        for (const auto* key : {"field_type", "value_type"}) {
            SCOPED_TRACE(::testing::Message()
                         << key << " " << static_cast<int>(type));
            const auto caps = loader.derive_caps(OneType(key, type));
            EXPECT_TRUE(caps.predicate);
            EXPECT_TRUE(caps.exact);
            EXPECT_FALSE(caps.value_lookup);
            EXPECT_FALSE(caps.cheap_value_lookup);
            EXPECT_FALSE(caps.pattern_match);
            EXPECT_FALSE(caps.nested);
        }
    }
}

TEST(BitSlicedIndexFamilyTest, RejectsFieldsItCannotHold) {
    const auto loader = LoaderRegistry::Instance().Lookup(families::kBsi);
    ASSERT_TRUE(loader);
    std::vector<Config> rejected;
    for (const auto type : {DataType::BOOL,
                            DataType::FLOAT,
                            DataType::DOUBLE,
                            DataType::VARCHAR,
                            DataType::TIMESTAMPTZ,
                            DataType::JSON,
                            DataType::ARRAY}) {
        rejected.push_back(OneType("field_type", type));
        rejected.push_back(OneType("value_type", type));
    }
    // A JSON path cast to an integer.
    rejected.push_back({{"field_type", static_cast<int32_t>(DataType::JSON)},
                        {"value_type", static_cast<int32_t>(DataType::INT64)}});
    // Two parameters that name different types.
    rejected.push_back({{"field_type", static_cast<int32_t>(DataType::INT64)},
                        {"value_type", static_cast<int32_t>(DataType::INT32)}});
    // ARRAY elements, flattened or not.
    rejected.push_back(
        {{"field_type", static_cast<int32_t>(DataType::INT32)},
         {"array_element_type", static_cast<int32_t>(DataType::INT32)}});
    rejected.push_back({{"field_type", static_cast<int32_t>(DataType::INT32)},
                        {"nested", true}});

    for (const auto& params : rejected) {
        SCOPED_TRACE(params.dump());
        ExpectSegcoreError(ErrorCode::DataTypeInvalid, [&] {
            static_cast<void>(loader.derive_caps(params));
        });
        ExpectSegcoreError(ErrorCode::DataTypeInvalid, [&] {
            static_cast<void>(
                BuilderRegistry<ScalarBuildInput<int32_t>>::Instance().Create(
                    families::kBsi, params));
        });
    }
}

TEST(BitSlicedIndexFamilyTest, LoaderRequiresAValueType) {
    const auto loader = LoaderRegistry::Instance().Lookup(families::kBsi);
    ASSERT_TRUE(loader);
    ExpectSegcoreError(ErrorCode::DataTypeInvalid, [&] {
        static_cast<void>(loader.derive_caps(Config::object()));
    });
}

TEST(BitSlicedIndexFamilyTest, BuilderTakesItsTypeFromTheInput) {
    auto& registry = BuilderRegistry<ScalarBuildInput<int32_t>>::Instance();
    // No type parameter: the input type decides.
    EXPECT_NE(registry.Create(families::kBsi, Config::object()), nullptr);
    EXPECT_NE(
        registry.Create(families::kBsi, OneType("field_type", DataType::INT32)),
        nullptr);
    // A type parameter must name the input type.
    ExpectSegcoreError(ErrorCode::DataTypeInvalid, [&] {
        static_cast<void>(registry.Create(
            families::kBsi, OneType("field_type", DataType::INT64)));
    });
}

TEST(BitSlicedIndexFamilyTest, BuilderRejectsEmptyInput) {
    const auto& backend = ScalarReaderBackends().Get<int32_t>("BsiInt32");
    const ScalarTestData<int32_t> data(std::vector<int32_t>{});
    const ScalarTestInput<int32_t> input(data);
    auto builder = backend.CreateBuilder<int32_t>();
    ExpectSegcoreError(ErrorCode::DataIsEmpty, [&] {
        static_cast<void>(std::move(*builder).Build(input.View()));
    });
}

TEST(BitSlicedIndexFamilyTest, LoaderRejectsALegacySource) {
    const auto& backend = ScalarReaderBackends().Get<int32_t>("BsiInt32");
    const TestArtifactData empty;
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(OpenV1V2(backend, empty, {.row_count = 9}));
    });
}

// The loader takes T from the field's type and rejects an artifact built
// for another width.
TEST(BitSlicedIndexFamilyTest, LoaderRejectsAnArtifactOfAnotherWidth) {
    const auto artifact = SerializedNineRows<int32_t>(
        ScalarReaderBackends().Get<int32_t>("BsiInt32"));
    const auto& wider = ScalarReaderBackends().Get<int64_t>("BsiInt64");
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(OpenV3(wider, artifact, {.row_count = 9}));
    });
}

template <typename T>
class BitSlicedIndexFamilyTypedTest : public ::testing::Test {
 protected:
    static std::string
    BackendName(bool nullable) {
        const std::string type = sizeof(T) == 1   ? "Int8"
                                 : sizeof(T) == 2 ? "Int16"
                                 : sizeof(T) == 4 ? "Int32"
                                                  : "Int64";
        return "Bsi" + type + (nullable ? "" : "NonNull");
    }
};

using BsiValueTypes = ::testing::Types<int8_t, int16_t, int32_t, int64_t>;
TYPED_TEST_SUITE(BitSlicedIndexFamilyTypedTest, BsiValueTypes);

// Build through BuilderRegistry, write the packed file, load it through
// LoaderRegistry from a synchronous and an asynchronous source, and query the
// reader through the contracts an expression uses. OpenV3 keeps only the
// reader, so this also checks that a reader keeps its index alive.
TYPED_TEST(BitSlicedIndexFamilyTypedTest, LoadedReaderAnswersQueries) {
    using T = TypeParam;
    for (const bool nullable : {true, false}) {
        const auto& backend =
            ScalarReaderBackends().Get<T>(this->BackendName(nullable));
        const auto artifact = SerializedNineRows<T>(backend);
        for (const bool use_async : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << backend.Name() << " async=" << use_async);
            const auto reader =
                OpenV3(backend, artifact, {.row_count = 9}, use_async);
            EXPECT_EQ(reader->Count(), 9);
            EXPECT_EQ(reader->CoordDomain(), Domain::Row);

            const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
            ASSERT_NE(nulls, nullptr);
            const auto is_null = nulls->IsNull();
            ASSERT_EQ(is_null.size(), 9U);
            EXPECT_EQ(is_null.count(), nullable ? 2U : 0U);
            EXPECT_EQ(is_null[3], nullable);
            EXPECT_EQ(is_null[8], nullable);

            const auto* predicate =
                dynamic_cast<const IScalarPredicateReader<T>*>(reader.get());
            ASSERT_NE(predicate, nullptr);
            // Rows 0..3 hold 10..40; row 3 does not match when it is NULL.
            const auto low = predicate->Range(T{40}, CompareOp::LessEqual);
            ASSERT_EQ(low.size(), 9U);
            EXPECT_EQ(low.count(), nullable ? 3U : 4U);
            EXPECT_TRUE(low[0]);
            EXPECT_EQ(low[3], !nullable);

            const T keys[] = {20, 90, 55};
            const auto in = predicate->In(3, keys);
            ASSERT_EQ(in.size(), 9U);
            EXPECT_TRUE(in[1]);
            EXPECT_EQ(in[8], !nullable);
            EXPECT_EQ(in.count(), nullable ? 1U : 2U);
        }
    }
}

}  // namespace
}  // namespace milvus::index::test
