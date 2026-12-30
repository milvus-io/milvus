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

#include <vector>

#include "common/Types.h"
#include "index/Families.h"
#include "index/IndexTypeAdapter.h"
#include "index/Meta.h"
#include "index/test_utils/ArtifactTestUtils.h"

namespace milvus::index::test {
namespace {

TEST(IndexTypeAdapterTest, KnownPrimitiveScalarTypesRouteToExpectedFamilies) {
    struct RouteCase {
        const char* index_type;
        DataType field_type;
        IndexFamily expected_family;
        bool is_text_match{false};
    };
    const std::vector<RouteCase> cases{
        {ASCENDING_SORT, DataType::INT64, families::kSort},
        {ASCENDING_SORT, DataType::TIMESTAMPTZ, families::kSort},
        {ASCENDING_SORT, DataType::VARCHAR, families::kSort},
        {INVERTED_INDEX_TYPE, DataType::INT32, families::kInverted},
        {INVERTED_INDEX_TYPE, DataType::BOOL, families::kInverted},
        {INVERTED_INDEX_TYPE, DataType::VARCHAR, families::kText, true},
        {BITMAP_INDEX_TYPE, DataType::INT16, families::kBitmap},
        {BITMAP_INDEX_TYPE, DataType::BOOL, families::kBitmap},
        {HYBRID_INDEX_TYPE, DataType::DOUBLE, families::kHybrid},
        {MARISA_TRIE, DataType::VARCHAR, families::kMarisa},
        {MARISA_TRIE_UPPER, DataType::STRING, families::kMarisa},
        {NGRAM_INDEX_TYPE, DataType::VARCHAR, families::kNgram},
        {FMINDEX_INDEX_TYPE, DataType::VARCHAR, families::kFmIndex},
        {BSI_INDEX_TYPE, DataType::INT64, families::kBsi},
    };
    for (const auto& tc : cases) {
        SCOPED_TRACE(::testing::Message()
                     << tc.index_type << " " << static_cast<int>(tc.field_type)
                     << " text=" << tc.is_text_match);
        const auto adapted =
            AdaptIndexType({.index_type = tc.index_type,
                            .field_type = tc.field_type,
                            .is_text_match = tc.is_text_match});
        EXPECT_EQ(adapted.family, tc.expected_family);
    }
}

TEST(IndexTypeAdapterTest, UnknownScalarIndexTypesThrowUnsupported) {
    const std::vector<DataType> primitive_types{
        DataType::BOOL,
        DataType::INT8,
        DataType::INT16,
        DataType::INT32,
        DataType::INT64,
        DataType::FLOAT,
        DataType::DOUBLE,
        DataType::TIMESTAMPTZ,
        DataType::VARCHAR,
        DataType::STRING,
        DataType::TEXT,
    };
    const std::vector<const char*> unknown_types{
        "FUTURE_SCALAR_INDEX",
        "marisa-trie",
        "STLSORT",
        "AUTOINDEX",
        "FLAT",
    };
    for (const auto field_type : primitive_types) {
        for (const auto* index_type : unknown_types) {
            SCOPED_TRACE(::testing::Message()
                         << index_type << " " << static_cast<int>(field_type));
            ExpectSegcoreError(ErrorCode::Unsupported, [&] {
                static_cast<void>(AdaptIndexType(
                    {.index_type = index_type, .field_type = field_type}));
            });
        }
    }
}

TEST(IndexTypeAdapterTest, StringOnlyIndexTypesThrowUnsupportedOnNonStrings) {
    const std::vector<const char*> string_only_types{
        NGRAM_INDEX_TYPE,
        FMINDEX_INDEX_TYPE,
        MARISA_TRIE,
        MARISA_TRIE_UPPER,
    };
    for (const auto field_type :
         {DataType::BOOL, DataType::INT64, DataType::DOUBLE}) {
        for (const auto* index_type : string_only_types) {
            SCOPED_TRACE(::testing::Message()
                         << index_type << " " << static_cast<int>(field_type));
            ExpectSegcoreError(ErrorCode::Unsupported, [&] {
                static_cast<void>(AdaptIndexType(
                    {.index_type = index_type, .field_type = field_type}));
            });
        }
    }
}

TEST(IndexTypeAdapterTest, ArrayIndexTypesFailClosed) {
    struct Route {
        const char* index_type;
        IndexFamily family;
    };
    const std::vector<Route> allowed{
        {HYBRID_INDEX_TYPE, families::kHybrid},
        {BITMAP_INDEX_TYPE, families::kBitmap},
        {INVERTED_INDEX_TYPE, families::kInverted},
        {ASCENDING_SORT, families::kSort},
    };
    const std::vector<const char*> rejected{
        "FUTURE_SCALAR_INDEX",
        BSI_INDEX_TYPE,
        FMINDEX_INDEX_TYPE,
        MARISA_TRIE,
        NGRAM_INDEX_TYPE,
        "AUTOINDEX",
    };
    for (const bool is_nested : {false, true}) {
        for (const auto& route : allowed) {
            SCOPED_TRACE(::testing::Message()
                         << route.index_type << " nested=" << is_nested);
            const auto adapted =
                AdaptIndexType({.index_type = route.index_type,
                                .field_type = DataType::ARRAY,
                                .element_type = DataType::INT64,
                                .is_nested = is_nested});
            EXPECT_EQ(adapted.family, route.family);
        }
        for (const auto* index_type : rejected) {
            SCOPED_TRACE(::testing::Message()
                         << index_type << " nested=" << is_nested);
            ExpectSegcoreError(ErrorCode::Unsupported, [&] {
                static_cast<void>(
                    AdaptIndexType({.index_type = index_type,
                                    .field_type = DataType::ARRAY,
                                    .element_type = DataType::INT64,
                                    .is_nested = is_nested}));
            });
        }
    }
}

TEST(IndexTypeAdapterTest, LegacyAscenedingCompatibilityPreserved) {
    // Non-string primitive types and non-string nested ARRAY retain historical
    // sort routing so existing persisted indexes continue to load.
    for (const auto field_type : {
             DataType::INT8,
             DataType::INT16,
             DataType::INT32,
             DataType::INT64,
             DataType::FLOAT,
             DataType::DOUBLE,
             DataType::TIMESTAMPTZ,
         }) {
        SCOPED_TRACE(static_cast<int>(field_type));
        const auto adapted = AdaptIndexType(
            {.index_type = "Asceneding", .field_type = field_type});
        EXPECT_EQ(adapted.family, families::kSort);
        EXPECT_EQ(adapted.artifact_type, ScalarIndexType::STLSORT);
    }

    const auto nested = AdaptIndexType({.index_type = "Asceneding",
                                        .field_type = DataType::ARRAY,
                                        .element_type = DataType::INT64,
                                        .is_nested = true});
    EXPECT_EQ(nested.family, families::kSort);
    EXPECT_EQ(nested.artifact_type, ScalarIndexType::STLSORT);

    // Nested string ARRAY also keeps legacy "Asceneding" load compatibility
    // because the historical STLSORTChecker permitted string ARRAY elements.
    const auto nested_str = AdaptIndexType({.index_type = "Asceneding",
                                            .field_type = DataType::ARRAY,
                                            .element_type = DataType::VARCHAR,
                                            .is_nested = true});
    EXPECT_EQ(nested_str.family, families::kSort);
    EXPECT_EQ(nested_str.artifact_type, ScalarIndexType::STLSORT);

    // Primitive string fields and non-nested ARRAY remain rejected.
    for (const auto field_type :
         {DataType::VARCHAR, DataType::STRING, DataType::TEXT}) {
        SCOPED_TRACE(static_cast<int>(field_type));
        ExpectSegcoreError(ErrorCode::Unsupported, [&] {
            static_cast<void>(AdaptIndexType(
                {.index_type = "Asceneding", .field_type = field_type}));
        });
    }
    ExpectSegcoreError(ErrorCode::Unsupported, [&] {
        static_cast<void>(AdaptIndexType({.index_type = "Asceneding",
                                          .field_type = DataType::ARRAY,
                                          .element_type = DataType::INT64,
                                          .is_nested = false}));
    });
}

}  // namespace
}  // namespace milvus::index::test
