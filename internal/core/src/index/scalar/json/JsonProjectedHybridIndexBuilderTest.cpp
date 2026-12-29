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
#include <filesystem>
#include <limits>
#include <memory>
#include <tuple>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/Consts.h"
#include "common/FieldData.h"
#include "common/FieldDataJson.h"
#include "index/contracts/query/INullReader.h"
#include "common/JsonCastType.h"
#include "index/Families.h"
#include "index/IndexTypeAdapter.h"
#include "index/Meta.h"
#include "index/contracts/query/IJsonIndexReader.h"
#include "index/contracts/query/INgramReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/scalar/ngram/JsonProjectedString.h"
#include "index/scalar/sort/SortedIndexFormat.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "indexbuilder/BuildInputMaterializer.h"
#include "indexbuilder/JsonBuildMaterializer.h"
#include "knowhere/build_scheduler.h"
#include "simdjson/padded_string.h"

namespace milvus::index::test {
namespace {

FieldDataPtr
RawJsonFieldData(const std::vector<std::string>& raw,
                 const std::vector<uint8_t>* validity = nullptr) {
    std::vector<Json> documents;
    documents.reserve(raw.size());
    for (const auto& value : raw) {
        documents.emplace_back(simdjson::padded_string(value));
    }
    const bool nullable = validity != nullptr;
    auto field = std::make_shared<FieldData<Json>>(DataType::JSON, nullable);
    if (nullable) {
        field->FillFieldData(documents.data(),
                             validity->data(),
                             static_cast<ssize_t>(documents.size()),
                             0);
    } else {
        field->add_json_data(documents);
    }
    return field;
}

TestArtifactData
BuildProjectedIndex(const std::vector<std::string>& raw,
                    DataType value_type,
                    std::string_view cast,
                    std::string_view path,
                    int cardinality_limit = 16,
                    int engine_version = 3,
                    const std::string& index_type = HYBRID_INDEX_TYPE,
                    const std::vector<uint8_t>* validity = nullptr,
                    const std::string& cast_function = "") {
    Config params = {
        {"field_type", static_cast<int>(DataType::JSON)},
        {"value_type", static_cast<int>(value_type)},
        {"nested", false},
        {"nullable", true},
        {INDEX_TYPE, index_type},
        {JSON_CAST_TYPE, std::string(cast)},
        {JSON_PATH, std::string(path)},
        {FIELD_ID, 101},
        {SCALAR_INDEX_ENGINE_VERSION, engine_version},
        {ENABLE_ARRAY_SORT_INDEX, true},
    };
    if (!cast_function.empty()) {
        params[JSON_CAST_FUNCTION] = cast_function;
    }
    if (engine_version >= sort_format::kMinBlockedEngineVersion) {
        params["sort_block_strategy"] = "rows";
    }
    if (index_type == HYBRID_INDEX_TYPE) {
        params[BITMAP_INDEX_CARDINALITY_LIMIT] = cardinality_limit;
        params[HYBRID_LOW_CARDINALITY_INDEX_TYPE] = BITMAP_INDEX_TYPE;
        params[HYBRID_HIGH_CARDINALITY_INDEX_TYPE] =
            value_type == DataType::VARCHAR ? INVERTED_INDEX_TYPE
                                            : ASCENDING_SORT;
    } else if (index_type == NGRAM_INDEX_TYPE) {
        params[MIN_GRAM] = 2;
        params[MAX_GRAM] = 4;
        params["local_dir"] = std::filesystem::temp_directory_path().string();
    }
    const auto adapted = AdaptIndexType({.index_type = index_type,
                                         .field_type = DataType::JSON,
                                         .params = params});
    if (index_type == ASCENDING_SORT) {
        EXPECT_EQ(adapted.family, families::kSort);
    }
    auto materializer = indexbuilder::MakeScalarBuildInputMaterializer(
        DataType::JSON, value_type, raw.size(), adapted.family, adapted.params);
    materializer->Add(RawJsonFieldData(raw, validity));
    EXPECT_TRUE(materializer->TryReserveBuild());
    auto artifact = std::move(*materializer).Build();
    EXPECT_NE(artifact, nullptr);
    if (!artifact) {
        return {};
    }
    return SerializeV3(*artifact);
}

void
ExpectSelector(const TestArtifactData& persisted, ScalarIndexType selector) {
    ASSERT_TRUE(persisted.metadata.contains(INDEX_TYPE));
    EXPECT_EQ(persisted.metadata.at(INDEX_TYPE).get<uint8_t>(),
              static_cast<uint8_t>(selector));
    EXPECT_EQ(ResolvePackedLoadFamily(families::kHybrid, persisted.metadata),
              FamilyFromScalarIndexType(selector));
}

TEST(JsonProjectedHybridIndexBuilderTest, LowCardinalityStringsSelectBitmap) {
    std::vector<std::string> raw;
    raw.reserve(100);
    for (size_t i = 0; i < 100; ++i) {
        raw.push_back("{\"x\":\"" + std::string(1, 'a' + i % 3) + "\"}");
    }
    const auto persisted =
        BuildProjectedIndex(raw, DataType::VARCHAR, "VARCHAR", "/x");
    ASSERT_NO_FATAL_FAILURE(ExpectSelector(persisted, ScalarIndexType::BITMAP));
    const auto& backend = ScalarReaderBackends().Get<std::string_view>(
        "JsonProjectedHybridVarchar");
    auto reader =
        OpenV3(backend,
               persisted,
               {.row_count = raw.size(), .values = {{JSON_PATH, "/x"}}});
    ASSERT_NE(reader, nullptr);
    const auto* json = dynamic_cast<const IJsonIndexReader*>(reader.get());
    ASSERT_NE(json, nullptr);
    const auto resolved =
        json->Resolve("/x", JsonCastType::FromString("VARCHAR"));
    ASSERT_TRUE(static_cast<bool>(resolved));
    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
            resolved.get());
    ASSERT_NE(predicate, nullptr);
    const std::string_view key = "a";
    EXPECT_EQ(predicate->In(1, &key).count(), 34);
}

TEST(JsonProjectedHybridIndexBuilderTest, LegacyPackedPresenceIsNotExact) {
    const std::vector<std::string> raw = {R"({})",
                                          R"({"a":null})",
                                          R"({"a":[]})",
                                          R"({"a":[null,{}]})",
                                          R"({"a":"x"})",
                                          R"({"a":42})"};
    auto packed = BuildProjectedIndex(raw, DataType::VARCHAR, "VARCHAR", "/a");
    const auto& backend = ScalarReaderBackends().Get<std::string_view>(
        "JsonProjectedHybridVarchar");
    const BackendCaseMetadata metadata{.row_count = raw.size()};
    {
        auto reader = OpenV3(backend, packed, metadata);
        const auto* json = dynamic_cast<const IJsonIndexReader*>(reader.get());
        ASSERT_NE(json, nullptr);
        ASSERT_TRUE(json->SupportsPathPredicates("/a"));
        ExpectHits(json->Exists("/a"), raw.size(), {1, 2, 3, 4, 5});
        ExpectHits(json->IsJsonNull("/a"), raw.size(), {1});
    }

    // Reopen the same payload with only the entries available in old V3.
    // The historical bitmap must still include a failed VARCHAR cast (5).
    ASSERT_EQ(packed.metadata.erase(JSON_INDEX_HAS_NULL_VALUES), 1);
    ASSERT_EQ(packed.metadata.erase(JSON_INDEX_HAS_EMPTY_CONTAINERS), 1);
    ASSERT_EQ(packed.entries.erase(INDEX_JSON_NULL_VALUE_OFFSET_FILE_NAME), 1);
    ASSERT_EQ(packed.entries.erase(INDEX_JSON_EMPTY_CONTAINER_OFFSET_FILE_NAME),
              1);
    for (bool use_async : {false, true}) {
        SCOPED_TRACE(use_async);
        auto reader = OpenV3(backend, packed, metadata, use_async);
        const auto* json = dynamic_cast<const IJsonIndexReader*>(reader.get());
        ASSERT_NE(json, nullptr);
        EXPECT_FALSE(json->SupportsPathPredicates("/a"));
        ExpectHits(json->Exists("/a"), raw.size(), {4, 5});
    }
}

TEST(JsonProjectedHybridIndexBuilderTest, HighCardinalityNumbersSelectSorted) {
    auto reservation = knowhere::BuildScheduler::Instance().TryReserve();
    ASSERT_TRUE(reservation.has_value());
    std::vector<std::string> raw;
    raw.reserve(1000);
    for (size_t i = 0; i < 1000; ++i) {
        raw.push_back("{\"n\":" + std::to_string(i) + "}");
    }
    const auto persisted =
        BuildProjectedIndex(raw, DataType::DOUBLE, "DOUBLE", "/n");
    ASSERT_NO_FATAL_FAILURE(
        ExpectSelector(persisted, ScalarIndexType::STLSORT));
    const auto& backend =
        ScalarReaderBackends().Get<double>("JsonProjectedHybridDouble");
    auto reader =
        OpenV3(backend,
               persisted,
               {.row_count = raw.size(), .values = {{JSON_PATH, "/n"}}});
    ASSERT_NE(reader, nullptr);
    const auto* json = dynamic_cast<const IJsonIndexReader*>(reader.get());
    ASSERT_NE(json, nullptr);
    const auto resolved =
        json->Resolve("/n", JsonCastType::FromString("DOUBLE"));
    ASSERT_TRUE(static_cast<bool>(resolved));
    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<double>*>(resolved.get());
    ASSERT_NE(predicate, nullptr);
    EXPECT_EQ(predicate->Range(500.0, CompareOp::GreaterThan).count(), 499);
}

TEST(JsonProjectedHybridIndexBuilderTest,
     BlockedSortedProjectionUsesSegmentWideExistenceOffsets) {
    const size_t rows = sort_format::kRowsPerBlock + 3;
    std::vector<std::string> raw(rows, R"({"n":1})");
    raw[1] = "{}";
    raw[rows - 3] = R"({"n":2})";
    raw[rows - 2] = R"({"n":"invalid"})";
    raw.back() = "{}";
    const auto persisted =
        BuildProjectedIndex(raw, DataType::DOUBLE, "DOUBLE", "/n", 1, 7);
    ASSERT_NO_FATAL_FAILURE(
        ExpectSelector(persisted, ScalarIndexType::STLSORT));
    const auto& backend =
        ScalarReaderBackends().Get<double>("JsonProjectedHybridDouble");
    auto reader = OpenV3(backend,
                         persisted,
                         {.row_count = rows, .values = {{JSON_PATH, "/n"}}},
                         true,
                         nullptr,
                         7);
    ASSERT_NE(reader, nullptr);
    const auto& json = dynamic_cast<const IJsonIndexReader&>(*reader);
    const auto exists = json.Exists("/n");
    ASSERT_EQ(exists.size(), rows);
    EXPECT_EQ(exists.count(), rows - 2);
    EXPECT_FALSE(exists[1]);
    EXPECT_FALSE(exists[rows - 1]);
    EXPECT_TRUE(exists[rows - 2]);
    auto resolved = json.Resolve("/n", JsonCastType::FromString("DOUBLE"));
    ASSERT_TRUE(static_cast<bool>(resolved));
    const auto& predicate =
        dynamic_cast<const IScalarPredicateReader<double>&>(*resolved.get());
    const double key = 2;
    ExpectHits(predicate.In(1, &key), rows, {rows - 3});
}

TEST(JsonProjectedHybridIndexBuilderTest,
     MissingAndCastInvalidRowsDoNotRaiseCardinality) {
    std::vector<std::string> raw;
    raw.reserve(110);
    for (size_t i = 0; i < 10; ++i) {
        raw.push_back("{\"v\":" + std::to_string(i % 3 + 1) + "}");
    }
    raw.insert(raw.end(), 50, R"({"other":1})");
    raw.insert(raw.end(), 50, R"({"v":"not-a-number"})");
    const auto persisted =
        BuildProjectedIndex(raw, DataType::DOUBLE, "DOUBLE", "/v");
    ASSERT_NO_FATAL_FAILURE(ExpectSelector(persisted, ScalarIndexType::BITMAP));
    const auto& backend =
        ScalarReaderBackends().Get<double>("JsonProjectedHybridDouble");
    auto reader =
        OpenV3(backend,
               persisted,
               {.row_count = raw.size(), .values = {{JSON_PATH, "/v"}}});
    ASSERT_NE(reader, nullptr);
    const auto* json = dynamic_cast<const IJsonIndexReader*>(reader.get());
    ASSERT_NE(json, nullptr);
    const auto exists = json->Exists("/v");
    ASSERT_EQ(exists.size(), raw.size());
    EXPECT_EQ(exists.count(), 60);
    const auto resolved =
        json->Resolve("/v", JsonCastType::FromString("DOUBLE"));
    ASSERT_TRUE(static_cast<bool>(resolved));
    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<double>*>(resolved.get());
    ASSERT_NE(predicate, nullptr);
    const double key = 1.0;
    const auto hits = predicate->In(1, &key);
    ASSERT_EQ(hits.size(), raw.size());
    EXPECT_EQ(hits.count(), 4);
    for (size_t i = 10; i < raw.size(); ++i) {
        EXPECT_FALSE(hits[i]);
    }
}

template <typename T>
void
CheckProjectedArrayIndexes(std::string_view type_name,
                           DataType value_type,
                           std::string_view cast,
                           const std::vector<std::string>& raw,
                           T first,
                           T second) {
    for (const auto& [index_type, threshold] :
         {std::pair{HYBRID_INDEX_TYPE, 1},
          std::pair{HYBRID_INDEX_TYPE, 16},
          std::pair{ASCENDING_SORT, 1}}) {
        const bool hybrid = std::string_view(index_type) == HYBRID_INDEX_TYPE;
        for (const int engine_version : hybrid ? std::vector<int>{3, 4, 5, 6, 7}
                                               : std::vector<int>{5, 6, 7}) {
            const auto persisted = BuildProjectedIndex(raw,
                                                       value_type,
                                                       cast,
                                                       "/a",
                                                       threshold,
                                                       engine_version,
                                                       index_type);
            if (hybrid) {
                ASSERT_NO_FATAL_FAILURE(ExpectSelector(
                    persisted,
                    threshold != 1
                        ? ScalarIndexType::BITMAP
                        : (engine_version < kArrayHybridStlSortMinVersion
                               ? ScalarIndexType::INVERTED
                               : ScalarIndexType::STLSORT)));
            }
            for (const bool mmap : {false, true}) {
                const auto& backend = ScalarReaderBackends().Get<ArrayView>(
                    std::string(hybrid ? "JsonProjectedHybridArray"
                                       : "JsonProjectedSortedArray") +
                    std::string(type_name) + (mmap ? "Mmap" : ""));
                for (const bool use_async : {false, true}) {
                    SCOPED_TRACE(std::string(cast) + "/index=" + index_type +
                                 "/version=" + std::to_string(engine_version) +
                                 "/threshold=" + std::to_string(threshold) +
                                 "/mmap=" + std::to_string(mmap) +
                                 "/async=" + std::to_string(use_async));
                    auto reader = OpenV3(backend,
                                         persisted,
                                         {.row_count = raw.size()},
                                         use_async,
                                         nullptr,
                                         engine_version);
                    const auto* json =
                        dynamic_cast<const IJsonIndexReader*>(reader.get());
                    ASSERT_NE(json, nullptr);
                    auto resolved = json->Resolve(
                        "/a", JsonCastType::FromString(std::string(cast)));
                    ASSERT_TRUE(static_cast<bool>(resolved));
                    EXPECT_EQ(resolved->CoordDomain(), Domain::Row);
                    EXPECT_FALSE(resolved->Caps().value_lookup);
                    const auto* predicate =
                        dynamic_cast<const IScalarPredicateReader<T>*>(
                            resolved.get());
                    ASSERT_NE(predicate, nullptr);
                    // The empty array (2), JSON null (4), and recursively
                    // empty array (7) all have a value at /a.
                    ASSERT_TRUE(json->SupportsPathPredicates("/a"));
                    ExpectHits(
                        json->Exists("/a"), raw.size(), {0, 1, 2, 4, 5, 6, 7});
                    ExpectHits(json->IsJsonNull("/a"), raw.size(), {4});
                    // Predicate validity requires an array, independently of path
                    // existence or whether any element matches the cast.
                    ExpectHits(predicate->In(1, &first), raw.size(), {0, 6});
                    ExpectHits(predicate->In(1, &second), raw.size(), {0, 1});
                    ExpectHits(predicate->Range(first, true, first, true),
                               raw.size(),
                               {0, 6});
                    const auto* nulls =
                        dynamic_cast<const INullReader*>(resolved.get());
                    ASSERT_NE(nulls, nullptr);
                    ExpectHits(nulls->IsNotNull(), raw.size(), {0, 1, 2, 6, 7});
                    ExpectHits(nulls->IsNull(), raw.size(), {3, 4, 5, 8});
                    ExpectHits(
                        predicate->NotIn(1, &first), raw.size(), {1, 2, 7});
                }
            }
        }
    }
}

TEST(JsonProjectedHybridIndexBuilderTest,
     ArrayCastsSelectBitmapAndSortWithParentRows) {
    // The last row is valid but its stored bytes are empty: it has no
    // document, so no array either.
    CheckProjectedArrayIndexes<bool>("Bool",
                                     DataType::BOOL,
                                     "ARRAY_BOOL",
                                     {R"({"a":[false,true,true]})",
                                      R"({"a":[true]})",
                                      R"({"a":[]})",
                                      R"({})",
                                      R"({"a":null})",
                                      R"({"a":3})",
                                      R"({"a":[false,3,"ignored",null,{}]})",
                                      R"({"a":[null,{},[]]})",
                                      ""},
                                     false,
                                     true);
    CheckProjectedArrayIndexes<double>(
        "Double",
        DataType::DOUBLE,
        "ARRAY_DOUBLE",
        {R"({"a":[1,100,100]})",
         R"({"a":[100.0]})",
         R"({"a":[]})",
         R"({})",
         R"({"a":null})",
         R"({"a":true})",
         R"({"a":[1.0,false,"ignored",null,{}]})",
         R"({"a":[null,{},[]]})",
         ""},
        1,
        100);
    CheckProjectedArrayIndexes<std::string_view>(
        "Varchar",
        DataType::VARCHAR,
        "ARRAY_VARCHAR",
        {R"({"a":["a","z","z"]})",
         R"({"a":["z"]})",
         R"({"a":[]})",
         R"({})",
         R"({"a":null})",
         R"({"a":true})",
         R"({"a":["a",false,3,null,{}]})",
         R"({"a":[null,{},[]]})",
         ""},
        "a",
        "z");
}

TEST(JsonProjectedHybridIndexBuilderTest,
     InvertedArrayProjectionRemainsSupported) {
    const std::vector<std::string> raw{R"({"a":[false,1,"a"]})", R"({"a":[]})"};
    for (const auto& [value_type, cast, backend_name] :
         {std::tuple{
              DataType::BOOL, "ARRAY_BOOL", "JsonProjectedInvertedArrayBool"},
          std::tuple{DataType::DOUBLE,
                     "ARRAY_DOUBLE",
                     "JsonProjectedInvertedArrayDouble"},
          std::tuple{DataType::VARCHAR,
                     "ARRAY_VARCHAR",
                     "JsonProjectedInvertedArrayVarchar"}}) {
        SCOPED_TRACE(cast);
        // Existing INVERTED projections remain buildable for older readers.
        const auto adapted =
            AdaptIndexType({.index_type = INVERTED_INDEX_TYPE,
                            .field_type = DataType::JSON,
                            .params = {{JSON_PATH, "/a"},
                                       {JSON_CAST_TYPE, cast},
                                       {FIELD_ID, 101},
                                       {SCALAR_INDEX_ENGINE_VERSION, 3}}});
        auto materializer =
            indexbuilder::MakeScalarBuildInputMaterializer(DataType::JSON,
                                                           value_type,
                                                           raw.size(),
                                                           adapted.family,
                                                           adapted.params);
        materializer->Add(RawJsonFieldData(raw));
        auto artifact = std::move(*materializer).Build();
        ASSERT_NE(artifact, nullptr);
        const auto& backend =
            ScalarReaderBackends().Get<ArrayView>(backend_name);
        auto reader =
            OpenV3(backend, SerializeV3(*artifact), {.row_count = raw.size()});
        ASSERT_NE(reader, nullptr);
        EXPECT_EQ(reader->Count(), raw.size());
    }
}

TEST(JsonProjectedHybridIndexBuilderTest, FullJsonHasNoPhysicalIndex) {
    for (const auto& index_type : {INVERTED_INDEX_TYPE,
                                   NGRAM_INDEX_TYPE,
                                   HYBRID_INDEX_TYPE,
                                   ASCENDING_SORT}) {
        ExpectSegcoreError(ErrorCode::Unsupported, [&] {
            static_cast<void>(AdaptIndexType(
                {.index_type = index_type,
                 .field_type = DataType::JSON,
                 .params = {{JSON_PATH, ""}, {JSON_CAST_TYPE, "JSON"}}}));
        });
    }
    // ARRAY support does not make scalar BOOL a supported JSON SORT cast.
    ExpectSegcoreError(ErrorCode::Unsupported, [] {
        static_cast<void>(AdaptIndexType(
            {.index_type = ASCENDING_SORT,
             .field_type = DataType::JSON,
             .params = {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "BOOL"}}}));
    });
}

TEST(JsonProjectedHybridIndexBuilderTest,
     SinglePassLocateCoversEdgePathsAndAllMaterializers) {
    // 1) Root path ("") across DOUBLE, BOOL, VARCHAR, NGRAM, and ARRAY_DOUBLE,
    //    including SQL NULL, empty bytes, explicit null, and empty containers.
    {
        const std::vector<std::string> raw = {
            R"("sql-null")",   // 0: SQL NULL
            "",                // 1: empty bytes (no document)
            "null",            // 2: explicit root JSON null
            "{}",              // 3: empty object
            "[]",              // 4: empty array
            "[null,{}]",       // 5: recursively empty array
            "42",              // 6: integer -> double 42.0
            "3.5",             // 7: double 3.5
            "true",            // 8: bool true
            "false",           // 9: bool false
            R"("hello")",      // 10: string "hello"
            R"("12.5")",       // 11: numeric string for STRING_TO_DOUBLE
            "[42,3.5,\"x\"]",  // 12: non-empty array
        };
        const std::vector<uint8_t> validity{0xfe, 0x1f};
        const BackendCaseMetadata meta{.row_count = raw.size(),
                                       .values = {{JSON_PATH, ""}}};

        // DOUBLE (direct DOM extraction)
        {
            const auto packed = BuildProjectedIndex(raw,
                                                    DataType::DOUBLE,
                                                    "DOUBLE",
                                                    "",
                                                    16,
                                                    3,
                                                    HYBRID_INDEX_TYPE,
                                                    &validity);
            auto reader = OpenV3(
                ScalarReaderBackends().Get<double>("JsonProjectedHybridDouble"),
                packed,
                meta);
            const auto* json =
                dynamic_cast<const IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            ExpectHits(json->Exists(""),
                       raw.size(),
                       {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12});
            ExpectHits(json->IsJsonNull(""), raw.size(), {2});
            auto resolved =
                json->Resolve("", JsonCastType::FromString("DOUBLE"));
            ASSERT_TRUE(static_cast<bool>(resolved));
            const auto* pred =
                dynamic_cast<const IScalarPredicateReader<double>*>(
                    resolved.get());
            ASSERT_NE(pred, nullptr);
            const double keys[2] = {42.0, 3.5};
            ExpectHits(pred->In(2, keys), raw.size(), {6, 7});
        }

        // DOUBLE with STRING_TO_DOUBLE cast function
        {
            const auto packed = BuildProjectedIndex(raw,
                                                    DataType::DOUBLE,
                                                    "DOUBLE",
                                                    "",
                                                    16,
                                                    3,
                                                    HYBRID_INDEX_TYPE,
                                                    &validity,
                                                    "STRING_TO_DOUBLE");
            auto reader = OpenV3(
                ScalarReaderBackends().Get<double>("JsonProjectedHybridDouble"),
                packed,
                meta);
            const auto* json =
                dynamic_cast<const IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            auto resolved =
                json->Resolve("", JsonCastType::FromString("DOUBLE"));
            ASSERT_TRUE(static_cast<bool>(resolved));
            const auto* pred =
                dynamic_cast<const IScalarPredicateReader<double>*>(
                    resolved.get());
            ASSERT_NE(pred, nullptr);
            const double keys[2] = {42.0, 12.5};
            ExpectHits(pred->In(2, keys), raw.size(), {6, 11});
        }

        // BOOL
        {
            const auto packed = BuildProjectedIndex(raw,
                                                    DataType::BOOL,
                                                    "BOOL",
                                                    "",
                                                    16,
                                                    3,
                                                    HYBRID_INDEX_TYPE,
                                                    &validity);
            auto reader = OpenV3(
                ScalarReaderBackends().Get<bool>("JsonProjectedHybridBool"),
                packed,
                meta);
            const auto* json =
                dynamic_cast<const IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            ExpectHits(json->IsJsonNull(""), raw.size(), {2});
            auto resolved = json->Resolve("", JsonCastType::FromString("BOOL"));
            ASSERT_TRUE(static_cast<bool>(resolved));
            const auto* pred =
                dynamic_cast<const IScalarPredicateReader<bool>*>(
                    resolved.get());
            ASSERT_NE(pred, nullptr);
            const bool t = true;
            const bool f = false;
            ExpectHits(pred->In(1, &t), raw.size(), {8});
            ExpectHits(pred->In(1, &f), raw.size(), {9});
        }

        // VARCHAR
        {
            const auto packed = BuildProjectedIndex(raw,
                                                    DataType::VARCHAR,
                                                    "VARCHAR",
                                                    "",
                                                    16,
                                                    3,
                                                    HYBRID_INDEX_TYPE,
                                                    &validity);
            auto reader = OpenV3(ScalarReaderBackends().Get<std::string_view>(
                                     "JsonProjectedHybridVarchar"),
                                 packed,
                                 meta);
            const auto* json =
                dynamic_cast<const IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            auto resolved =
                json->Resolve("", JsonCastType::FromString("VARCHAR"));
            ASSERT_TRUE(static_cast<bool>(resolved));
            const auto* pred =
                dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                    resolved.get());
            ASSERT_NE(pred, nullptr);
            const std::string_view key = "hello";
            ExpectHits(pred->In(1, &key), raw.size(), {10});
        }

        // NGRAM
        {
            const auto packed = BuildProjectedIndex(raw,
                                                    DataType::VARCHAR,
                                                    "VARCHAR",
                                                    "",
                                                    16,
                                                    3,
                                                    NGRAM_INDEX_TYPE,
                                                    &validity);
            auto reader =
                OpenV3(ScalarReaderBackends().Get<JsonProjectedString>(
                           "NgramJsonVarcharMin2Max4Heap"),
                       packed,
                       meta);
            const auto* json =
                dynamic_cast<const IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            ExpectHits(json->Exists(""),
                       raw.size(),
                       {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12});
            ExpectHits(json->IsJsonNull(""), raw.size(), {2});
            auto resolved =
                json->Resolve("", JsonCastType::FromString("VARCHAR"));
            ASSERT_TRUE(static_cast<bool>(resolved));
            const auto* ngram =
                dynamic_cast<const INgramReader*>(resolved.get());
            ASSERT_NE(ngram, nullptr);
            TargetBitmap candidates(raw.size(), true);
            ngram->Candidates("ell", PatternOp::InnerMatch, candidates);
            ExpectHits(candidates, raw.size(), {10});
        }

        // ARRAY_DOUBLE at root path
        {
            const auto packed = BuildProjectedIndex(raw,
                                                    DataType::DOUBLE,
                                                    "ARRAY_DOUBLE",
                                                    "",
                                                    16,
                                                    5,
                                                    HYBRID_INDEX_TYPE,
                                                    &validity);
            auto reader = OpenV3(ScalarReaderBackends().Get<ArrayView>(
                                     "JsonProjectedHybridArrayDouble"),
                                 packed,
                                 meta,
                                 false,
                                 nullptr,
                                 5);
            const auto* json =
                dynamic_cast<const IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            auto resolved =
                json->Resolve("", JsonCastType::FromString("ARRAY_DOUBLE"));
            ASSERT_TRUE(static_cast<bool>(resolved));
            const auto* pred =
                dynamic_cast<const IScalarPredicateReader<double>*>(
                    resolved.get());
            const auto* nulls =
                dynamic_cast<const INullReader*>(resolved.get());
            ASSERT_NE(pred, nullptr);
            ASSERT_NE(nulls, nullptr);
            const double key = 42.0;
            ExpectHits(pred->In(1, &key), raw.size(), {12});
            ExpectHits(nulls->IsNotNull(), raw.size(), {4, 5, 12});
        }
    }

    // 2) Escaped JSON Pointer tokens (~0, ~1, ~01), numeric object key vs
    //    array index (/0, /01, /-), empty key (/), and multi-level nesting.
    {
        const std::vector<std::string> escaped_rows = {
            R"({"a/b":{"c~d":"hit","~1":"tilde"}})",
            R"({"a/b":{"c~d":null}})",
            R"({"a/b":{"c~d":{}}})",
            R"({"a/b":{}})",
        };
        const auto packed = BuildProjectedIndex(
            escaped_rows, DataType::VARCHAR, "VARCHAR", "/a~1b/c~0d");
        auto reader = OpenV3(ScalarReaderBackends().Get<std::string_view>(
                                 "JsonProjectedHybridVarchar"),
                             packed,
                             {.row_count = escaped_rows.size(),
                              .values = {{JSON_PATH, "/a~1b/c~0d"}}});
        const auto* json = dynamic_cast<const IJsonIndexReader*>(reader.get());
        ASSERT_NE(json, nullptr);
        ExpectHits(json->Exists("/a~1b/c~0d"), escaped_rows.size(), {0, 1, 2});
        ExpectHits(json->IsJsonNull("/a~1b/c~0d"), escaped_rows.size(), {1});
        auto resolved =
            json->Resolve("/a~1b/c~0d", JsonCastType::FromString("VARCHAR"));
        const auto* pred =
            dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                resolved.get());
        ASSERT_NE(pred, nullptr);
        const std::string_view key = "hit";
        ExpectHits(pred->In(1, &key), escaped_rows.size(), {0});

        // Verify ~01 unescapes to "~1" rather than "/".
        const auto tilde_packed = BuildProjectedIndex(
            escaped_rows, DataType::VARCHAR, "VARCHAR", "/a~1b/~01");
        auto tilde_reader = OpenV3(ScalarReaderBackends().Get<std::string_view>(
                                       "JsonProjectedHybridVarchar"),
                                   tilde_packed,
                                   {.row_count = escaped_rows.size(),
                                    .values = {{JSON_PATH, "/a~1b/~01"}}});
        const auto* tilde_json =
            dynamic_cast<const IJsonIndexReader*>(tilde_reader.get());
        ASSERT_NE(tilde_json, nullptr);
        ExpectHits(tilde_json->Exists("/a~1b/~01"), escaped_rows.size(), {0});
    }

    // Numeric key vs array index: /0 resolves both {"0":...} and [...],
    // while /01 and /- resolve object keys only and reject arrays.
    {
        const std::vector<std::string> idx_rows = {
            R"({"0":"obj0","01":"obj01","-":"dash"})",
            R"(["arr0","arr1"])",
            R"({"0":null})",
            R"([null])",
            R"([])",
        };
        for (const auto& [path,
                          exists_hits,
                          null_hits,
                          expected_val,
                          val_hits] :
             std::vector<std::tuple<std::string,
                                    std::vector<size_t>,
                                    std::vector<size_t>,
                                    std::string_view,
                                    std::vector<size_t>>>{
                 {"/0", {0, 1, 2, 3}, {2, 3}, "arr0", {1}},
                 {"/01", {0}, {}, "obj01", {0}},
                 {"/-", {0}, {}, "dash", {0}},
             }) {
            SCOPED_TRACE(path);
            const auto packed = BuildProjectedIndex(
                idx_rows, DataType::VARCHAR, "VARCHAR", path);
            auto reader = OpenV3(
                ScalarReaderBackends().Get<std::string_view>(
                    "JsonProjectedHybridVarchar"),
                packed,
                {.row_count = idx_rows.size(), .values = {{JSON_PATH, path}}});
            const auto* json =
                dynamic_cast<const IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            ExpectHits(json->Exists(path), idx_rows.size(), exists_hits);
            ExpectHits(json->IsJsonNull(path), idx_rows.size(), null_hits);
            auto resolved =
                json->Resolve(path, JsonCastType::FromString("VARCHAR"));
            const auto* pred =
                dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                    resolved.get());
            ASSERT_NE(pred, nullptr);
            ExpectHits(pred->In(1, &expected_val), idx_rows.size(), val_hits);
        }
    }

    // Empty key ("/") and multi-level object+array nesting ("/a/1/b~1c/0").
    {
        const std::vector<std::string> nested_rows = {
            R"({"":"empty_key","a":[0,{"b/c":["deep"]}]})",
            R"({"a":[0,{"b/c":[null]}]})",
            R"({"a":[0]})",
        };
        const auto empty_key_packed =
            BuildProjectedIndex(nested_rows, DataType::VARCHAR, "VARCHAR", "/");
        auto empty_key_reader = OpenV3(
            ScalarReaderBackends().Get<std::string_view>(
                "JsonProjectedHybridVarchar"),
            empty_key_packed,
            {.row_count = nested_rows.size(), .values = {{JSON_PATH, "/"}}});
        const auto* empty_key_json =
            dynamic_cast<const IJsonIndexReader*>(empty_key_reader.get());
        ASSERT_NE(empty_key_json, nullptr);
        ExpectHits(empty_key_json->Exists("/"), nested_rows.size(), {0});

        const auto deep_packed = BuildProjectedIndex(
            nested_rows, DataType::VARCHAR, "VARCHAR", "/a/1/b~1c/0");
        auto deep_reader = OpenV3(ScalarReaderBackends().Get<std::string_view>(
                                      "JsonProjectedHybridVarchar"),
                                  deep_packed,
                                  {.row_count = nested_rows.size(),
                                   .values = {{JSON_PATH, "/a/1/b~1c/0"}}});
        const auto* deep_json =
            dynamic_cast<const IJsonIndexReader*>(deep_reader.get());
        ASSERT_NE(deep_json, nullptr);
        ExpectHits(
            deep_json->Exists("/a/1/b~1c/0"), nested_rows.size(), {0, 1});
        ExpectHits(
            deep_json->IsJsonNull("/a/1/b~1c/0"), nested_rows.size(), {1});
    }

    // Malformed non-empty JSON still raises DataFormatBroken.
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(
            BuildProjectedIndex({"{bad"}, DataType::VARCHAR, "VARCHAR", "/a"));
    });
}

TEST(JsonProjectedHybridIndexBuilderTest,
     EscapedKeysMatchRawAndStringToDoubleDoesNotThrow) {
    // Escaped object keys (\u0061, a\/b) must follow the same raw-byte key
    // matching contract as Json::exist/is_null, JsonKeyStats, and
    // JsonCastFunction, while escaped values (x\ny) still match and extract.
    {
        const std::vector<std::string> raw = {
            R"({"a":null})",         // 0: literal key, explicit null
            R"({"\u0061":null})",    // 1: escaped key -> NoValue (matches raw)
            R"({"\u0061":"12.5"})",  // 2: escaped key -> NoValue, no cast throw
            R"({"a":"12.5"})",       // 3: literal key -> Present, cast to 12.5
            R"({"a":"x\ny"})",       // 4: escaped value -> Present, cast fails
            R"({"a":42})",           // 5: literal key -> Present, 42.0
        };
        const auto check_raw_parity = [&](const IJsonIndexReader& json,
                                          std::string_view path) {
            const auto exists = json.Exists(path);
            const auto is_null = json.IsJsonNull(path);
            ASSERT_EQ(exists.size(), raw.size());
            ASSERT_EQ(is_null.size(), raw.size());
            for (size_t i = 0; i < raw.size(); ++i) {
                const Json doc{simdjson::padded_string(raw[i])};
                EXPECT_EQ(bool(exists[i]), doc.exist(path))
                    << "row=" << i << " path=" << path;
                EXPECT_EQ(bool(is_null[i]), doc.is_null(path))
                    << "row=" << i << " path=" << path;
            }
        };

        // DOUBLE with STRING_TO_DOUBLE must not throw on {"\u0061":"12.5"}.
        {
            const auto packed = BuildProjectedIndex(raw,
                                                    DataType::DOUBLE,
                                                    "DOUBLE",
                                                    "/a",
                                                    16,
                                                    3,
                                                    HYBRID_INDEX_TYPE,
                                                    nullptr,
                                                    "STRING_TO_DOUBLE");
            auto reader = OpenV3(
                ScalarReaderBackends().Get<double>("JsonProjectedHybridDouble"),
                packed,
                {.row_count = raw.size(), .values = {{JSON_PATH, "/a"}}});
            const auto* json =
                dynamic_cast<const IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            check_raw_parity(*json, "/a");
            ExpectHits(json->Exists("/a"), raw.size(), {0, 3, 4, 5});
            ExpectHits(json->IsJsonNull("/a"), raw.size(), {0});
            auto resolved =
                json->Resolve("/a", JsonCastType::FromString("DOUBLE"));
            ASSERT_TRUE(static_cast<bool>(resolved));
            const auto* pred =
                dynamic_cast<const IScalarPredicateReader<double>*>(
                    resolved.get());
            ASSERT_NE(pred, nullptr);
            const double keys[2] = {12.5, 42.0};
            ExpectHits(pred->In(2, keys), raw.size(), {3, 5});
        }

        // VARCHAR must keep escaped string values ("x\ny") while rejecting
        // escaped keys ({"\u0061":...}).
        {
            const auto packed =
                BuildProjectedIndex(raw, DataType::VARCHAR, "VARCHAR", "/a");
            auto reader = OpenV3(
                ScalarReaderBackends().Get<std::string_view>(
                    "JsonProjectedHybridVarchar"),
                packed,
                {.row_count = raw.size(), .values = {{JSON_PATH, "/a"}}});
            const auto* json =
                dynamic_cast<const IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            check_raw_parity(*json, "/a");
            auto resolved =
                json->Resolve("/a", JsonCastType::FromString("VARCHAR"));
            const auto* pred =
                dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                    resolved.get());
            ASSERT_NE(pred, nullptr);
            const std::string_view escaped_val = "x\ny";
            ExpectHits(pred->In(1, &escaped_val), raw.size(), {4});
        }
    }

    // Escaped slash in key: {"a\/b":"x"} vs {"a/b":"x"} on /a~1b.
    {
        const std::vector<std::string> slash_rows = {
            R"({"a\/b":"x"})",  // 0: escaped slash key -> NoValue (matches raw)
            R"({"a/b":"x"})",   // 1: literal slash key -> Present
            R"({"a\/b":null})",  // 2: escaped slash key -> NoValue
            R"({"a/b":null})",   // 3: literal slash key -> JsonNull
        };
        const auto packed = BuildProjectedIndex(
            slash_rows, DataType::VARCHAR, "VARCHAR", "/a~1b");
        auto reader = OpenV3(
            ScalarReaderBackends().Get<std::string_view>(
                "JsonProjectedHybridVarchar"),
            packed,
            {.row_count = slash_rows.size(), .values = {{JSON_PATH, "/a~1b"}}});
        const auto* json = dynamic_cast<const IJsonIndexReader*>(reader.get());
        ASSERT_NE(json, nullptr);
        auto exists = json->Exists("/a~1b");
        auto is_null = json->IsJsonNull("/a~1b");
        for (size_t i = 0; i < slash_rows.size(); ++i) {
            const Json doc{simdjson::padded_string(slash_rows[i])};
            EXPECT_EQ(bool(exists[i]), doc.exist("/a~1b")) << i;
            EXPECT_EQ(bool(is_null[i]), doc.is_null("/a~1b")) << i;
        }
        ExpectHits(exists, slash_rows.size(), {1, 3});
        ExpectHits(is_null, slash_rows.size(), {3});
        auto resolved =
            json->Resolve("/a~1b", JsonCastType::FromString("VARCHAR"));
        const auto* pred =
            dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                resolved.get());
        ASSERT_NE(pred, nullptr);
        const std::string_view key = "x";
        ExpectHits(pred->In(1, &key), slash_rows.size(), {1});
    }

    // Root path ("") with backslashes in JSON string value still exists.
    {
        const std::vector<std::string> root_rows = {
            R"("\u0061")",
            R"("x\ny")",
            "null",
            "",
        };
        const auto packed =
            BuildProjectedIndex(root_rows, DataType::VARCHAR, "VARCHAR", "");
        auto reader = OpenV3(
            ScalarReaderBackends().Get<std::string_view>(
                "JsonProjectedHybridVarchar"),
            packed,
            {.row_count = root_rows.size(), .values = {{JSON_PATH, ""}}});
        const auto* json = dynamic_cast<const IJsonIndexReader*>(reader.get());
        ASSERT_NE(json, nullptr);
        ExpectHits(json->Exists(""), root_rows.size(), {0, 1, 2});
        ExpectHits(json->IsJsonNull(""), root_rows.size(), {2});
        auto resolved = json->Resolve("", JsonCastType::FromString("VARCHAR"));
        const auto* pred =
            dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                resolved.get());
        ASSERT_NE(pred, nullptr);
        const std::string_view key_a = "a";
        const std::string_view key_nl = "x\ny";
        ExpectHits(pred->In(1, &key_a), root_rows.size(), {0});
        ExpectHits(pred->In(1, &key_nl), root_rows.size(), {1});
    }
}

TEST(JsonProjectedHybridIndexBuilderTest,
     DualEscapedAndLiteralKeysAndUint64StringToDoubleMatchRaw) {
    // 1) Coexisting escaped and literal keys in the same object: presence,
    //    JSON null, legacy emptiness, and extracted values must all come from
    //    the literal-key member matching raw on-demand at_pointer.
    {
        const std::vector<std::string> dual_str_rows = {
            R"({"\u0061":"wrong","a":"right"})",  // 0: escaped first -> "right"
            R"({"a":"right","\u0061":"wrong"})",  // 1: literal first -> "right"
            R"({"\u0061":null,"a":"right"})",     // 2: null then val -> Present
            R"({"\u0061":"wrong","a":null})",  // 3: val then null -> JsonNull
            R"({"a":null,"\u0061":"wrong"})",  // 4: null then val -> JsonNull
        };
        const auto check_dual_str = [&](const IJsonIndexReader& json) {
            auto exists = json.Exists("/a");
            auto is_null = json.IsJsonNull("/a");
            for (size_t i = 0; i < dual_str_rows.size(); ++i) {
                const Json doc{simdjson::padded_string(dual_str_rows[i])};
                EXPECT_EQ(bool(exists[i]), doc.exist("/a")) << i;
                EXPECT_EQ(bool(is_null[i]), doc.is_null("/a")) << i;
            }
            ExpectHits(exists, dual_str_rows.size(), {0, 1, 2, 3, 4});
            ExpectHits(is_null, dual_str_rows.size(), {3, 4});
        };

        // VARCHAR across Hybrid (Bitmap/Inverted) and Sorted
        for (const auto& [index_type, backend_name] :
             {std::pair{HYBRID_INDEX_TYPE, "JsonProjectedHybridVarchar"},
              std::pair{ASCENDING_SORT, "JsonProjectedSortedVarchar"}}) {
            SCOPED_TRACE(index_type);
            const auto packed = BuildProjectedIndex(dual_str_rows,
                                                    DataType::VARCHAR,
                                                    "VARCHAR",
                                                    "/a",
                                                    16,
                                                    3,
                                                    index_type);
            auto reader = OpenV3(
                ScalarReaderBackends().Get<std::string_view>(backend_name),
                packed,
                {.row_count = dual_str_rows.size(),
                 .values = {{JSON_PATH, "/a"}}});
            const auto* json =
                dynamic_cast<const IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            check_dual_str(*json);
            auto resolved =
                json->Resolve("/a", JsonCastType::FromString("VARCHAR"));
            const auto* pred =
                dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                    resolved.get());
            ASSERT_NE(pred, nullptr);
            const std::string_view right = "right";
            const std::string_view wrong = "wrong";
            ExpectHits(pred->In(1, &right), dual_str_rows.size(), {0, 1, 2});
            ExpectHits(pred->In(1, &wrong), dual_str_rows.size(), {});
        }

        // NGRAM
        {
            const auto packed = BuildProjectedIndex(dual_str_rows,
                                                    DataType::VARCHAR,
                                                    "VARCHAR",
                                                    "/a",
                                                    16,
                                                    3,
                                                    NGRAM_INDEX_TYPE);
            auto reader =
                OpenV3(ScalarReaderBackends().Get<JsonProjectedString>(
                           "NgramJsonVarcharMin2Max4Heap"),
                       packed,
                       {.row_count = dual_str_rows.size(),
                        .values = {{JSON_PATH, "/a"}}});
            const auto* json =
                dynamic_cast<const IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            check_dual_str(*json);
            auto resolved =
                json->Resolve("/a", JsonCastType::FromString("VARCHAR"));
            const auto* ngram =
                dynamic_cast<const INgramReader*>(resolved.get());
            ASSERT_NE(ngram, nullptr);
            TargetBitmap right_cand(dual_str_rows.size(), true);
            ngram->Candidates("igh", PatternOp::InnerMatch, right_cand);
            ExpectHits(right_cand, dual_str_rows.size(), {0, 1, 2});
            TargetBitmap wrong_cand(dual_str_rows.size(), true);
            ngram->Candidates("ron", PatternOp::InnerMatch, wrong_cand);
            ExpectHits(wrong_cand, dual_str_rows.size(), {});
        }
    }

    // 2) UINT64 (2^63 and UINT64_MAX) and dual-key numeric strings under both
    //    default DOUBLE and DOUBLE + STRING_TO_DOUBLE.
    {
        const std::vector<std::string> num_rows = {
            R"({"a":9223372036854775808})",   // 0: 2^63 (uint64)
            R"({"a":18446744073709551615})",  // 1: UINT64_MAX
            R"({"\u0061":"12.5","a":"99.5"})",
            R"({"\u0061":"not_num","a":"99.5"})",
            R"({"\u0061":9223372036854775808,"a":18446744073709551615})",
            R"({"a":-5})",
        };
        constexpr double kPow2_63 =
            static_cast<double>(uint64_t{9223372036854775808ULL});
        constexpr double kUint64Max =
            static_cast<double>(std::numeric_limits<uint64_t>::max());

        // Plain DOUBLE: rows 0, 1, 4 are > 0; string rows 2, 3 are uncastable.
        {
            const auto packed =
                BuildProjectedIndex(num_rows, DataType::DOUBLE, "DOUBLE", "/a");
            auto reader = OpenV3(
                ScalarReaderBackends().Get<double>("JsonProjectedHybridDouble"),
                packed,
                {.row_count = num_rows.size(), .values = {{JSON_PATH, "/a"}}});
            const auto* json =
                dynamic_cast<const IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            auto resolved =
                json->Resolve("/a", JsonCastType::FromString("DOUBLE"));
            const auto* pred =
                dynamic_cast<const IScalarPredicateReader<double>*>(
                    resolved.get());
            ASSERT_NE(pred, nullptr);
            ExpectHits(pred->Range(0.0, CompareOp::GreaterThan),
                       num_rows.size(),
                       {0, 1, 4});
            const double keys[2] = {kPow2_63, kUint64Max};
            ExpectHits(pred->In(2, keys), num_rows.size(), {0, 1, 4});
        }

        // DOUBLE + STRING_TO_DOUBLE: rows 0, 1, 2, 3, 4 are all > 0;
        // row 4 picks literal "a" (UINT64_MAX), rows 2 & 3 pick 99.5 (not 12.5).
        {
            const auto packed = BuildProjectedIndex(num_rows,
                                                    DataType::DOUBLE,
                                                    "DOUBLE",
                                                    "/a",
                                                    16,
                                                    3,
                                                    HYBRID_INDEX_TYPE,
                                                    nullptr,
                                                    "STRING_TO_DOUBLE");
            auto reader = OpenV3(
                ScalarReaderBackends().Get<double>("JsonProjectedHybridDouble"),
                packed,
                {.row_count = num_rows.size(), .values = {{JSON_PATH, "/a"}}});
            const auto* json =
                dynamic_cast<const IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            auto resolved =
                json->Resolve("/a", JsonCastType::FromString("DOUBLE"));
            const auto* pred =
                dynamic_cast<const IScalarPredicateReader<double>*>(
                    resolved.get());
            ASSERT_NE(pred, nullptr);
            ExpectHits(pred->Range(0.0, CompareOp::GreaterThan),
                       num_rows.size(),
                       {0, 1, 2, 3, 4});
            const double k99_5 = 99.5;
            const double k12_5 = 12.5;
            ExpectHits(pred->In(1, &k99_5), num_rows.size(), {2, 3});
            ExpectHits(pred->In(1, &k12_5), num_rows.size(), {});
            ExpectHits(pred->In(1, &kPow2_63), num_rows.size(), {0});
            ExpectHits(pred->In(1, &kUint64Max), num_rows.size(), {1, 4});
        }
    }

    // 3) Dual-key empty container vs array: legacy emptiness and array elements
    //    must come from literal "a".
    {
        const std::vector<std::string> arr_rows = {
            R"({"\u0061":{},"a":[1,2]})",  // 0: literal "a" is [1,2]
            R"({"\u0061":[1,2],"a":{}})",  // 1: literal "a" is {} (not array)
        };
        const auto packed = BuildProjectedIndex(arr_rows,
                                                DataType::DOUBLE,
                                                "ARRAY_DOUBLE",
                                                "/a",
                                                16,
                                                5,
                                                HYBRID_INDEX_TYPE);
        auto reader = OpenV3(
            ScalarReaderBackends().Get<ArrayView>(
                "JsonProjectedHybridArrayDouble"),
            packed,
            {.row_count = arr_rows.size(), .values = {{JSON_PATH, "/a"}}},
            false,
            nullptr,
            5);
        const auto* json = dynamic_cast<const IJsonIndexReader*>(reader.get());
        ASSERT_NE(json, nullptr);
        ExpectHits(json->Exists("/a"), arr_rows.size(), {0, 1});
        ExpectHits(json->IsJsonNull("/a"), arr_rows.size(), {});
        auto resolved =
            json->Resolve("/a", JsonCastType::FromString("ARRAY_DOUBLE"));
        ASSERT_TRUE(static_cast<bool>(resolved));
        const auto* pred =
            dynamic_cast<const IScalarPredicateReader<double>*>(resolved.get());
        const auto* nulls = dynamic_cast<const INullReader*>(resolved.get());
        ASSERT_NE(pred, nullptr);
        ASSERT_NE(nulls, nullptr);
        const double key = 1.0;
        ExpectHits(pred->In(1, &key), arr_rows.size(), {0});
        ExpectHits(nulls->IsNotNull(), arr_rows.size(), {0});
    }
}

TEST(JsonProjectedHybridIndexBuilderTest,
     ResolvedMemberAllocationFailureThrowsMemAllocateFailed) {
    simdjson::dom::parser parser;

    // simdjson::padded_string uses new (std::nothrow) and leaves data()==nullptr
    // and size()==0 on allocation failure; that must surface as retriable
    // MemAllocateFailed (2034) rather than DataFormatBroken (2024).
    const simdjson::padded_string alloc_failed;
    ExpectSegcoreError(ErrorCode::MemAllocateFailed, [&] {
        static_cast<void>(indexbuilder::detail::ParseResolvedJsonMember(
            parser, R"("right")", alloc_failed));
    });

    // A truncated padded buffer must also report MemAllocateFailed.
    const simdjson::padded_string truncated("x", 1);
    ExpectSegcoreError(ErrorCode::MemAllocateFailed, [&] {
        static_cast<void>(indexbuilder::detail::ParseResolvedJsonMember(
            parser, R"("right")", truncated));
    });

    // A valid padded buffer parses cleanly and preserves the member value.
    const std::string_view valid_member = R"("right")";
    const simdjson::padded_string valid_padded(valid_member);
    const auto element = indexbuilder::detail::ParseResolvedJsonMember(
        parser, valid_member, valid_padded);
    ASSERT_EQ(element.type(), simdjson::dom::element_type::STRING);
    EXPECT_EQ(element.get_string().value(), "right");

    // Genuine malformed JSON (both with and without backslashes) must continue
    // to raise DataFormatBroken (2024).
    const simdjson::padded_string bad_padded("{bad", 4);
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(indexbuilder::detail::ParseResolvedJsonMember(
            parser, "{bad", bad_padded));
    });
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(
            BuildProjectedIndex({"{bad"}, DataType::VARCHAR, "VARCHAR", "/a"));
    });
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(BuildProjectedIndex(
            {R"({"a":"x\ny", bad})"}, DataType::VARCHAR, "VARCHAR", "/a"));
    });
}

}  // namespace
}  // namespace milvus::index::test
