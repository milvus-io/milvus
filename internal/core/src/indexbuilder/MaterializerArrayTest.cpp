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

#include <arrow/builder.h>
#include <gtest/gtest.h>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <functional>
#include <initializer_list>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "common/EasyAssert.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "indexbuilder/BuildInputMaterializer.h"
#include "indexbuilder/VectorBuildMaterializer.h"
#include "indexbuilder/VectorDiskBuildMaterializer.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "storage/Util.h"

namespace milvus::indexbuilder {
namespace {
template <typename Input>
class InspectMaterializedInput final : public index::IArtifactBuilder<Input> {
 public:
    explicit InspectMaterializedInput(std::function<void(const Input&)> inspect,
                                      bool use_memory)
        : inspect_(std::move(inspect)), use_memory_(use_memory) {
    }
    index::BuilderInputSpec
    InputSpec() const override {
        return {.use_memory = use_memory_};
    }

    storage::ArtifactPtr
        Build(typename index::BuildArgument<Input>::type input) &&
        override {
        inspect_(input);
        return nullptr;
    }

 private:
    std::function<void(const Input&)> inspect_;
    bool use_memory_;
};

template <typename Input>
void
RegisterInspector(const std::string& family,
                  std::function<void(const Input&)> inspect,
                  bool use_memory = false) {
    index::BuilderRegistry<Input>::Instance().Register(
        family, [inspect, use_memory](const index::BuildParams&) {
            return std::make_unique<InspectMaterializedInput<Input>>(
                inspect, use_memory);
        });
}

TEST(MaterializerArrayTest, ScalarPreservesParentAndElementValidity) {
    using Input = index::ScalarBuildInput<ArrayView>;
    RegisterInspector<Input>("test_array_views", [](const Input& input) {
        ASSERT_EQ(input.batches.size(), 1);
        const auto& batch = input.batches[0];
        ASSERT_EQ(batch.values.size(), 3);
        EXPECT_TRUE(batch.validity[0]);
        EXPECT_FALSE(batch.validity[1]);
        EXPECT_TRUE(batch.validity[2]);
        EXPECT_EQ(batch.values[1].length(), 0);
        EXPECT_EQ(batch.values[2].get_data_unchecked<int32_t>(0), 7);
        EXPECT_TRUE(batch.values[0].is_element_valid(0));
        EXPECT_FALSE(batch.values[0].is_element_valid(1));
    });
    int32_t first[] = {3, 0};
    int32_t last[] = {7};
    uint64_t elements = 1;
    Array rows[] = {Array(reinterpret_cast<char*>(first),
                          2,
                          sizeof(first),
                          DataType::INT32,
                          nullptr,
                          &elements,
                          true),
                    Array(),
                    Array(reinterpret_cast<char*>(last),
                          1,
                          sizeof(last),
                          DataType::INT32,
                          nullptr)};
    auto data = std::make_shared<FieldData<Array>>(DataType::ARRAY, true);
    uint8_t parents = 5;
    data->FillFieldData(rows, &parents, 3, 0);
    auto materializer = MakeScalarBuildInputMaterializer(
        DataType::ARRAY,
        DataType::INT32,
        3,
        "test_array_views",
        {{"array_element_type", static_cast<int>(DataType::INT32)}});
    materializer->Add(data);
    std::move(*materializer).Build();
}

FieldDataPtr
NestedIntArrayRows(const std::vector<ScalarFieldProto>& rows,
                   const uint8_t* parent_validity) {
    std::vector<Array> values;
    values.reserve(rows.size());
    for (const auto& row : rows) {
        values.emplace_back(row);
    }
    const bool nullable = parent_validity != nullptr;
    auto field_data =
        std::make_shared<FieldData<Array>>(DataType::ARRAY, nullable);
    if (nullable) {
        field_data->FillFieldData(
            values.data(), parent_validity, values.size(), 0);
    } else {
        field_data->FillFieldData(values.data(), values.size());
    }
    return field_data;
}

template <typename T>
index::IIndexReaderBasePtr
BuildNestedReader(const std::vector<ScalarFieldProto>& rows,
                  const uint8_t* parent_validity,
                  std::string_view backend_name,
                  std::size_t element_count) {
    const auto& backend =
        index::test::ScalarReaderBackends().Get<T>(backend_name);
    auto materializer = MakeScalarBuildInputMaterializer(
        DataType::ARRAY,
        index::test::detail::ScalarTestType<T>(),
        rows.size(),
        backend.Family(),
        backend.BuildParams());
    materializer->Add(NestedIntArrayRows(rows, parent_validity));
    auto artifact = std::move(*materializer).Build();
    EXPECT_NE(artifact, nullptr);
    if (!artifact) {
        return nullptr;
    }
    const auto persisted = index::test::SerializeV3(*artifact);
    return index::test::OpenV3(
        backend, persisted, {.row_count = element_count});
}

template <typename T>
void
ExpectNestedHits(const index::IIndexReaderBase& reader,
                 T key,
                 std::initializer_list<size_t> offsets) {
    const auto* predicate =
        dynamic_cast<const index::IScalarPredicateReader<T>*>(&reader);
    ASSERT_NE(predicate, nullptr);
    const auto result = predicate->In(1, &key);
    std::vector<bool> expected(reader.Count(), false);
    for (const auto offset : offsets) {
        ASSERT_LT(offset, expected.size());
        expected[offset] = true;
    }
    ASSERT_EQ(result.size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(static_cast<bool>(result[i]), expected[i]) << i;
    }
}

TEST(MaterializerArrayTest,
     NullParentsBeforeValidNestedElementsSurviveRoundTrip) {
    std::vector<ScalarFieldProto> rows(6);
    rows[1].mutable_int_data()->add_data(10);
    rows[1].mutable_int_data()->add_data(20);
    rows[3].mutable_int_data();  // valid empty INT32 array
    rows[4].mutable_int_data()->add_data(20);
    rows[4].mutable_int_data()->add_data(30);
    rows[5].mutable_int_data()->add_data(30);
    const uint8_t parent_validity = 0b00111010;

    for (const auto name : {"BitmapInt32Nested", "SortedInt32Nested"}) {
        SCOPED_TRACE(name);
        auto reader =
            BuildNestedReader<int32_t>(rows, &parent_validity, name, 5);
        ASSERT_NE(reader, nullptr);
        EXPECT_EQ(reader->CoordDomain(), index::Domain::Element);
        EXPECT_EQ(reader->Count(), 5);
        ExpectNestedHits<int32_t>(*reader, 10, {0});
        ExpectNestedHits<int32_t>(*reader, 20, {1, 2});
        ExpectNestedHits<int32_t>(*reader, 30, {3, 4});
        const auto* predicate =
            dynamic_cast<const index::IScalarPredicateReader<int32_t>*>(
                reader.get());
        ASSERT_NE(predicate, nullptr);
        const auto range = predicate->Range(15, index::CompareOp::GreaterThan);
        ASSERT_EQ(range.size(), 5);
        EXPECT_FALSE(range[0]);
        for (size_t i = 1; i < 5; ++i) {
            EXPECT_TRUE(range[i]);
        }
    }
}

template <typename T>
void
CheckNarrowNestedStride(std::string_view backend_name, int32_t large_value) {
    std::vector<ScalarFieldProto> rows(3);
    rows[0].mutable_int_data()->add_data(5);
    rows[0].mutable_int_data()->add_data(-3);
    rows[1].mutable_int_data()->add_data(-3);
    rows[1].mutable_int_data()->add_data(large_value);
    rows[2].mutable_int_data()->add_data(large_value);
    auto reader = BuildNestedReader<T>(rows, nullptr, backend_name, 5);
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(reader->Count(), 5);
    ExpectNestedHits<T>(*reader, static_cast<T>(-3), {1, 2});
    ExpectNestedHits<T>(*reader, static_cast<T>(large_value), {3, 4});
}

TEST(MaterializerArrayTest, NarrowIntNestedElementsUseInt32StorageStride) {
    CheckNarrowNestedStride<int8_t>("BitmapInt8Nested", 100);
    CheckNarrowNestedStride<int16_t>("BitmapInt16Nested", 300);
}

Config
EmbeddingListParams() {
    return {{index::METRIC_TYPE, "MAX_SIM"}};
}

Config
ElementLevelParams() {
    return {{index::METRIC_TYPE, "L2"}};
}

FieldDataPtr
CompactEmbeddingLists() {
    uint64_t selected = 5;
    uint64_t none = 0;
    float values[] = {1, 2, 3, 4};
    VectorArray rows[] = {VectorArray(values,
                                      3,
                                      2,
                                      DataType::VECTOR_FLOAT,
                                      TargetBitmapView(&selected, 3),
                                      true),
                          VectorArray(nullptr,
                                      2,
                                      2,
                                      DataType::VECTOR_FLOAT,
                                      TargetBitmapView(&none, 2),
                                      true)};
    auto data =
        std::make_shared<FieldData<VectorArray>>(2, DataType::VECTOR_FLOAT);
    data->FillFieldData(rows, 2);
    return data;
}

TEST(MaterializerArrayTest, ResidentEmbeddingListsUsePhysicalElements) {
    using Input = index::VectorBuildInput<float>;
    RegisterInspector<Input>("test_compact_vectors", [](const Input& input) {
        ASSERT_NE(input.owned_tensor, nullptr);
        EXPECT_EQ(reinterpret_cast<const float*>(input.owned_tensor.get()),
                  input.physical_values.data());
        EXPECT_EQ(input.logical_rows, 2);
        EXPECT_EQ(input.physical_rows, 2);
        EXPECT_EQ((std::vector<float>(input.physical_values.begin(),
                                      input.physical_values.end())),
                  (std::vector<float>{1, 2, 3, 4}));
        ASSERT_TRUE(input.embedding_offsets.has_value());
        EXPECT_EQ((std::vector<size_t>(input.embedding_offsets->begin(),
                                       input.embedding_offsets->end())),
                  (std::vector<size_t>{0, 2, 2}));
    });
    for (const int64_t bytes : {0, 8, 16, 64}) {
        VectorBuildMaterializer materializer(DataType::VECTOR_ARRAY,
                                             DataType::VECTOR_FLOAT,
                                             2,
                                             false,
                                             2,
                                             "test_compact_vectors",
                                             EmbeddingListParams(),
                                             nullptr,
                                             bytes);
        materializer.Add(CompactEmbeddingLists());
        std::move(materializer).Build();
    }
}

TEST(MaterializerArrayTest,
     NullableEmbeddingListsKeepLogicalRowsAcrossBatches) {
    using Input = index::VectorBuildInput<float>;
    for (const bool all_null : {false, true}) {
        const auto family = std::string("test_nullable_embedding_lists_") +
                            (all_null ? "null" : "mixed");
        RegisterInspector<Input>(family, [all_null](const Input& input) {
            EXPECT_EQ(input.logical_rows, 4);
            EXPECT_EQ(input.physical_rows, all_null ? 0 : 2);
            EXPECT_EQ(input.owned_tensor != nullptr, !all_null);
            EXPECT_EQ(input.physical_values.size(), all_null ? 0 : 4);
            ASSERT_TRUE(input.embedding_offsets.has_value());
            const std::vector<size_t> offsets(input.embedding_offsets->begin(),
                                              input.embedding_offsets->end());
            const auto expected = all_null ? std::vector<size_t>{0}
                                           : std::vector<size_t>{0, 0, 2};
            EXPECT_EQ(offsets, expected);
            for (size_t row = 0; row < 4; ++row) {
                EXPECT_EQ(input.parent_validity[row],
                          !all_null && (row == 1 || row == 2));
            }
            if (!all_null) {
                EXPECT_EQ((std::vector<float>(input.physical_values.begin(),
                                              input.physical_values.end())),
                          (std::vector<float>{1, 2, 3, 4}));
            }
        });
        for (const int64_t bytes : {0, 64}) {
            VectorBuildMaterializer materializer(DataType::VECTOR_ARRAY,
                                                 DataType::VECTOR_FLOAT,
                                                 2,
                                                 false,
                                                 4,
                                                 family,
                                                 EmbeddingListParams(),
                                                 nullptr,
                                                 bytes);
            const float values[] = {1, 2, 3, 4};
            VectorArray lists[] = {
                VectorArray(nullptr, 0, 2, DataType::VECTOR_FLOAT),
                VectorArray(values, 2, 2, DataType::VECTOR_FLOAT)};
            for (size_t i = 0; i < 2; ++i) {
                auto batch = std::make_shared<FieldData<VectorArray>>(
                    2, DataType::VECTOR_FLOAT, true);
                const uint8_t validity = all_null ? 0 : (i == 0 ? 2 : 1);
                batch->FillFieldData(lists + i, &validity, 2, 0);
                materializer.Add(batch);
            }
            std::move(materializer).Build();
        }
    }
}

TEST(MaterializerArrayTest, DiskEmbeddingListsUsePhysicalElements) {
    using Input = index::PreparedVectorBuildFiles<float>;
    RegisterInspector<Input>(
        "test_compact_disk_vectors",
        [](const Input& input) {
            std::ifstream raw(input.raw_path, std::ios::binary);
            uint32_t header[2]{};
            raw.read(reinterpret_cast<char*>(header), sizeof(header));
            EXPECT_EQ(header[0], 2);
            EXPECT_EQ(header[1], 2);
            float values[4]{};
            if (input.dataset) {
                EXPECT_FALSE(input.raw_file_complete);
                auto tensor = input.dataset->TakeBuildTensor();
                ASSERT_NE(tensor, nullptr);
                std::memcpy(values, tensor.get(), sizeof(values));
            } else {
                EXPECT_TRUE(input.raw_file_complete);
                raw.read(reinterpret_cast<char*>(values), sizeof(values));
                ASSERT_TRUE(raw.good());
            }
            EXPECT_EQ((std::vector<float>(values, values + 4)),
                      (std::vector<float>{1, 2, 3, 4}));
            EXPECT_EQ(raw.peek(), std::char_traits<char>::eof());
            ASSERT_TRUE(input.embedding_offsets_path.has_value());
            std::ifstream offsets(*input.embedding_offsets_path,
                                  std::ios::binary);
            size_t count = 0;
            offsets.read(reinterpret_cast<char*>(&count), sizeof(count));
            ASSERT_EQ(count, 3);
            size_t values_offsets[3]{};
            offsets.read(reinterpret_cast<char*>(values_offsets),
                         sizeof(values_offsets));
            ASSERT_TRUE(offsets.good());
            EXPECT_EQ((std::vector<size_t>(values_offsets, values_offsets + 3)),
                      (std::vector<size_t>{0, 2, 2}));
        },
        true);
    for (const int64_t bytes : {0, 8, 16, 64}) {
        VectorDiskBuildMaterializer materializer("/tmp",
                                                 DataType::VECTOR_ARRAY,
                                                 DataType::VECTOR_FLOAT,
                                                 2,
                                                 false,
                                                 false,
                                                 2,
                                                 "test_compact_disk_vectors",
                                                 EmbeddingListParams(),
                                                 nullptr,
                                                 bytes);
        materializer.Add(CompactEmbeddingLists());
        materializer.FinishPrimary();
        std::move(materializer).Build();
    }
}

// An element-level metric turns VECTOR_ARRAY into ordinary input in the
// logical element domain: no offsets, and the element validity of an
// element-nullable field (row 0 holds elements 0..2, row 1 elements 3..4).
TEST(MaterializerArrayTest, ResidentElementLevelUsesElementValidity) {
    using Input = index::VectorBuildInput<float>;
    bool inspected = false;
    RegisterInspector<Input>(
        "test_element_level_vectors", [&](const Input& input) {
            inspected = true;
            EXPECT_EQ(input.logical_rows, 5);
            EXPECT_EQ(input.physical_rows, 2);
            EXPECT_EQ((std::vector<float>(input.physical_values.begin(),
                                          input.physical_values.end())),
                      (std::vector<float>{1, 2, 3, 4}));
            EXPECT_FALSE(input.embedding_offsets.has_value());
            ASSERT_TRUE(static_cast<bool>(input.parent_validity));
            const std::vector<bool> expected{true, false, true, false, false};
            for (int64_t i = 0; i < 5; ++i) {
                EXPECT_EQ(input.parent_validity[i], expected[i]) << i;
            }
        });
    VectorBuildMaterializer materializer(DataType::VECTOR_ARRAY,
                                         DataType::VECTOR_FLOAT,
                                         2,
                                         true,
                                         2,
                                         "test_element_level_vectors",
                                         ElementLevelParams());
    materializer.Add(CompactEmbeddingLists());
    std::move(materializer).Build();
    EXPECT_TRUE(inspected);
}

TEST(MaterializerArrayTest, ResidentElementNullableRejectsEmbeddingList) {
    EXPECT_THROW(VectorBuildMaterializer(DataType::VECTOR_ARRAY,
                                         DataType::VECTOR_FLOAT,
                                         2,
                                         true,
                                         2,
                                         "test_compact_vectors",
                                         EmbeddingListParams()),
                 SegcoreError);
}

TEST(MaterializerArrayTest, DiskElementLevelWritesElementValidity) {
    using Input = index::PreparedVectorBuildFiles<float>;
    bool inspected = false;
    RegisterInspector<Input>(
        "test_element_level_disk_vectors", [&](const Input& input) {
            inspected = true;
            std::ifstream raw(input.raw_path, std::ios::binary);
            uint32_t header[2]{};
            raw.read(reinterpret_cast<char*>(header), sizeof(header));
            EXPECT_EQ(header[0], 2);
            EXPECT_EQ(header[1], 2);
            EXPECT_FALSE(input.embedding_offsets_path.has_value());
            ASSERT_TRUE(input.validity_path.has_value());
            std::ifstream valid(*input.validity_path, std::ios::binary);
            uint64_t count = 0;
            valid.read(reinterpret_cast<char*>(&count), sizeof(count));
            EXPECT_EQ(count, 5);
            uint8_t bits = 0;
            valid.read(reinterpret_cast<char*>(&bits), sizeof(bits));
            ASSERT_TRUE(valid.good());
            EXPECT_EQ(bits, 0b00101);
        });
    VectorDiskBuildMaterializer materializer("/tmp",
                                             DataType::VECTOR_ARRAY,
                                             DataType::VECTOR_FLOAT,
                                             2,
                                             false,
                                             true,
                                             2,
                                             "test_element_level_disk_vectors",
                                             ElementLevelParams());
    materializer.Add(CompactEmbeddingLists());
    materializer.FinishPrimary();
    EXPECT_TRUE(materializer.RequiresEngineBuild());
    std::move(materializer).Build();
    EXPECT_TRUE(inspected);
}

TEST(MaterializerArrayTest, StructElementLimitAcrossBatches) {
    size_t count = 0;
    AddNestedElementCount(count, std::numeric_limits<int32_t>::max() - 3);
    AddNestedElementCount(count, 2);
    AddNestedElementCount(count, 0);
    EXPECT_THROW(AddNestedElementCount(count, 1), SegcoreError);
    EXPECT_THROW(
        AddNestedElementCount(count, std::numeric_limits<size_t>::max()),
        SegcoreError);
}

TEST(MaterializerArrayTest, NestedElementNullableNativeListArrayMaterializes) {
    auto make_native_list =
        []<typename BuilderT, typename ElemT>(
            proto::schema::DataType leaf_proto,
            bool parent_nullable,
            const std::vector<std::optional<std::vector<std::optional<ElemT>>>>&
                rows) {
            proto::schema::TypeSchema schema;
            schema.set_nullable(parent_nullable);
            auto* elem = schema.mutable_array_element();
            elem->set_nullable(true);
            elem->set_leaf_type(leaf_proto);

            auto child = std::make_shared<BuilderT>();
            arrow::ListBuilder list(arrow::default_memory_pool(), child);
            for (const auto& row : rows) {
                if (!row.has_value()) {
                    EXPECT_TRUE(list.AppendNull().ok());
                    continue;
                }
                EXPECT_TRUE(list.Append().ok());
                for (const auto& v : *row) {
                    EXPECT_TRUE((v.has_value() ? child->Append(*v)
                                               : child->AppendNull())
                                    .ok());
                }
            }
            std::shared_ptr<arrow::Array> arr;
            EXPECT_TRUE(list.Finish(&arr).ok());
            auto fd = storage::CreateFieldData(
                DataType::ARRAY, DataType::NONE, parent_nullable, 1, 0, schema);
            fd->FillFieldData(arr);
            return fd;
        };

    auto run_nested = []<typename InputT>(DataType elem_type,
                                          int64_t expected_rows,
                                          const std::string& tag,
                                          const FieldDataPtr& fd,
                                          auto&& inspect) {
        bool inspected = false;
        RegisterInspector<index::ScalarBuildInput<InputT>>(
            tag, [&](const index::ScalarBuildInput<InputT>& input) {
                inspected = true;
                inspect(input);
            });
        auto m = MakeScalarBuildInputMaterializer(
            DataType::ARRAY,
            elem_type,
            expected_rows,
            tag,
            {{"nested", true},
             {"array_element_type", static_cast<int>(elem_type)},
             {index::ELEMENT_NULLABLE, true}});
        m->Add(fd);
        std::move(*m).Build();
        EXPECT_TRUE(inspected);
    };

    // Int64 native list with element nulls + null parent row + empty row.
    {
        using Row = std::optional<std::vector<std::optional<int64_t>>>;
        auto fd =
            make_native_list.template operator()<arrow::Int64Builder, int64_t>(
                proto::schema::DataType::Int64,
                true,
                std::vector<Row>{
                    std::vector<std::optional<int64_t>>{10, std::nullopt, 20},
                    std::nullopt,
                    std::vector<std::optional<int64_t>>{},
                    std::vector<std::optional<int64_t>>{std::nullopt, 30}});

        RegisterInspector<index::ScalarBuildInput<ArrayView>>(
            "test_reject_native_array", [](const auto&) { FAIL(); });
        auto ordinary = MakeScalarBuildInputMaterializer(
            DataType::ARRAY,
            DataType::INT64,
            4,
            "test_reject_native_array",
            {{"array_element_type", static_cast<int>(DataType::INT64)}});
        EXPECT_THROW(ordinary->Add(fd), SegcoreError);

        run_nested.template operator()<int64_t>(
            DataType::INT64,
            4,
            "test_nested_elem_null_i64",
            fd,
            [](const auto& input) {
                ASSERT_EQ(input.batches.size(), 1);
                const auto& batch = input.batches[0];
                ASSERT_EQ(batch.values.size(), 5);
                ASSERT_TRUE(batch.validity.is_packed());
                EXPECT_EQ(batch.values[0], 10);
                EXPECT_EQ(batch.values[2], 20);
                EXPECT_EQ(batch.values[4], 30);
                const std::array<bool, 5> expected{
                    true, false, true, false, true};
                for (size_t i = 0; i < 5; ++i) {
                    EXPECT_EQ(batch.validity[i], expected[i]) << i;
                }
            });
    }

    // Bool native list with element nulls crossing a packed-byte boundary.
    {
        std::vector<std::optional<bool>> elems;
        for (int i = 0; i < 18; ++i) {
            elems.push_back((i == 9 || i == 16)
                                ? std::nullopt
                                : std::optional<bool>(i % 2 == 0));
        }
        auto fd =
            make_native_list.template operator()<arrow::BooleanBuilder, bool>(
                proto::schema::DataType::Bool, false, {elems});
        run_nested.template operator()<bool>(
            DataType::BOOL,
            1,
            "test_nested_elem_null_bool",
            fd,
            [](const auto& input) {
                ASSERT_EQ(input.batches.size(), 1);
                const auto& batch = input.batches[0];
                ASSERT_EQ(batch.values.size(), 18);
                ASSERT_TRUE(batch.validity.is_packed());
                for (int i = 0; i < 18; ++i) {
                    const bool valid = i != 9 && i != 16;
                    EXPECT_EQ(batch.validity[i], valid) << i;
                    EXPECT_EQ(batch.values[i], valid && i % 2 == 0) << i;
                }
            });
    }

    // VarChar native list with element nulls + null parent row.
    {
        using Row = std::optional<std::vector<std::optional<std::string>>>;
        auto fd = make_native_list.template operator()<arrow::StringBuilder,
                                                       std::string>(
            proto::schema::DataType::VarChar,
            true,
            std::vector<Row>{
                std::vector<std::optional<std::string>>{"alpha", std::nullopt},
                std::nullopt,
                std::vector<std::optional<std::string>>{"beta"}});
        run_nested.template operator()<std::string_view>(
            DataType::VARCHAR,
            3,
            "test_nested_elem_null_str",
            fd,
            [](const auto& input) {
                ASSERT_EQ(input.batches.size(), 1);
                const auto& batch = input.batches[0];
                ASSERT_EQ(batch.values.size(), 3);
                ASSERT_TRUE(static_cast<bool>(batch.validity));
                EXPECT_TRUE(batch.validity[0]);
                EXPECT_EQ(batch.values[0], "alpha");
                EXPECT_FALSE(batch.validity[1]);
                EXPECT_TRUE(batch.validity[2]);
                EXPECT_EQ(batch.values[2], "beta");
            });
    }
}
}  // namespace
}  // namespace milvus::indexbuilder
