// Copyright (C) 2019-2025 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <fmt/core.h>
#include <gtest/gtest.h>
#include <numeric>
#include <stddef.h>
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "cachinglayer/Utils.h"
#include "common/Array.h"
#include "common/StructElementOffsets.h"
#include "common/Chunk.h"
#include "common/FieldMeta.h"
#include "common/ColumnarArrayChunk.h"
#include "common/Json.h"
#include "common/Span.h"
#include "common/Types.h"
#include "filemanager/InputStream.h"
#include "gtest/gtest.h"
#include "mmap/Types.h"
#include "pb/schema.pb.h"
#include "segcore/storagev1translator/ChunkTranslator.h"
#include "segcore/storagev1translator/DefaultValueChunkTranslator.h"
#include "test_utils/Constants.h"

using namespace milvus;
using namespace milvus::segcore::storagev1translator;

std::unique_ptr<DefaultValueChunkTranslator>
MakeDefaultValueChunkTranslatorForTest(
    int64_t segment_id,
    FieldMeta field_meta,
    FieldDataInfo field_data_info,
    bool use_mmap,
    bool mmap_populate,
    std::shared_ptr<const IStructElementOffsets> struct_offsets = nullptr) {
    return std::make_unique<DefaultValueChunkTranslator>(
        segment_id,
        std::move(field_meta),
        std::move(field_data_info),
        use_mmap,
        mmap_populate,
        /*warmup_policy=*/"",
        MmapChunkWritebackMode::Disabled,
        std::move(struct_offsets));
}

class DefaultValueChunkTranslatorTest : public ::testing::TestWithParam<bool> {
 protected:
    void
    SetUp() override {
        // Create a unique temp directory for mmap tests
        temp_dir_ = std::filesystem::path(TestLocalPath) /
                    ("milvus_param_test_" + std::to_string(segment_id_) + "_" +
                     std::to_string(reinterpret_cast<uintptr_t>(this)));
        std::filesystem::create_directories(temp_dir_);
    }

    void
    TearDown() override {
        // Clean up temp directory
        if (std::filesystem::exists(temp_dir_)) {
            std::filesystem::remove_all(temp_dir_);
        }
    }

    // Helper to get mmap_dir_path based on use_mmap parameter
    std::string
    getMmapDirPath() const {
        return GetParam() ? temp_dir_.string() : "";
    }

    std::filesystem::path temp_dir_;
    int64_t segment_id_ = 12345;
};

// Test basic int64 field with default value
TEST_P(DefaultValueChunkTranslatorTest, TestInt64WithDefaultValue) {
    bool use_mmap = GetParam();
    int64_t row_count = 1000;
    int64_t default_value = 42;

    // Create field meta with default value
    DefaultValueType value_field;
    value_field.set_long_data(default_value);
    FieldMeta field_meta(FieldName("test_int64"),
                         FieldId(101),
                         DataType::INT64,
                         false,
                         value_field);

    FieldDataInfo field_data_info(101, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    // Test num_cells
    EXPECT_GT(translator->num_cells(), 0);

    // Test cell_id_of - should be identical mapping
    for (size_t i = 0; i < translator->num_cells(); ++i) {
        EXPECT_EQ(translator->cell_id_of(i), i);
    }

    // Test estimated_loading_usage
    auto [usage, peak_usage, shared_overhead] =
        translator->estimated_loading_usage({0});
    if (use_mmap) {
        EXPECT_GT(usage.file_bytes, 0);
    } else {
        EXPECT_GT(usage.memory_bytes, 0);
    }

    // Test get_cells
    std::vector<cachinglayer::cid_t> cids = {0};
    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), 1);

    auto& [cid, chunk] = cells[0];
    EXPECT_EQ(cid, 0);
    ASSERT_NE(chunk, nullptr);

    // Verify the chunk contains default values
    auto fixed_chunk = static_cast<FixedWidthChunk*>(chunk.get());
    auto span = fixed_chunk->Span();
    EXPECT_GT(span.row_count(), 0);

    for (size_t i = 0; i < span.row_count(); ++i) {
        auto value = *reinterpret_cast<int64_t*>((char*)span.data() +
                                                 i * span.element_sizeof());
        EXPECT_EQ(value, default_value);
    }
}

// Test int64 field without default value (nulls)
TEST_P(DefaultValueChunkTranslatorTest, TestInt64WithoutDefaultValue) {
    bool use_mmap = GetParam();
    int64_t row_count = 500;

    FieldMeta field_meta(FieldName("test_int64_null"),
                         FieldId(102),
                         DataType::INT64,
                         true,
                         std::nullopt);

    FieldDataInfo field_data_info(102, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    EXPECT_GT(translator->num_cells(), 0);

    std::vector<cachinglayer::cid_t> cids = {0};
    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), 1);

    auto& [cid, chunk] = cells[0];
    auto fixed_chunk = static_cast<FixedWidthChunk*>(chunk.get());
    auto span = fixed_chunk->Span();
    EXPECT_GT(span.row_count(), 0);

    // All values should be marked as invalid (null)
    for (size_t i = 0; i < span.row_count(); ++i) {
        EXPECT_FALSE(fixed_chunk->isValid(i));
    }
}

TEST_P(DefaultValueChunkTranslatorTest, NativeListNullBackfill) {
    FieldMeta field_meta(FieldName("struct_array[values]"),
                         FieldId(103),
                         DataType::ARRAY,
                         DataType::INT16,
                         true,
                         true,
                         std::nullopt);
    FieldDataInfo info(103, 5, getMmapDirPath());
    auto translator = MakeDefaultValueChunkTranslatorForTest(
        segment_id_, field_meta, info, GetParam(), true);
    std::vector<cachinglayer::cid_t> cids = {0};
    auto cells = translator->get_cells(nullptr, cids);
    ASSERT_EQ(cells.size(), 1);
    auto* chunk = dynamic_cast<ColumnarArrayChunk*>(cells[0].second.get());
    ASSERT_NE(chunk, nullptr);
    ASSERT_EQ(chunk->RowNums(), 5);
    for (int i = 0; i < 5; ++i) {
        EXPECT_FALSE(chunk->is_valid(i));
        EXPECT_EQ(chunk->offsets()[i], chunk->offsets()[i + 1]);
        EXPECT_EQ(chunk->output_data(i).data_case(),
                  ScalarFieldProto::DATA_NOT_SET);
    }
}

TEST_P(DefaultValueChunkTranslatorTest, StructOffsetsBackfillNullElements) {
    auto offsets = std::make_shared<StructElementOffsetsGrowing>();
    const int32_t lengths[] = {2, 0, 3};
    offsets->Insert(0, lengths, 3);

    FieldMeta scalar(FieldName("items[scalar]"),
                     FieldId(1401),
                     DataType::ARRAY,
                     DataType::INT64,
                     false,
                     true,
                     std::nullopt);
    proto::schema::TypeSchema nested_type;
    nested_type.set_nullable(false);
    auto* inner = nested_type.mutable_array_element();
    inner->set_nullable(true);
    inner->mutable_array_element()->set_leaf_type(
        proto::schema::DataType::Int32);
    FieldMeta nested(FieldName("items[nested]"),
                     FieldId(1402),
                     DataType::ARRAY,
                     DataType::ARRAY,
                     false,
                     true,
                     std::nullopt,
                     "",
                     nested_type);
    for (const auto& meta : {scalar, nested}) {
        FieldDataInfo info(meta.get_id().get(), 3, getMmapDirPath());
        auto translator = MakeDefaultValueChunkTranslatorForTest(
            segment_id_, meta, info, GetParam(), true, offsets);
        auto cells = translator->get_cells(nullptr, {0});
        ASSERT_EQ(cells.size(), 1);
        auto* chunk = dynamic_cast<ColumnarArrayChunk*>(cells[0].second.get());
        ASSERT_NE(chunk, nullptr);
        for (int i = 0; i < 3; ++i) {
            EXPECT_TRUE(chunk->is_valid(i));
            EXPECT_EQ(chunk->offsets()[i + 1] - chunk->offsets()[i],
                      lengths[i]);
            auto row = chunk->output_data(i);
            EXPECT_EQ(row.valid_data_size(), lengths[i]);
            for (bool valid : row.valid_data()) {
                EXPECT_FALSE(valid);
            }
        }
    }

    FieldMeta vectors(FieldName("items[vectors]"),
                      FieldId(1403),
                      DataType::VECTOR_ARRAY,
                      DataType::VECTOR_FLOAT,
                      4,
                      std::nullopt,
                      false,
                      true);
    FieldDataInfo info(1403, 3, getMmapDirPath());
    auto translator = MakeDefaultValueChunkTranslatorForTest(
        segment_id_, vectors, info, GetParam(), true, offsets);
    auto cells = translator->get_cells(nullptr, {0});
    ASSERT_EQ(cells.size(), 1);
    auto* chunk = dynamic_cast<VectorArrayChunk*>(cells[0].second.get());
    ASSERT_NE(chunk, nullptr);
    auto [views, validity] = chunk->Views();
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(views[i].length(), lengths[i]);
        EXPECT_EQ(chunk->Offsets()[i + 1] - chunk->Offsets()[i], 0);
        EXPECT_TRUE(chunk->isValid(i));
    }

    auto zero_offsets = std::make_shared<StructElementOffsetsGrowing>();
    const int32_t zero_lengths[] = {0, 0, 0};
    zero_offsets->Insert(0, zero_lengths, 3);
    FieldMeta nullable_scalar(FieldName("items[nullable_scalar]"),
                              FieldId(1404),
                              DataType::ARRAY,
                              DataType::INT64,
                              true,
                              true,
                              std::nullopt);
    auto nullable_nested_type = nested_type;
    nullable_nested_type.set_nullable(true);
    FieldMeta nullable_nested(FieldName("items[nullable_nested]"),
                              FieldId(1405),
                              DataType::ARRAY,
                              DataType::ARRAY,
                              true,
                              true,
                              std::nullopt,
                              "",
                              nullable_nested_type);
    for (const auto& meta : {nullable_scalar, nullable_nested}) {
        FieldDataInfo null_info(meta.get_id().get(), 3, getMmapDirPath());
        auto null_translator = MakeDefaultValueChunkTranslatorForTest(
            segment_id_, meta, null_info, GetParam(), true, zero_offsets);
        auto null_cells = null_translator->get_cells(nullptr, {0});
        ASSERT_EQ(null_cells.size(), 1);
        auto* null_chunk =
            dynamic_cast<ColumnarArrayChunk*>(null_cells[0].second.get());
        ASSERT_NE(null_chunk, nullptr);
        for (int i = 0; i < 3; ++i) {
            EXPECT_FALSE(null_chunk->is_valid(i));
            EXPECT_EQ(null_chunk->offsets()[i + 1], null_chunk->offsets()[i]);
        }
    }
    FieldMeta nullable_vectors(FieldName("items[nullable_vectors]"),
                               FieldId(1406),
                               DataType::VECTOR_ARRAY,
                               DataType::VECTOR_FLOAT,
                               4,
                               std::nullopt,
                               true,
                               true);
    FieldDataInfo null_info(1406, 3, getMmapDirPath());
    auto null_translator =
        MakeDefaultValueChunkTranslatorForTest(segment_id_,
                                               nullable_vectors,
                                               null_info,
                                               GetParam(),
                                               true,
                                               zero_offsets);
    auto null_cells = null_translator->get_cells(nullptr, {0});
    ASSERT_EQ(null_cells.size(), 1);
    auto* null_chunk =
        dynamic_cast<VectorArrayChunk*>(null_cells[0].second.get());
    ASSERT_NE(null_chunk, nullptr);
    for (int i = 0; i < 3; ++i) {
        EXPECT_FALSE(null_chunk->isValid(i));
        EXPECT_EQ(null_chunk->Offsets()[i + 1], null_chunk->Offsets()[i]);
    }
}

// Sealed struct offsets carry the parent row validity of the struct. The
// backfill of an added element-nullable sub-field must take it from them:
// a null struct row stays null, a valid row gets N null elements. No sibling
// column is read for it.
TEST_P(DefaultValueChunkTranslatorTest, SealedStructOffsetsSupplyRowValidity) {
    TargetBitmap row_validity(3, true);
    row_validity[1] = false;
    auto offsets = std::make_shared<StructElementOffsetsSealed>(
        std::vector<int32_t>{0, 2, 2, 5}, std::move(row_validity));

    FieldMeta scalar(FieldName("items[added]"),
                     FieldId(1501),
                     DataType::ARRAY,
                     DataType::INT64,
                     true,
                     true,
                     std::nullopt);
    FieldDataInfo info(scalar.get_id().get(), 3, getMmapDirPath());
    auto translator = MakeDefaultValueChunkTranslatorForTest(
        segment_id_, scalar, info, GetParam(), true, offsets);
    auto cells = translator->get_cells(nullptr, {0});
    ASSERT_EQ(cells.size(), 1);
    auto* chunk = dynamic_cast<ColumnarArrayChunk*>(cells[0].second.get());
    ASSERT_NE(chunk, nullptr);
    const bool expected_valid[] = {true, false, true};
    const int32_t expected_lengths[] = {2, 0, 3};
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(chunk->is_valid(i), expected_valid[i]) << "row " << i;
        EXPECT_EQ(chunk->offsets()[i + 1] - chunk->offsets()[i],
                  expected_lengths[i]);
        if (expected_valid[i]) {
            auto row = chunk->output_data(i);
            EXPECT_EQ(row.valid_data_size(), expected_lengths[i]);
            for (bool valid : row.valid_data()) {
                EXPECT_FALSE(valid);
            }
        }
    }

    FieldMeta vectors(FieldName("items[added_vectors]"),
                      FieldId(1502),
                      DataType::VECTOR_ARRAY,
                      DataType::VECTOR_FLOAT,
                      4,
                      std::nullopt,
                      true,
                      true);
    FieldDataInfo vector_info(1502, 3, getMmapDirPath());
    auto vector_translator = MakeDefaultValueChunkTranslatorForTest(
        segment_id_, vectors, vector_info, GetParam(), true, offsets);
    auto vector_cells = vector_translator->get_cells(nullptr, {0});
    ASSERT_EQ(vector_cells.size(), 1);
    auto* vector_chunk =
        dynamic_cast<VectorArrayChunk*>(vector_cells[0].second.get());
    ASSERT_NE(vector_chunk, nullptr);
    auto [views, validity] = vector_chunk->Views();
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(vector_chunk->isValid(i), expected_valid[i]) << "row " << i;
        EXPECT_EQ(views[i].length(), expected_lengths[i]);
    }
}

// Test various fixed-width data types with default values
TEST_P(DefaultValueChunkTranslatorTest, TestVariousFixedWidthTypes) {
    bool use_mmap = GetParam();
    int64_t row_count = 100;

    // Test BOOL
    {
        DefaultValueType value_field;
        value_field.set_bool_data(true);
        FieldMeta field_meta(FieldName("test_bool"),
                             FieldId(201),
                             DataType::BOOL,
                             false,
                             value_field);
        FieldDataInfo field_data_info(201, row_count, getMmapDirPath());

        auto translator = std::make_unique<DefaultValueChunkTranslator>(
            segment_id_, field_meta, field_data_info, use_mmap, true);

        EXPECT_GT(translator->num_cells(), 0);
        EXPECT_GT(translator->value_size(), 0);
    }

    // Test INT32
    {
        DefaultValueType value_field;
        value_field.set_int_data(100);
        FieldMeta field_meta(FieldName("test_int32"),
                             FieldId(202),
                             DataType::INT32,
                             false,
                             value_field);
        FieldDataInfo field_data_info(202, row_count, getMmapDirPath());

        auto translator = std::make_unique<DefaultValueChunkTranslator>(
            segment_id_, field_meta, field_data_info, use_mmap, true);

        EXPECT_EQ(translator->value_size(), sizeof(int32_t));
    }

    // Test FLOAT
    {
        DefaultValueType value_field;
        value_field.set_float_data(3.14f);
        FieldMeta field_meta(FieldName("test_float"),
                             FieldId(203),
                             DataType::FLOAT,
                             false,
                             value_field);
        FieldDataInfo field_data_info(203, row_count, getMmapDirPath());

        auto translator = std::make_unique<DefaultValueChunkTranslator>(
            segment_id_, field_meta, field_data_info, use_mmap, true);

        EXPECT_EQ(translator->value_size(), sizeof(float));
    }

    // Test DOUBLE
    {
        DefaultValueType value_field;
        value_field.set_double_data(2.718281828);
        FieldMeta field_meta(FieldName("test_double"),
                             FieldId(204),
                             DataType::DOUBLE,
                             false,
                             value_field);
        FieldDataInfo field_data_info(204, row_count, getMmapDirPath());

        auto translator = std::make_unique<DefaultValueChunkTranslator>(
            segment_id_, field_meta, field_data_info, use_mmap, true);

        EXPECT_EQ(translator->value_size(), sizeof(double));
    }
}

// Test VARCHAR/STRING with default value
TEST_P(DefaultValueChunkTranslatorTest, TestStringWithDefaultValue) {
    bool use_mmap = GetParam();
    int64_t row_count = 200;
    std::string default_string = "default_value";

    DefaultValueType value_field;
    value_field.set_string_data(default_string);
    FieldMeta field_meta(FieldName("test_string"),
                         FieldId(301),
                         DataType::STRING,
                         false,
                         value_field);

    FieldDataInfo field_data_info(301, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    EXPECT_GT(translator->num_cells(), 0);
    EXPECT_GT(translator->value_size(), 0);

    std::vector<cachinglayer::cid_t> cids = {0};
    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), 1);

    auto& [cid, chunk] = cells[0];
    auto string_chunk = static_cast<StringChunk*>(chunk.get());
    auto [views, valid] = string_chunk->StringViews(std::nullopt);

    EXPECT_GT(views.size(), 0);
    for (const auto& view : views) {
        EXPECT_EQ(view, default_string);
    }
}

// Test VARCHAR without default value
TEST_P(DefaultValueChunkTranslatorTest, TestStringWithoutDefaultValue) {
    bool use_mmap = GetParam();
    int64_t row_count = 150;

    FieldMeta field_meta(FieldName("test_string_null"),
                         FieldId(302),
                         DataType::VARCHAR,
                         true,
                         std::nullopt);

    FieldDataInfo field_data_info(302, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    EXPECT_GT(translator->num_cells(), 0);

    std::vector<cachinglayer::cid_t> cids = {0};
    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), 1);

    auto& [cid, chunk] = cells[0];
    auto string_chunk = static_cast<StringChunk*>(chunk.get());
    auto [views, valid] = string_chunk->StringViews(std::nullopt);

    EXPECT_GT(views.size(), 0);
    // All should be marked as invalid (null)
    for (size_t i = 0; i < views.size(); ++i) {
        EXPECT_FALSE(valid[i]);
    }
}

// Test large row count that requires multiple cells
TEST_P(DefaultValueChunkTranslatorTest, TestMultipleCells) {
    bool use_mmap = GetParam();
    // Use a large row count to ensure multiple cells are created
    int64_t row_count = 10000000;  // 10 million rows

    DefaultValueType value_field;
    value_field.set_long_data(999);
    FieldMeta field_meta(FieldName("test_large"),
                         FieldId(401),
                         DataType::INT64,
                         false,
                         value_field);

    FieldDataInfo field_data_info(401, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    // With 10M rows and int64 (8 bytes), we expect multiple cells
    // since target cell size is 64KB
    EXPECT_GT(translator->num_cells(), 1);

    // Test multiple cells
    std::vector<cachinglayer::cid_t> cids;
    for (size_t i = 0; i < std::min<size_t>(3, translator->num_cells()); ++i) {
        cids.push_back(i);
    }

    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), cids.size());

    int64_t total_rows = 0;
    for (const auto& [cid, chunk] : cells) {
        auto fixed_chunk = static_cast<FixedWidthChunk*>(chunk.get());
        auto span = fixed_chunk->Span();
        total_rows += span.row_count();

        // Verify all values are the default
        for (size_t i = 0; i < span.row_count(); ++i) {
            auto value =
                *(int64_t*)((char*)span.data() + i * span.element_sizeof());
            EXPECT_EQ(value, 999);
        }
    }

    EXPECT_GT(total_rows, 0);
}

// Test small row count (single cell)
TEST_P(DefaultValueChunkTranslatorTest, TestSmallRowCount) {
    bool use_mmap = GetParam();
    int64_t row_count = 10;

    DefaultValueType value_field;
    value_field.set_int_data(55);
    FieldMeta field_meta(FieldName("test_small"),
                         FieldId(501),
                         DataType::INT32,
                         false,
                         value_field);

    FieldDataInfo field_data_info(501, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    // Small row count should result in a single cell
    EXPECT_EQ(translator->num_cells(), 1);

    std::vector<cachinglayer::cid_t> cids = {0};
    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), 1);

    auto& [cid, chunk] = cells[0];
    auto fixed_chunk = static_cast<FixedWidthChunk*>(chunk.get());
    auto span = fixed_chunk->Span();
    EXPECT_EQ(span.row_count(), row_count);
}

// Test cells_storage_bytes
TEST_P(DefaultValueChunkTranslatorTest, TestCellsStorageBytes) {
    bool use_mmap = GetParam();
    int64_t row_count = 500;

    proto::schema::ValueField value_field;
    value_field.set_long_data(777);
    FieldMeta field_meta(FieldName("test_storage_bytes"),
                         FieldId(701),
                         DataType::INT64,
                         false,
                         value_field);

    FieldDataInfo field_data_info(701, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    std::vector<cachinglayer::cid_t> cids = {0};
    // cells_storage_bytes always returns 0 for default-value chunks
    EXPECT_EQ(translator->cells_storage_bytes(cids), 0);
}

// Test get_cells with multiple cell IDs
TEST_P(DefaultValueChunkTranslatorTest, TestGetMultipleCells) {
    bool use_mmap = GetParam();
    int64_t row_count =
        DefaultValueChunkTranslator::kTargetCellBytes / sizeof(float) * 3;

    DefaultValueType value_field;
    value_field.set_float_data(1.5f);
    FieldMeta field_meta(FieldName("test_multi_cells"),
                         FieldId(801),
                         DataType::FLOAT,
                         false,
                         value_field);

    FieldDataInfo field_data_info(801, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    size_t num_cells = translator->num_cells();
    if (num_cells > 1) {
        std::vector<cachinglayer::cid_t> cids;
        for (size_t i = 0; i < num_cells; ++i) {
            cids.push_back(i);
        }

        auto cells = translator->get_cells(nullptr, cids);
        EXPECT_EQ(cells.size(), cids.size());

        for (size_t i = 0; i < cells.size(); ++i) {
            EXPECT_EQ(cells[i].first, cids[i]);
            ASSERT_NE(cells[i].second, nullptr);
            auto fixed_chunk =
                static_cast<FixedWidthChunk*>(cells[i].second.get());
            auto span = fixed_chunk->Span();
            EXPECT_GT(span.row_count(), 0);
            for (size_t j = 0; j < span.row_count(); ++j) {
                auto value = *reinterpret_cast<float*>(
                    (char*)span.data() + j * span.element_sizeof());
                EXPECT_EQ(value, 1.5f);
            }
            if (i > 0) {
                EXPECT_EQ(
                    cells[i].second->RawData() == cells[0].second->RawData(),
                    true);
            }
        }
    }
}

// Test JSON type
TEST_P(DefaultValueChunkTranslatorTest, TestJsonType) {
    bool use_mmap = GetParam();
    int64_t row_count = 100;

    FieldMeta field_meta(FieldName("test_json"),
                         FieldId(901),
                         DataType::JSON,
                         false,
                         std::nullopt);

    FieldDataInfo field_data_info(901, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    EXPECT_GT(translator->num_cells(), 0);
    EXPECT_EQ(translator->value_size(), sizeof(Json));
}

// Test ARRAY type
TEST_P(DefaultValueChunkTranslatorTest, TestArrayType) {
    bool use_mmap = GetParam();
    int64_t row_count = 100;

    FieldMeta field_meta(FieldName("test_array"),
                         FieldId(902),
                         DataType::ARRAY,
                         DataType::INT32,
                         false,
                         false,
                         std::nullopt);

    FieldDataInfo field_data_info(902, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    EXPECT_GT(translator->num_cells(), 0);
    EXPECT_EQ(translator->value_size(), sizeof(Array));
}

// Test TIMESTAMPTZ type
TEST_P(DefaultValueChunkTranslatorTest, TestTimestamptzType) {
    bool use_mmap = GetParam();
    int64_t row_count = 200;

    DefaultValueType value_field;
    value_field.set_timestamptz_data(1234567890);  // Timestamp value
    FieldMeta field_meta(FieldName("test_timestamptz"),
                         FieldId(903),
                         DataType::TIMESTAMPTZ,
                         false,
                         value_field);

    FieldDataInfo field_data_info(903, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    EXPECT_GT(translator->num_cells(), 0);
    EXPECT_EQ(translator->value_size(), sizeof(int64_t));

    std::vector<cachinglayer::cid_t> cids = {0};
    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), 1);

    auto& [cid, chunk] = cells[0];
    auto fixed_chunk = static_cast<FixedWidthChunk*>(chunk.get());
    auto span = fixed_chunk->Span();
    EXPECT_GT(span.row_count(), 0);

    for (size_t i = 0; i < span.row_count(); ++i) {
        auto value = *reinterpret_cast<int64_t*>((char*)span.data() +
                                                 i * span.element_sizeof());
        EXPECT_EQ(value, 1234567890);
    }
}

// Test with zero rows (edge case)
TEST_P(DefaultValueChunkTranslatorTest, TestZeroRows) {
    bool use_mmap = GetParam();
    int64_t row_count = 0;

    DefaultValueType value_field;
    value_field.set_long_data(0);
    FieldMeta field_meta(FieldName("test_zero"),
                         FieldId(1001),
                         DataType::INT64,
                         false,
                         value_field);

    FieldDataInfo field_data_info(1001, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    // Zero rows should result in zero cells
    EXPECT_EQ(translator->num_cells(), 0);
}

// Test estimated_loading_usage for different cell indices
TEST_P(DefaultValueChunkTranslatorTest, TestEstimatedByteSizeMultipleCells) {
    bool use_mmap = GetParam();
    int64_t row_count = 5000000;  // Ensure multiple cells

    DefaultValueType value_field;
    value_field.set_long_data(42);
    FieldMeta field_meta(FieldName("test_byte_size"),
                         FieldId(1101),
                         DataType::INT64,
                         false,
                         value_field);

    FieldDataInfo field_data_info(1101, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    const size_t num_cells = translator->num_cells();
    ASSERT_GT(num_cells, 1);
    std::vector<cachinglayer::cid_t> cids(num_cells);
    std::iota(cids.begin(), cids.end(), 0);
    const auto usage = translator->estimated_loading_usage(cids);
    EXPECT_EQ(
        usage.resident,
        (use_mmap
             ? cachinglayer::ResourceUsage(0, row_count * sizeof(int64_t))
             : cachinglayer::ResourceUsage(row_count * sizeof(int64_t), 0)));
    EXPECT_EQ(usage.private_overhead, cachinglayer::ResourceUsage{});
    EXPECT_EQ(usage.shared_overhead, cachinglayer::ResourceUsage{});
    const auto empty = translator->estimated_loading_usage({});
    EXPECT_EQ(empty.resident, cachinglayer::ResourceUsage{});
    EXPECT_EQ(empty.private_overhead, cachinglayer::ResourceUsage{});
    EXPECT_EQ(empty.shared_overhead, cachinglayer::ResourceUsage{});
}

// Parameterized test with both mmap modes
INSTANTIATE_TEST_SUITE_P(MmapModes,
                         DefaultValueChunkTranslatorTest,
                         testing::Bool());

// Non-parameterized test class for mmap file verification tests
class DefaultValueChunkTranslatorMmapTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        // Create a unique temp directory for each test
        temp_dir_ =
            std::filesystem::path(TestLocalPath) /
            ("milvus_test_" + std::to_string(::testing::UnitTest::GetInstance()
                                                 ->current_test_info()
                                                 ->line()));
        std::filesystem::create_directories(temp_dir_);
    }

    void
    TearDown() override {
        // Clean up temp directory
        if (std::filesystem::exists(temp_dir_)) {
            std::filesystem::remove_all(temp_dir_);
        }
    }

    std::filesystem::path temp_dir_;
    int64_t segment_id_ = 99999;
};

// Test that mmap creates file on disk
TEST_F(DefaultValueChunkTranslatorMmapTest, TestMmapCreatesFile) {
    int64_t row_count = 1000;
    int64_t field_id = 101;
    int64_t default_value = 42;

    proto::schema::ValueField value_field;
    value_field.set_long_data(default_value);
    FieldMeta field_meta(FieldName("test_mmap_file"),
                         FieldId(field_id),
                         DataType::INT64,
                         false,
                         value_field);

    // Pass mmap_dir_path to FieldDataInfo
    FieldDataInfo field_data_info(field_id, row_count, temp_dir_.string());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, true /* use_mmap */, true);

    // Trigger cell creation
    std::vector<cachinglayer::cid_t> cids = {0};
    auto cells = translator->get_cells(nullptr, cids);
    ASSERT_EQ(cells.size(), 1);

    // Verify file was created
    auto expected_file =
        temp_dir_ / fmt::format("seg_{}_f_{}_def", segment_id_, field_id);
    EXPECT_TRUE(std::filesystem::exists(expected_file))
        << "Expected mmap file to be created at: " << expected_file;

    // Verify the chunk data is correct
    auto& [cid, chunk] = cells[0];
    auto fixed_chunk = static_cast<FixedWidthChunk*>(chunk.get());
    auto span = fixed_chunk->Span();
    EXPECT_GT(span.row_count(), 0);

    for (size_t i = 0; i < span.row_count(); ++i) {
        auto value =
            *(int64_t*)((char*)span.data() + i * span.element_sizeof());
        EXPECT_EQ(value, default_value);
    }
}

// Test that non-mmap mode does not create file
TEST_F(DefaultValueChunkTranslatorMmapTest, TestNoMmapNoFile) {
    int64_t row_count = 1000;
    int64_t field_id = 102;
    int64_t default_value = 99;

    proto::schema::ValueField value_field;
    value_field.set_long_data(default_value);
    FieldMeta field_meta(FieldName("test_no_mmap_file"),
                         FieldId(field_id),
                         DataType::INT64,
                         false,
                         value_field);

    // Pass mmap_dir_path even though mmap is disabled
    FieldDataInfo field_data_info(field_id, row_count, temp_dir_.string());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, false /* use_mmap */, true);

    // Trigger cell creation
    std::vector<cachinglayer::cid_t> cids = {0};
    auto cells = translator->get_cells(nullptr, cids);
    ASSERT_EQ(cells.size(), 1);

    // Verify no file was created (memory-only mode)
    auto unexpected_file =
        temp_dir_ / fmt::format("seg_{}_f_{}_def", segment_id_, field_id);
    EXPECT_FALSE(std::filesystem::exists(unexpected_file))
        << "Expected no mmap file when use_mmap=false, but found: "
        << unexpected_file;

    // Verify the chunk data is still correct
    auto& [cid, chunk] = cells[0];
    auto fixed_chunk = static_cast<FixedWidthChunk*>(chunk.get());
    auto span = fixed_chunk->Span();
    EXPECT_GT(span.row_count(), 0);

    for (size_t i = 0; i < span.row_count(); ++i) {
        auto value =
            *(int64_t*)((char*)span.data() + i * span.element_sizeof());
        EXPECT_EQ(value, default_value);
    }
}

// Test mmap with string type
TEST_F(DefaultValueChunkTranslatorMmapTest, TestMmapWithString) {
    int64_t row_count = 500;
    int64_t field_id = 103;
    std::string default_string = "mmap_default_value";

    proto::schema::ValueField value_field;
    value_field.set_string_data(default_string);
    FieldMeta field_meta(FieldName("test_mmap_string"),
                         FieldId(field_id),
                         DataType::VARCHAR,
                         false,
                         value_field);

    FieldDataInfo field_data_info(field_id, row_count, temp_dir_.string());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, true /* use_mmap */, true);

    std::vector<cachinglayer::cid_t> cids = {0};
    auto cells = translator->get_cells(nullptr, cids);
    ASSERT_EQ(cells.size(), 1);

    // Verify file was created
    auto expected_file =
        temp_dir_ / fmt::format("seg_{}_f_{}_def", segment_id_, field_id);
    EXPECT_TRUE(std::filesystem::exists(expected_file))
        << "Expected mmap file for string type at: " << expected_file;

    // Verify string data
    auto& [cid, chunk] = cells[0];
    auto string_chunk = static_cast<StringChunk*>(chunk.get());
    auto [views, valid] = string_chunk->StringViews(std::nullopt);

    EXPECT_GT(views.size(), 0);
    for (size_t i = 0; i < views.size(); ++i) {
        EXPECT_EQ(views[i], default_string);
    }
}

// Test mmap with nullable field (nulls)
TEST_F(DefaultValueChunkTranslatorMmapTest, TestMmapWithNullableField) {
    int64_t row_count = 300;
    int64_t field_id = 104;

    FieldMeta field_meta(FieldName("test_mmap_nullable"),
                         FieldId(field_id),
                         DataType::INT64,
                         true,  // nullable
                         std::nullopt);

    FieldDataInfo field_data_info(field_id, row_count, temp_dir_.string());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, true /* use_mmap */, true);

    std::vector<cachinglayer::cid_t> cids = {0};
    auto cells = translator->get_cells(nullptr, cids);
    ASSERT_EQ(cells.size(), 1);

    // Verify file was created
    auto expected_file =
        temp_dir_ / fmt::format("seg_{}_f_{}_def", segment_id_, field_id);
    EXPECT_TRUE(std::filesystem::exists(expected_file))
        << "Expected mmap file for nullable field at: " << expected_file;

    // Verify all values are null
    auto& [cid, chunk] = cells[0];
    auto fixed_chunk = static_cast<FixedWidthChunk*>(chunk.get());
    auto span = fixed_chunk->Span();
    EXPECT_GT(span.row_count(), 0);

    for (size_t i = 0; i < span.row_count(); ++i) {
        EXPECT_FALSE(fixed_chunk->isValid(i));
    }
}

// Test mmap with multiple cells
TEST_F(DefaultValueChunkTranslatorMmapTest, TestMmapMultipleCells) {
    int64_t row_count = 10000000;  // Large enough for multiple cells
    int64_t field_id = 105;
    int64_t default_value = 12345;

    proto::schema::ValueField value_field;
    value_field.set_long_data(default_value);
    FieldMeta field_meta(FieldName("test_mmap_multi_cells"),
                         FieldId(field_id),
                         DataType::INT64,
                         false,
                         value_field);

    FieldDataInfo field_data_info(field_id, row_count, temp_dir_.string());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, true /* use_mmap */, true);

    // Ensure we have multiple cells
    size_t num_cells = translator->num_cells();
    ASSERT_GT(num_cells, 1) << "Expected multiple cells for large row count";

    // Request multiple cells
    std::vector<cachinglayer::cid_t> cids;
    for (size_t i = 0; i < std::min<size_t>(3, num_cells); ++i) {
        cids.push_back(i);
    }
    auto cells = translator->get_cells(nullptr, cids);
    ASSERT_EQ(cells.size(), cids.size());

    // Verify file was created (all cells share the same buffer/file)
    auto expected_file =
        temp_dir_ / fmt::format("seg_{}_f_{}_def", segment_id_, field_id);
    EXPECT_TRUE(std::filesystem::exists(expected_file))
        << "Expected mmap file at: " << expected_file;

    // Verify data in all cells
    for (const auto& [cid, chunk] : cells) {
        auto fixed_chunk = static_cast<FixedWidthChunk*>(chunk.get());
        auto span = fixed_chunk->Span();
        EXPECT_GT(span.row_count(), 0);

        for (size_t i = 0; i < span.row_count(); ++i) {
            auto value =
                *(int64_t*)((char*)span.data() + i * span.element_sizeof());
            EXPECT_EQ(value, default_value);
        }
    }
}

// Test mmap file is properly sized
TEST_F(DefaultValueChunkTranslatorMmapTest, TestMmapFileSize) {
    int64_t row_count = 1000;
    int64_t field_id = 106;
    int64_t default_value = 77;

    proto::schema::ValueField value_field;
    value_field.set_long_data(default_value);
    FieldMeta field_meta(FieldName("test_mmap_file_size"),
                         FieldId(field_id),
                         DataType::INT64,
                         false,
                         value_field);

    FieldDataInfo field_data_info(field_id, row_count, temp_dir_.string());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, true /* use_mmap */, true);

    std::vector<cachinglayer::cid_t> cids = {0};
    auto cells = translator->get_cells(nullptr, cids);
    ASSERT_EQ(cells.size(), 1);

    auto expected_file =
        temp_dir_ / fmt::format("seg_{}_f_{}_def", segment_id_, field_id);
    ASSERT_TRUE(std::filesystem::exists(expected_file));

    // File size should be at least row_count * sizeof(int64_t)
    auto file_size = std::filesystem::file_size(expected_file);
    EXPECT_GE(file_size, row_count * sizeof(int64_t))
        << "Mmap file size should be at least " << row_count * sizeof(int64_t)
        << " bytes";
}

// Test multiple cells with variable-length types (String) to verify tail buffer fix.
// This test specifically verifies that the tail cell (which may have different row count)
// is handled correctly for variable-length types where buffer layout depends on row count.
TEST_P(DefaultValueChunkTranslatorTest, TestStringMultipleCellsWithTailBuffer) {
    bool use_mmap = GetParam();
    std::string default_string = "test_default_string";

    // Calculate row count to ensure multiple cells with a tail cell having different rows.
    // For string type, value_size = string length + 1 = 20 bytes
    // Target cell size is 64KB, so rows_per_cell ~ 64*1024/20 = 3276
    // Use a row count that is NOT a multiple of rows_per_cell to ensure tail cell exists
    int64_t rows_per_cell = DefaultValueChunkTranslator::kTargetCellBytes /
                            (default_string.size() + 1);
    int64_t row_count =
        rows_per_cell * 3 + rows_per_cell / 2;  // 3.5 cells worth of rows

    DefaultValueType value_field;
    value_field.set_string_data(default_string);
    FieldMeta field_meta(FieldName("test_string_multi_cell"),
                         FieldId(1201),
                         DataType::STRING,
                         false,
                         value_field);

    FieldDataInfo field_data_info(1201, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    // Should have at least 2 cells (primary cells + tail cell)
    size_t num_cells = translator->num_cells();
    ASSERT_GT(num_cells, 1) << "Expected multiple cells for this row count";

    // Get ALL cells including the tail cell
    std::vector<cachinglayer::cid_t> cids;
    for (size_t i = 0; i < num_cells; ++i) {
        cids.push_back(i);
    }

    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), num_cells);

    int64_t total_rows = 0;
    for (size_t idx = 0; idx < cells.size(); ++idx) {
        auto& [cid, chunk] = cells[idx];
        auto string_chunk = static_cast<StringChunk*>(chunk.get());
        auto [views, valid] = string_chunk->StringViews(std::nullopt);

        total_rows += views.size();

        // Verify all strings in this cell have the correct default value
        for (size_t i = 0; i < views.size(); ++i) {
            EXPECT_EQ(views[i], default_string)
                << "String mismatch at cell " << cid << " row " << i
                << ": expected '" << default_string << "' but got '" << views[i]
                << "'";
        }
    }

    // Verify total row count matches
    EXPECT_EQ(total_rows, row_count)
        << "Total rows across all cells should match row_count";
}

// Test nullable String with multiple cells (null default value)
TEST_P(DefaultValueChunkTranslatorTest,
       TestNullableStringMultipleCellsWithTailBuffer) {
    bool use_mmap = GetParam();

    // For nullable string without default value, value_size = 1
    // rows_per_cell ~ 64*1024/1 = 65536
    // Use a row count that creates multiple cells with a tail
    int64_t rows_per_cell = DefaultValueChunkTranslator::kTargetCellBytes / 1;
    int64_t row_count = rows_per_cell * 2 + rows_per_cell / 3;

    FieldMeta field_meta(FieldName("test_nullable_string_multi"),
                         FieldId(1202),
                         DataType::VARCHAR,
                         true,  // nullable
                         std::nullopt);

    FieldDataInfo field_data_info(1202, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    size_t num_cells = translator->num_cells();
    ASSERT_GT(num_cells, 1) << "Expected multiple cells";

    // Get all cells
    std::vector<cachinglayer::cid_t> cids;
    for (size_t i = 0; i < num_cells; ++i) {
        cids.push_back(i);
    }

    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), num_cells);

    int64_t total_rows = 0;
    for (auto& [cid, chunk] : cells) {
        auto string_chunk = static_cast<StringChunk*>(chunk.get());
        auto [views, valid] = string_chunk->StringViews(std::nullopt);

        total_rows += views.size();

        // All values should be null (invalid)
        for (size_t i = 0; i < views.size(); ++i) {
            EXPECT_FALSE(valid[i])
                << "Expected null at cell " << cid << " row " << i;
        }
    }

    EXPECT_EQ(total_rows, row_count);
}

// Test that fixed-width types still work correctly with multiple cells
// (verifying buffer sharing with row_nums_override still works)
TEST_P(DefaultValueChunkTranslatorTest, TestFixedWidthMultipleCellsWithTail) {
    bool use_mmap = GetParam();
    int64_t default_value = 12345;

    // For INT64, value_size = 8 bytes
    // rows_per_cell ~ 64*1024/8 = 8192
    int64_t rows_per_cell = DefaultValueChunkTranslator::kTargetCellBytes / 8;
    int64_t row_count =
        rows_per_cell * 2 + rows_per_cell / 4;  // 2.25 cells worth

    DefaultValueType value_field;
    value_field.set_long_data(default_value);
    FieldMeta field_meta(FieldName("test_int64_multi_tail"),
                         FieldId(1203),
                         DataType::INT64,
                         false,
                         value_field);

    FieldDataInfo field_data_info(1203, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    size_t num_cells = translator->num_cells();
    ASSERT_GT(num_cells, 1) << "Expected multiple cells";

    // Get all cells including tail
    std::vector<cachinglayer::cid_t> cids;
    for (size_t i = 0; i < num_cells; ++i) {
        cids.push_back(i);
    }

    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), num_cells);

    int64_t total_rows = 0;
    for (auto& [cid, chunk] : cells) {
        auto fixed_chunk = static_cast<FixedWidthChunk*>(chunk.get());
        auto span = fixed_chunk->Span();
        total_rows += span.row_count();

        // Verify all values are correct
        for (size_t i = 0; i < span.row_count(); ++i) {
            auto value =
                *(int64_t*)((char*)span.data() + i * span.element_sizeof());
            EXPECT_EQ(value, default_value)
                << "Value mismatch at cell " << cid << " row " << i;
        }
    }

    EXPECT_EQ(total_rows, row_count);
}

// Test nullable VECTOR_FLOAT with all-null default values
TEST_P(DefaultValueChunkTranslatorTest, TestNullableVectorFloat) {
    bool use_mmap = GetParam();

    int64_t dim = 4;
    // For nullable vectors, value_size() returns 0, so the translator falls
    // back to a single cell.  Verify single-cell all-null correctness here.
    int64_t row_count = 100;

    FieldMeta field_meta(FieldName("test_vector_float_nullable"),
                         FieldId(1300),
                         DataType::VECTOR_FLOAT,
                         dim,
                         std::nullopt,   // metric_type
                         true,           // nullable
                         std::nullopt);  // no default value

    FieldDataInfo field_data_info(1300, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    size_t num_cells = translator->num_cells();
    ASSERT_GE(num_cells, 1);

    // Get all cells
    std::vector<cachinglayer::cid_t> cids;
    for (size_t i = 0; i < num_cells; ++i) {
        cids.push_back(i);
    }

    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), num_cells);

    int64_t total_rows = 0;
    for (auto& [cid, chunk] : cells) {
        auto fixed_chunk = static_cast<FixedWidthChunk*>(chunk.get());
        auto span = fixed_chunk->Span();
        total_rows += span.row_count();

        // Every row should be null
        for (size_t i = 0; i < span.row_count(); ++i) {
            EXPECT_FALSE(chunk->isValid(i))
                << "Expected null at cell " << cid << " row " << i;
        }
    }

    EXPECT_EQ(total_rows, row_count);
}

// Test nullable VECTOR_ARRAY with all-null default values.
TEST_P(DefaultValueChunkTranslatorTest, TestNullableVectorArray) {
    int64_t dim = 4;
    int64_t row_count = 100;

    FieldMeta field_meta(FieldName("test_vector_array_nullable"),
                         FieldId(1302),
                         DataType::VECTOR_ARRAY,
                         DataType::VECTOR_FLOAT,
                         dim,
                         std::nullopt,  // metric_type
                         true,          // nullable
                         false);        // element_nullable

    FieldDataInfo field_data_info(1302, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, GetParam(), true);

    EXPECT_EQ(translator->value_size(), 0);

    size_t num_cells = translator->num_cells();
    ASSERT_GE(num_cells, 1);

    std::vector<cachinglayer::cid_t> cids;
    for (size_t i = 0; i < num_cells; ++i) {
        cids.push_back(i);
    }

    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), num_cells);

    int64_t total_rows = 0;
    for (auto& [cid, chunk] : cells) {
        total_rows += chunk->RowNums();
        for (int64_t i = 0; i < chunk->RowNums(); ++i) {
            EXPECT_FALSE(chunk->isValid(i))
                << "Expected null at cell " << cid << " row " << i;
        }
    }

    EXPECT_EQ(total_rows, row_count);
}

TEST_P(DefaultValueChunkTranslatorTest, TestElementNullableVectorArray) {
    constexpr int64_t row_count = 5;
    FieldMeta field_meta(FieldName("struct_array[embeddings]"),
                         FieldId(1303),
                         DataType::VECTOR_ARRAY,
                         DataType::VECTOR_FLOAT,
                         4,
                         std::nullopt,
                         true,
                         true);
    FieldDataInfo info(1303, row_count, getMmapDirPath());
    auto translator = MakeDefaultValueChunkTranslatorForTest(
        segment_id_, field_meta, info, GetParam(), true);
    ASSERT_EQ(translator->num_cells(), 1);

    auto cells = translator->get_cells(nullptr, {0});
    ASSERT_EQ(cells.size(), 1);
    auto* chunk = dynamic_cast<VectorArrayChunk*>(cells[0].second.get());
    ASSERT_NE(chunk, nullptr);
    ASSERT_EQ(chunk->RowNums(), row_count);
    EXPECT_TRUE(chunk->IsElementNullable());
    auto [views, validity] = chunk->Views();
    ASSERT_EQ(views.size(), row_count);
    ASSERT_TRUE(validity);
    for (int64_t i = 0; i < row_count; ++i) {
        EXPECT_FALSE(chunk->isValid(i));
        EXPECT_FALSE(validity[i]);
        EXPECT_EQ(views[i].length(), 0);
        EXPECT_EQ(chunk->Offsets()[i], 0);
    }
    EXPECT_EQ(chunk->Offsets()[row_count], 0);
}

// Test nullable VECTOR_SPARSE_U32_F32 with all-null default values
TEST_P(DefaultValueChunkTranslatorTest, TestNullableSparseVector) {
    bool use_mmap = GetParam();

    // Sparse vectors: value_size()==0 → single cell, all rows null.
    int64_t row_count = 50;

    // Sparse vector FieldMeta: dim can be any value (unused for sparse).
    FieldMeta field_meta(FieldName("test_sparse_nullable"),
                         FieldId(1301),
                         DataType::VECTOR_SPARSE_U32_F32,
                         /*dim=*/0,
                         std::nullopt,   // metric_type
                         true,           // nullable
                         std::nullopt);  // no default value

    FieldDataInfo field_data_info(1301, row_count, getMmapDirPath());

    auto translator = std::make_unique<DefaultValueChunkTranslator>(
        segment_id_, field_meta, field_data_info, use_mmap, true);

    size_t num_cells = translator->num_cells();
    ASSERT_GE(num_cells, 1);

    std::vector<cachinglayer::cid_t> cids;
    for (size_t i = 0; i < num_cells; ++i) {
        cids.push_back(i);
    }

    auto cells = translator->get_cells(nullptr, cids);
    EXPECT_EQ(cells.size(), num_cells);

    int64_t total_rows = 0;
    for (auto& [cid, chunk] : cells) {
        total_rows += chunk->RowNums();

        // Every row should be null
        for (int64_t i = 0; i < chunk->RowNums(); ++i) {
            EXPECT_FALSE(chunk->isValid(i))
                << "Expected null at cell " << cid << " row " << i;
        }
    }

    EXPECT_EQ(total_rows, row_count);
}

TEST_P(DefaultValueChunkTranslatorTest,
       TestDeferredGeometryDefaultBuildAndMalformedError) {
    bool use_mmap = GetParam();
    int64_t row_count = 16;

    proto::schema::ValueField malformed;
    malformed.set_string_data("invalid WKT");
    FieldMeta bad_meta(FieldName("bad_geo"),
                       FieldId(1401),
                       DataType::GEOMETRY,
                       true,
                       malformed);
    FieldDataInfo bad_info(1401, row_count, getMmapDirPath());

    auto expect_data_format_broken = [](const auto& fn) {
        try {
            fn();
            FAIL() << "expected milvus::SegcoreError";
        } catch (const milvus::SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), milvus::ErrorCode::DataFormatBroken);
        }
    };

    expect_data_format_broken([&] {
        DefaultValueChunkTranslator eager_bad(segment_id_,
                                              bad_meta,
                                              bad_info,
                                              use_mmap,
                                              true,
                                              "",
                                              MmapChunkWritebackMode::Disabled,
                                              nullptr,
                                              /*eager_build=*/true);
    });

    DefaultValueChunkTranslator deferred_bad(segment_id_,
                                             bad_meta,
                                             bad_info,
                                             use_mmap,
                                             true,
                                             "",
                                             MmapChunkWritebackMode::Disabled,
                                             nullptr,
                                             /*eager_build=*/false);
    expect_data_format_broken([&] { deferred_bad.get_cells(nullptr, {0}); });
    expect_data_format_broken([&] { deferred_bad.get_cells(nullptr, {0}); });

    const std::string expected_wkb("\x01\xec\x03\x00\x00\x00\x00\x00\x00", 9);
    proto::schema::ValueField valid_wkb;
    valid_wkb.set_bytes_data(expected_wkb);
    FieldMeta ok_meta(FieldName("ok_geo"),
                      FieldId(1402),
                      DataType::GEOMETRY,
                      true,
                      valid_wkb);
    FieldDataInfo ok_info(1402, row_count, getMmapDirPath());

    DefaultValueChunkTranslator deferred_ok(segment_id_,
                                            ok_meta,
                                            ok_info,
                                            use_mmap,
                                            true,
                                            "",
                                            MmapChunkWritebackMode::Disabled,
                                            nullptr,
                                            /*eager_build=*/false);
    auto cells = deferred_ok.get_cells(nullptr, {0});
    ASSERT_EQ(cells.size(), 1);
    auto* string_chunk = static_cast<StringChunk*>(cells[0].second.get());
    auto [views, valid] = string_chunk->StringViews(std::nullopt);
    ASSERT_EQ(views.size(), static_cast<size_t>(row_count));
    for (size_t i = 0; i < views.size(); ++i) {
        EXPECT_TRUE(valid.empty() || valid[i]);
        EXPECT_EQ(views[i], expected_wkb);
    }
}
