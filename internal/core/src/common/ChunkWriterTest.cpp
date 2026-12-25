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

#include <arrow/array/array_base.h>
#include <arrow/array/array_binary.h>
#include <arrow/array/builder_base.h>
#include <arrow/array/builder_binary.h>
#include <gtest/gtest.h>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/array/array_nested.h"
#include "arrow/array/builder_nested.h"
#include "common/Chunk.h"
#include "common/ChunkTarget.h"
#include "common/ChunkWriter.h"
#include "common/ChunkWritePlan.h"
#include "folly/ScopeGuard.h"
#include "storage/AsyncFileIO.h"
#include "storage/FileWriter.h"
#include "common/FieldMeta.h"
#include "common/Types.h"
#include "gtest/gtest.h"
#include "test_utils/Constants.h"

using milvus::ChunkWritePlan;
using milvus::DataType;
using milvus::MemChunkTarget;
using milvus::MMAP_ARRAY_PADDING;
using milvus::VectorArrayChunk;
using milvus::VectorArrayChunkWriter;
using milvus::storage::FileWriterConfig;
using milvus::storage::WriteMode;

namespace {

// Calculate byte width for a single vector based on data type and dimension
int
GetByteWidth(DataType data_type, int dim) {
    switch (data_type) {
        case DataType::VECTOR_FLOAT:
            return dim * sizeof(float);
        case DataType::VECTOR_FLOAT16:
        case DataType::VECTOR_BFLOAT16:
            return dim * 2;
        case DataType::VECTOR_INT8:
            return dim;
        case DataType::VECTOR_BINARY:
            return (dim + 7) / 8;
        default:
            return dim * sizeof(float);
    }
}

// Helper function to build a ListArray of FixedSizeBinary (vector array)
// Each row contains a variable number of vectors
// vectors_per_row: specifies how many vectors each row contains
// dim: dimension of each vector
// data_type: the vector data type
std::shared_ptr<arrow::ListArray>
BuildVectorArrayListArray(const std::vector<int>& vectors_per_row,
                          int dim,
                          DataType data_type = DataType::VECTOR_FLOAT) {
    int byte_width = GetByteWidth(data_type, dim);
    auto value_type = arrow::fixed_size_binary(byte_width);

    arrow::FixedSizeBinaryBuilder value_builder(value_type);
    arrow::ListBuilder list_builder(
        arrow::default_memory_pool(),
        std::make_shared<arrow::FixedSizeBinaryBuilder>(value_type));

    auto& fsb_builder = dynamic_cast<arrow::FixedSizeBinaryBuilder&>(
        *list_builder.value_builder());

    std::default_random_engine gen(42);
    std::uniform_int_distribution<int> dist(0, 255);

    for (size_t row = 0; row < vectors_per_row.size(); ++row) {
        EXPECT_TRUE(list_builder.Append().ok());
        for (int vec = 0; vec < vectors_per_row[row]; ++vec) {
            std::vector<uint8_t> vector_data(byte_width);
            for (int d = 0; d < byte_width; ++d) {
                vector_data[d] = static_cast<uint8_t>(dist(gen));
            }
            EXPECT_TRUE(fsb_builder.Append(vector_data.data()).ok());
        }
    }

    std::shared_ptr<arrow::Array> result;
    EXPECT_TRUE(list_builder.Finish(&result).ok());
    return std::static_pointer_cast<arrow::ListArray>(result);
}

std::shared_ptr<arrow::ListArray>
BuildNullableFloatVectorArrayListArray(
    const std::vector<std::optional<int>>& vectors_per_row, int dim) {
    auto value_type = arrow::fixed_size_binary(dim * sizeof(float));
    arrow::ListBuilder list_builder(
        arrow::default_memory_pool(),
        std::make_shared<arrow::FixedSizeBinaryBuilder>(value_type));
    auto& fsb_builder = dynamic_cast<arrow::FixedSizeBinaryBuilder&>(
        *list_builder.value_builder());

    float value = 1.0F;
    for (const auto& vector_count : vectors_per_row) {
        if (!vector_count.has_value()) {
            EXPECT_TRUE(list_builder.AppendNull().ok());
            continue;
        }
        EXPECT_TRUE(list_builder.Append().ok());
        for (int vec = 0; vec < vector_count.value(); ++vec) {
            std::vector<float> vector_data(dim);
            for (int d = 0; d < dim; ++d) {
                vector_data[d] = value++;
            }
            EXPECT_TRUE(fsb_builder
                            .Append(reinterpret_cast<const uint8_t*>(
                                vector_data.data()))
                            .ok());
        }
    }

    std::shared_ptr<arrow::Array> result;
    EXPECT_TRUE(list_builder.Finish(&result).ok());
    return std::static_pointer_cast<arrow::ListArray>(result);
}

// Test parameter structure for parameterized tests
struct VectorArrayWriterTestParam {
    DataType data_type;
    int dim;
    std::string test_name;
};

}  // namespace

// Parameterized test class for VectorArrayChunkWriter
class VectorArrayChunkWriterParameterizedTest
    : public ::testing::TestWithParam<VectorArrayWriterTestParam> {
 protected:
    DataType
    data_type() const {
        return GetParam().data_type;
    }
    int
    dim() const {
        return GetParam().dim;
    }
    int
    byte_width() const {
        return GetByteWidth(data_type(), dim());
    }
};

// Test basic functionality without slicing - parameterized version
TEST_P(VectorArrayChunkWriterParameterizedTest, BasicNoSlice) {
    // 5 rows with varying number of vectors per row
    std::vector<int> vectors_per_row = {2, 3, 1, 4, 2};  // Total: 12 vectors

    auto list_array =
        BuildVectorArrayListArray(vectors_per_row, dim(), data_type());
    ASSERT_EQ(list_array->length(), 5);

    arrow::ArrayVector vec{list_array};

    VectorArrayChunkWriter writer(dim(), data_type(), false);
    auto [calculated_size, row_count] = writer.CalculateSize(vec);

    // Expected size:
    // - 12 vectors * byte_width bytes for data
    // - (5 * 2 + 1) * 4 bytes = 44 bytes for offsets and lengths
    // - MMAP_ARRAY_PADDING (1) byte for padding
    int expected_data_size = 12 * byte_width();
    int expected_overhead =
        sizeof(uint32_t) * (5 * 2 + 1) + MMAP_ARRAY_PADDING;  // 44 + 1 = 45
    EXPECT_EQ(calculated_size, expected_data_size + expected_overhead);
    EXPECT_EQ(row_count, 5);

    // Verify WriteToTarget works correctly
    auto target = std::make_shared<MemChunkTarget>(calculated_size);
    writer.WriteToTarget(vec, target);

    // Create chunk from target data
    auto* data = target->Release();
    auto chunk = std::make_unique<VectorArrayChunk>(
        dim(), row_count, data, calculated_size, data_type(), nullptr, false);
    ASSERT_NE(chunk, nullptr);
    EXPECT_EQ(chunk->RowNums(), 5);
}

// Test with sliced ListArray - THIS IS THE KEY TEST FOR THE BUG
TEST_P(VectorArrayChunkWriterParameterizedTest, SlicedListArray) {
    // Original: 10 rows with 2 vectors each = 20 vectors total
    std::vector<int> vectors_per_row(10, 2);

    auto original_array =
        BuildVectorArrayListArray(vectors_per_row, dim(), data_type());
    ASSERT_EQ(original_array->length(), 10);

    // Slice: take rows 3-6 (4 rows, should have 8 vectors)
    auto sliced_array =
        std::static_pointer_cast<arrow::ListArray>(original_array->Slice(3, 4));
    ASSERT_EQ(sliced_array->length(), 4);

    // Verify the slice behavior that caused the bug:
    // values() returns the ENTIRE underlying array
    auto values = std::static_pointer_cast<arrow::FixedSizeBinaryArray>(
        sliced_array->values());
    EXPECT_EQ(values->length(), 20);  // Still 20, not 8!

    // But the actual data we need is only 8 vectors
    const int32_t* offsets = sliced_array->raw_value_offsets();
    int64_t actual_values = offsets[sliced_array->length()] - offsets[0];
    EXPECT_EQ(actual_values, 8);  // This is what we actually need

    arrow::ArrayVector vec{sliced_array};

    VectorArrayChunkWriter writer(dim(), data_type(), false);
    auto [calculated_size, row_count] = writer.CalculateSize(vec);

    // Expected size with the fix:
    // - 8 vectors * byte_width bytes for data
    // - (4 * 2 + 1) * 4 bytes = 36 bytes for offsets and lengths
    // - MMAP_ARRAY_PADDING (1) byte for padding
    int expected_data_size = 8 * byte_width();
    int expected_overhead =
        sizeof(uint32_t) * (4 * 2 + 1) + MMAP_ARRAY_PADDING;  // 36 + 1 = 37
    EXPECT_EQ(calculated_size, expected_data_size + expected_overhead);
    EXPECT_EQ(row_count, 4);

    // Verify WriteToTarget completes successfully and matches calculated size
    auto target = std::make_shared<MemChunkTarget>(calculated_size);
    writer.WriteToTarget(vec, target);

    // Create chunk from target data
    auto* data = target->Release();
    auto chunk = std::make_unique<VectorArrayChunk>(
        dim(), row_count, data, calculated_size, data_type(), nullptr, false);
    ASSERT_NE(chunk, nullptr);
    EXPECT_EQ(chunk->RowNums(), 4);
}

// Test with multiple sliced arrays in array_vec
TEST_P(VectorArrayChunkWriterParameterizedTest, MultipleSlicedArrays) {
    // First array: 8 rows with varying vectors
    std::vector<int> vectors_per_row1 = {1, 2, 3, 2, 1, 2, 3, 2};  // 16 total
    auto array1 =
        BuildVectorArrayListArray(vectors_per_row1, dim(), data_type());

    // Second array: 6 rows with 2 vectors each
    std::vector<int> vectors_per_row2(6, 2);  // 12 total
    auto array2 =
        BuildVectorArrayListArray(vectors_per_row2, dim(), data_type());

    // Slice both: first array rows 2-5 (4 rows), second array rows 1-4 (4 rows)
    auto sliced1 =
        std::static_pointer_cast<arrow::ListArray>(array1->Slice(2, 4));
    auto sliced2 =
        std::static_pointer_cast<arrow::ListArray>(array2->Slice(1, 4));

    ASSERT_EQ(sliced1->length(), 4);
    ASSERT_EQ(sliced2->length(), 4);

    // Calculate expected vectors from sliced arrays
    // sliced1: rows 2,3,4,5 from original = vectors_per_row1[2:6] = {3,2,1,2} = 8 vectors
    // sliced2: rows 1,2,3,4 from original = 4*2 = 8 vectors
    int expected_vectors = 8 + 8;  // 16 vectors total
    int expected_rows = 4 + 4;     // 8 rows total

    arrow::ArrayVector vec{sliced1, sliced2};

    VectorArrayChunkWriter writer(dim(), data_type(), false);
    auto [calculated_size, row_count] = writer.CalculateSize(vec);

    int expected_data_size = expected_vectors * byte_width();
    int expected_overhead = sizeof(uint32_t) * (expected_rows * 2 + 1) +
                            MMAP_ARRAY_PADDING;  // 17 * 4 + 1 = 69
    EXPECT_EQ(calculated_size, expected_data_size + expected_overhead);
    EXPECT_EQ(row_count, expected_rows);

    // Verify WriteToTarget completes successfully
    auto target = std::make_shared<MemChunkTarget>(calculated_size);
    writer.WriteToTarget(vec, target);

    // Create chunk from target data
    auto* data = target->Release();
    auto chunk = std::make_unique<VectorArrayChunk>(
        dim(), row_count, data, calculated_size, data_type(), nullptr, false);
    ASSERT_NE(chunk, nullptr);
    EXPECT_EQ(chunk->RowNums(), expected_rows);
}

// Test edge case: slice from the beginning
TEST_P(VectorArrayChunkWriterParameterizedTest, SliceFromBeginning) {
    std::vector<int> vectors_per_row = {3, 2, 1, 4, 2};  // 12 vectors total

    auto original_array =
        BuildVectorArrayListArray(vectors_per_row, dim(), data_type());

    // Slice first 2 rows (should have 3+2=5 vectors)
    auto sliced =
        std::static_pointer_cast<arrow::ListArray>(original_array->Slice(0, 2));
    ASSERT_EQ(sliced->length(), 2);

    arrow::ArrayVector vec{sliced};

    VectorArrayChunkWriter writer(dim(), data_type(), false);
    auto [calculated_size, row_count] = writer.CalculateSize(vec);

    int expected_data_size = 5 * byte_width();
    int expected_overhead =
        sizeof(uint32_t) * (2 * 2 + 1) + MMAP_ARRAY_PADDING;  // 20 + 1 = 21
    EXPECT_EQ(calculated_size, expected_data_size + expected_overhead);
    EXPECT_EQ(row_count, 2);
}

// Test edge case: slice to the end
TEST_P(VectorArrayChunkWriterParameterizedTest, SliceToEnd) {
    std::vector<int> vectors_per_row = {3, 2, 1, 4, 2};  // 12 vectors total

    auto original_array =
        BuildVectorArrayListArray(vectors_per_row, dim(), data_type());

    // Slice last 2 rows (should have 4+2=6 vectors)
    auto sliced =
        std::static_pointer_cast<arrow::ListArray>(original_array->Slice(3, 2));
    ASSERT_EQ(sliced->length(), 2);

    arrow::ArrayVector vec{sliced};

    VectorArrayChunkWriter writer(dim(), data_type(), false);
    auto [calculated_size, row_count] = writer.CalculateSize(vec);

    int expected_data_size = 6 * byte_width();
    int expected_overhead =
        sizeof(uint32_t) * (2 * 2 + 1) + MMAP_ARRAY_PADDING;  // 20 + 1 = 21
    EXPECT_EQ(calculated_size, expected_data_size + expected_overhead);
    EXPECT_EQ(row_count, 2);
}

// Test that CalculateSize and WriteToTarget produce consistent results
TEST_P(VectorArrayChunkWriterParameterizedTest, SizeConsistencyWithSlice) {
    // Use dim() from parameter, but for consistency test use a fixed dim=8
    // to match the original test's vectors_per_row expectations
    const int test_dim = 8;
    std::vector<int> vectors_per_row = {
        1, 3, 2, 4, 1, 2, 3, 1};  // 17 vectors total

    auto original_array =
        BuildVectorArrayListArray(vectors_per_row, test_dim, data_type());

    // Try various slices and verify size consistency
    std::vector<std::pair<int64_t, int64_t>> slices = {
        {0, 8},  // full array
        {0, 4},  // first half
        {4, 4},  // second half
        {2, 3},  // middle
        {1, 6},  // most of it
        {0, 1},  // single row
        {7, 1},  // last row
    };

    for (const auto& [offset, length] : slices) {
        auto sliced = std::static_pointer_cast<arrow::ListArray>(
            original_array->Slice(offset, length));
        ASSERT_EQ(sliced->length(), length);

        arrow::ArrayVector vec{sliced};

        VectorArrayChunkWriter writer(test_dim, data_type(), false);
        auto [calculated_size, row_count] = writer.CalculateSize(vec);
        EXPECT_EQ(row_count, length);

        // Write and verify the chunk was created successfully
        // This implicitly tests that CalculateSize matches the actual write
        auto target = std::make_shared<MemChunkTarget>(calculated_size);
        writer.WriteToTarget(vec, target);

        // Create chunk from target data
        auto* data = target->Release();
        auto chunk = std::make_unique<VectorArrayChunk>(test_dim,
                                                        row_count,
                                                        data,
                                                        calculated_size,
                                                        data_type(),
                                                        nullptr,
                                                        false);
        ASSERT_NE(chunk, nullptr)
            << "Failed for slice(" << offset << ", " << length << ")";
        EXPECT_EQ(chunk->RowNums(), length);
    }
}

TEST(VectorArrayChunkWriterTest, NullableRowsRoundTripThroughChunkViews) {
    constexpr int dim = 2;
    auto list_array =
        BuildNullableFloatVectorArrayListArray({1, std::nullopt, 0, 2}, dim);
    ASSERT_EQ(list_array->length(), 4);
    ASSERT_EQ(list_array->null_count(), 1);

    arrow::ArrayVector vec{list_array};
    VectorArrayChunkWriter writer(dim, DataType::VECTOR_FLOAT, true);
    auto [calculated_size, row_count] = writer.CalculateSize(vec);

    const int expected_vectors = 3;
    const int expected_size =
        (row_count + 7) / 8 + sizeof(uint32_t) * (row_count * 2 + 1) +
        expected_vectors * dim * sizeof(float) + MMAP_ARRAY_PADDING;
    EXPECT_EQ(calculated_size, expected_size);
    EXPECT_EQ(row_count, 4);

    auto target = std::make_shared<MemChunkTarget>(calculated_size);
    writer.WriteToTarget(vec, target);

    auto* data = target->Release();
    VectorArrayChunk chunk(dim,
                           row_count,
                           data,
                           calculated_size,
                           DataType::VECTOR_FLOAT,
                           nullptr,
                           true);
    auto [views, valid] = chunk.Views();
    ASSERT_EQ(views.size(), 4);
    ASSERT_TRUE(valid);
    EXPECT_TRUE(valid[0]);
    EXPECT_FALSE(valid[1]);
    EXPECT_TRUE(valid[2]);
    EXPECT_TRUE(valid[3]);
    EXPECT_EQ(views[0].length(), 1);
    EXPECT_EQ(views[1].length(), 0);
    EXPECT_EQ(views[2].length(), 0);
    EXPECT_EQ(views[3].length(), 2);

    const auto* offsets = chunk.Offsets();
    EXPECT_EQ(offsets[0], 0);
    EXPECT_EQ(offsets[1], 1);
    EXPECT_EQ(offsets[2], 1);
    EXPECT_EQ(offsets[3], 1);
    EXPECT_EQ(offsets[4], 3);

    EXPECT_ANY_THROW(chunk.View(1));
    EXPECT_EQ(chunk.View(2).length(), 0);
}

TEST(VectorArrayChunkWriterTest, ElementNullableCompactBinaryList) {
    constexpr int dim = 2;
    arrow::ListBuilder builder(arrow::default_memory_pool(),
                               std::make_shared<arrow::BinaryBuilder>());
    auto* values = static_cast<arrow::BinaryBuilder*>(builder.value_builder());
    const float first[] = {1.0F, 2.0F};
    const float second[] = {3.0F, 4.0F};
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(
        values->Append(reinterpret_cast<const uint8_t*>(first), sizeof(first))
            .ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(
        values->Append(reinterpret_cast<const uint8_t*>(second), sizeof(second))
            .ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(values->AppendNull().ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());

    VectorArrayChunkWriter writer(
        dim, DataType::VECTOR_FLOAT, true, true, "profile[embeddings]");
    auto [size, rows] = writer.CalculateSize({array});
    auto target = std::make_shared<MemChunkTarget>(size);
    writer.WriteToTarget({array}, target);
    VectorArrayChunk chunk(dim,
                           rows,
                           target->Release(),
                           size,
                           DataType::VECTOR_FLOAT,
                           nullptr,
                           true,
                           true);
    auto [views, valid] = chunk.Views();
    ASSERT_EQ(views.size(), 4);
    EXPECT_TRUE(valid[0]);
    EXPECT_FALSE(valid[1]);
    EXPECT_TRUE(valid[2]);
    EXPECT_TRUE(valid[3]);
    EXPECT_EQ(views[0].length(), 3);
    EXPECT_EQ(views[0].physical_length(), 2);
    auto proto = views[0].output_data();
    ASSERT_EQ(proto.valid_data_size(), 3);
    EXPECT_TRUE(proto.valid_data(0));
    EXPECT_FALSE(proto.valid_data(1));
    EXPECT_TRUE(proto.valid_data(2));
    EXPECT_EQ(proto.float_vector().data_size(), 4);
    EXPECT_EQ(views[2].length(), 0);
    EXPECT_EQ(views[3].length(), 1);
    EXPECT_EQ(views[3].physical_length(), 0);
    EXPECT_FALSE(views[3].output_data().valid_data(0));
    EXPECT_EQ(chunk.Offsets()[4], 2);  // physical vectors only
}

TEST(VectorArrayChunkWriterTest, ElementNullableBinaryListMmap) {
    constexpr int dim = 2;
    arrow::ListBuilder builder(arrow::default_memory_pool(),
                               std::make_shared<arrow::BinaryBuilder>());
    auto* values = static_cast<arrow::BinaryBuilder*>(builder.value_builder());
    const float first[] = {1.0F, 2.0F};
    const float second[] = {3.0F, 4.0F};
    const float third[] = {5.0F, 6.0F};
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(
        values->Append(reinterpret_cast<const uint8_t*>(first), sizeof(first))
            .ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(
        values->Append(reinterpret_cast<const uint8_t*>(second), sizeof(second))
            .ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append().ok());  // empty row
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(
        values->Append(reinterpret_cast<const uint8_t*>(third), sizeof(third))
            .ok());
    ASSERT_TRUE(values->AppendNull().ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());

    milvus::FieldMeta field_meta(milvus::FieldName("profile[embeddings]"),
                                 milvus::FieldId(1302),
                                 DataType::VECTOR_ARRAY,
                                 DataType::VECTOR_FLOAT,
                                 dim,
                                 std::nullopt,
                                 true,
                                 true);
    const auto file_path =
        TestLocalPath + "nullable_vector_array_chunk_" +
        std::to_string(
            std::chrono::steady_clock::now().time_since_epoch().count());
    {
        auto buffer =
            milvus::CreateChunkBuffer(field_meta, {array}, true, file_path);
        ASSERT_NE(buffer.guard, nullptr);
        EXPECT_TRUE(buffer.guard->is_file_backed());
        EXPECT_TRUE(std::filesystem::exists(file_path));
        auto owned_chunk = milvus::MakeChunkFromBuffer(field_meta, buffer);
        auto* chunk = dynamic_cast<VectorArrayChunk*>(owned_chunk.get());
        ASSERT_NE(chunk, nullptr);
        ASSERT_EQ(chunk->RowNums(), 5);
        EXPECT_TRUE(chunk->IsElementNullable());

        auto [views, row_validity] = chunk->Views();
        ASSERT_EQ(views.size(), 5);
        ASSERT_TRUE(row_validity);
        EXPECT_TRUE(row_validity[0]);
        EXPECT_FALSE(row_validity[1]);
        EXPECT_TRUE(row_validity[2]);
        EXPECT_TRUE(row_validity[3]);
        EXPECT_TRUE(row_validity[4]);
        EXPECT_EQ(views[0].length(), 3);
        EXPECT_EQ(views[0].physical_length(), 2);
        EXPECT_EQ(views[1].length(), 0);
        EXPECT_EQ(views[2].length(), 0);
        EXPECT_EQ(views[2].physical_length(), 0);
        EXPECT_EQ(views[3].length(), 1);
        EXPECT_EQ(views[3].physical_length(), 0);
        EXPECT_EQ(views[4].length(), 2);
        EXPECT_EQ(views[4].physical_length(), 1);

        EXPECT_ANY_THROW(chunk->View(1));
        EXPECT_EQ(chunk->View(2).length(), 0);
        const auto first_row = chunk->View(0).output_data();
        ASSERT_EQ(first_row.valid_data_size(), 3);
        EXPECT_TRUE(first_row.valid_data(0));
        EXPECT_FALSE(first_row.valid_data(1));
        EXPECT_TRUE(first_row.valid_data(2));
        ASSERT_EQ(first_row.float_vector().data_size(), 4);
        EXPECT_FLOAT_EQ(first_row.float_vector().data(0), first[0]);
        EXPECT_FLOAT_EQ(first_row.float_vector().data(3), second[1]);
        const auto all_null_row = views[3].output_data();
        ASSERT_EQ(all_null_row.valid_data_size(), 1);
        EXPECT_FALSE(all_null_row.valid_data(0));
        EXPECT_EQ(all_null_row.float_vector().data_size(), 0);
        const auto last_row = chunk->View(4).output_data();
        ASSERT_EQ(last_row.valid_data_size(), 2);
        EXPECT_TRUE(last_row.valid_data(0));
        EXPECT_FALSE(last_row.valid_data(1));
        ASSERT_EQ(last_row.float_vector().data_size(), 2);
        EXPECT_FLOAT_EQ(last_row.float_vector().data(0), third[0]);
        EXPECT_FLOAT_EQ(last_row.float_vector().data(1), third[1]);

        const auto* offsets = chunk->Offsets();
        ASSERT_NE(offsets, nullptr);
        const size_t expected_offsets[] = {0, 2, 2, 2, 2, 3};
        for (size_t i = 0; i < 6; ++i) {
            EXPECT_EQ(offsets[i], expected_offsets[i]);
        }
    }
    EXPECT_FALSE(std::filesystem::exists(file_path));
}

TEST(VectorArrayChunkWriterTest, RejectsWrongElementTypeAndWidth) {
    arrow::ListBuilder builder(arrow::default_memory_pool(),
                               std::make_shared<arrow::BinaryBuilder>());
    auto* values = static_cast<arrow::BinaryBuilder*>(builder.value_builder());
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(values->Append(std::string("short")).ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    VectorArrayChunkWriter old_writer(
        2, DataType::VECTOR_FLOAT, false, false, "old");
    EXPECT_ANY_THROW(old_writer.CalculateSize({array}));
    VectorArrayChunkWriter new_writer(
        2, DataType::VECTOR_FLOAT, false, true, "new");
    EXPECT_ANY_THROW(new_writer.CalculateSize({array}));
}

// Instantiate parameterized tests for all vector types
INSTANTIATE_TEST_SUITE_P(
    VectorTypes,
    VectorArrayChunkWriterParameterizedTest,
    ::testing::Values(
        VectorArrayWriterTestParam{DataType::VECTOR_FLOAT, 4, "FloatVector"},
        VectorArrayWriterTestParam{
            DataType::VECTOR_FLOAT16, 4, "Float16Vector"},
        VectorArrayWriterTestParam{
            DataType::VECTOR_BFLOAT16, 4, "BFloat16Vector"},
        VectorArrayWriterTestParam{DataType::VECTOR_INT8, 4, "Int8Vector"},
        VectorArrayWriterTestParam{
            DataType::VECTOR_BINARY, 32, "BinaryVector"}),
    [](const ::testing::TestParamInfo<VectorArrayWriterTestParam>& info) {
        return info.param.test_name;
    });

TEST(ChunkWriterPlanTest, EstimatesRetainedTablesOncePerChunk) {
    using namespace milvus;
    EXPECT_EQ(ChunkWriteMemoryEstimate::MmapBufferBytes(0), 0);
    EXPECT_EQ(ChunkWriteMemoryEstimate::MmapBufferBytes(12),
              ChunkWritePlan::kMaxBufferBytes);
    std::unordered_map<FieldId, FieldMeta> fields;
    for (bool nullable : {false, true}) {
        const FieldId id(1302 + nullable);
        fields.try_emplace(id,
                           FieldName("profile[embeddings]"),
                           id,
                           DataType::VECTOR_ARRAY,
                           DataType::VECTOR_FLOAT,
                           8,
                           std::nullopt,
                           true,
                           nullable);
    }
    fields.try_emplace(FieldId(1304),
                       FieldName("sparse"),
                       FieldId(1304),
                       DataType::VECTOR_SPARSE_U32_F32,
                       0,
                       std::nullopt,
                       false,
                       std::nullopt);
    const ChunkWriteMemoryEstimate vectors(fields, true);
    EXPECT_FALSE(vectors.HasArray());
    for (size_t rows : {0, 1, 250000}) {
        EXPECT_EQ(vectors.MmapBytes(rows),
                  ChunkWritePlan::kMaxBufferBytes +
                      (2 * rows + 1 + 3 * rows + 1) * sizeof(uint32_t) +
                      (rows + 1) * sizeof(uint64_t));
    }

    fields.try_emplace(FieldId(1305),
                       FieldName("tags"),
                       FieldId(1305),
                       DataType::ARRAY,
                       DataType::INT64,
                       false,
                       false,
                       std::nullopt);
    const ChunkWriteMemoryEstimate memory(fields, false);
    EXPECT_TRUE(memory.HasArray());
    EXPECT_EQ(memory.MmapBytes(250000), 0);
    const ChunkWriteMemoryEstimate mixed(fields, true);
    EXPECT_TRUE(mixed.HasArray());
    EXPECT_EQ(mixed.MmapBytes(250000), vectors.MmapBytes(250000));
}

TEST(ChunkWriterPlanTest, SlicedValiditySpansTwoWriteBlocks) {
    using namespace milvus;
    const size_t block = ChunkWritePlan::kBlockBytes;
    const auto bits = arrow::Buffer::FromString(std::string(block + 4, '\x96'));
    const auto length = block * 8 + 9;
    arrow::BooleanArray values(length, bits, bits);
    arrow::BooleanArray valid(10, bits);
    ChunkBitmap bitmap;
    bitmap.Append(*values.Slice(3), 0, length - 6);
    bitmap.Append(valid, 0, 10);
    const auto path = TestLocalPath + "sliced_validity";
    MmapChunkTarget file(path, false, block + 2, storage::io::Priority::HIGH);
    bitmap.Write(file, 0);
    const auto* bytes = reinterpret_cast<const uint8_t*>(file.Release());
    // 0x96 rotated right by three, then three source bits and ten valid bits.
    EXPECT_EQ(bytes[0], 0xd2);
    EXPECT_EQ(bytes[block - 1], 0xd2);
    EXPECT_EQ(bytes[block], 0xfa);
    EXPECT_EQ(bytes[block + 1], 0x1f);
}

TEST(ChunkWriterPlanTest, MatchesImmediateSerializationAcrossWriterTypes) {
    using namespace milvus;
    using namespace milvus::storage;
    const auto old_mode = FileWriterConfig::Get().mode;
    const auto old_backend = AsyncFileIO::GetBackend();
    char directory[] = "/tmp/milvus-writer-plan-XXXXXX";
    ASSERT_NE(mkdtemp(directory), nullptr);
    const auto cleanup = folly::makeGuard([&] {
        FileWriterConfig::Configure(old_mode,
                                    FileWriterConfig::Get().buffer_size);
        AsyncFileIO::SetBackend(old_backend);
        std::filesystem::remove_all(directory);
    });
    io::WriteRateLimiter::GetInstance().Configure(
        100000, 81920, 327680, -1, -1, -1);

    arrow::BinaryBuilder binary_builder;
    ASSERT_TRUE(binary_builder.Append("prefix").ok());
    ASSERT_TRUE(binary_builder.AppendNull().ok());
    ASSERT_TRUE(
        binary_builder
            .Append(std::string(2 * ChunkWritePlan::kBlockBytes + 13, 'x'))
            .ok());
    ASSERT_TRUE(binary_builder.Append("tail").ok());
    std::shared_ptr<arrow::Array> binary;
    ASSERT_TRUE(binary_builder.Finish(&binary).ok());
    struct CountingMmapTarget : MmapChunkTarget {
        using MmapChunkTarget::MmapChunkTarget;
        size_t views{0};

        void
        WriteView(const void* data, size_t size) override {
            ++views;
            MmapChunkTarget::WriteView(data, size);
        }
    };
    auto check = [&](std::shared_ptr<ChunkWriterBase> writer,
                     arrow::ArrayVector arrays,
                     bool single_array_payload = false) {
        const auto [size, rows] = writer->CalculateSize(arrays);
        const auto cap = (size + 4095) & ~size_t{4095};
        auto memory = std::make_shared<MemChunkTarget>(cap, false);
        writer->WriteToTarget(arrays, memory);
        ASSERT_EQ(memory->Tell(), size);
        const std::string expected(memory->Release(), size);
        for (auto backend :
             {AsyncFileIO::Backend::Pool, AsyncFileIO::Backend::IoUring}) {
            AsyncFileIO::SetBackend(backend);
            for (auto mode : {WriteMode::BUFFERED, WriteMode::DIRECT}) {
                FileWriterConfig::Configure(
                    mode, FileWriterConfig::Get().buffer_size);
                auto target = std::make_shared<CountingMmapTarget>(
                    std::string(directory) + "/data",
                    false,
                    cap,
                    io::Priority::LOW);
                target->KeepAlive(writer);
                for (const auto& array : arrays) target->KeepAlive(array);
                writer->WriteToTarget(arrays, target);
                if (single_array_payload) {
                    EXPECT_EQ(target->views, 1);  // Only the serialized header.
                }
                EXPECT_EQ(target->Tell(), size);
                EXPECT_EQ(std::string(target->Release(), size), expected);
            }
        }
    };
    check(std::make_shared<StringChunkWriter>(true),
          {binary->Slice(1, 2), binary->Slice(3, 1)});
    check(std::make_shared<JSONChunkWriter>(true), {binary->Slice(1, 3)});
    check(std::make_shared<GeometryChunkWriter>(true), {binary->Slice(1, 3)});
    check(std::make_shared<SparseFloatVectorChunkWriter>(true),
          {binary->Slice(1, 3)});

    arrow::BooleanBuilder bool_builder;
    ASSERT_TRUE(
        bool_builder
            .AppendValues(std::vector<bool>{true, false, true, false, true})
            .ok());
    std::shared_ptr<arrow::Array> booleans;
    ASSERT_TRUE(bool_builder.Finish(&booleans).ok());
    check(std::make_shared<ChunkWriter<arrow::BooleanArray, bool>>(1, true),
          {std::make_shared<arrow::BooleanArray>(0, nullptr),
           booleans->Slice(1, 3),
           booleans->Slice(4, 1)});
    arrow::Int32Builder number_builder;
    ASSERT_TRUE(number_builder.AppendValues({1, 2, 3, 4}).ok());
    std::shared_ptr<arrow::Array> numbers;
    ASSERT_TRUE(number_builder.Finish(&numbers).ok());
    check(std::make_shared<ChunkWriter<arrow::Int32Array, int32_t>>(1, true),
          {numbers->Slice(1, 3)});

    for (const auto element_type : {DataType::VARCHAR, DataType::INT32}) {
        arrow::BinaryBuilder array_builder;
        proto::schema::ScalarField row;
        if (element_type == DataType::VARCHAR) {
            // With five rows, the second payload's offsets straddle a block.
            row.mutable_string_data()->add_data(
                std::string(ChunkWritePlan::kBlockBytes - 51, 'x'));
        } else {
            row.mutable_int_data()->mutable_data()->Resize(
                ChunkWritePlan::kBlockBytes / sizeof(int32_t) + 3, 123);
        }
        ASSERT_TRUE(array_builder.Append(row.SerializeAsString()).ok());
        ASSERT_TRUE(array_builder.AppendNull().ok());
        ASSERT_TRUE(array_builder.Append("").ok());
        row.Clear();
        if (element_type == DataType::VARCHAR) {
            row.mutable_string_data()->add_data("one");
            row.mutable_string_data()->add_data("two");
        } else {
            row.mutable_int_data()->add_data(456);
        }
        ASSERT_TRUE(array_builder.Append(row.SerializeAsString()).ok());
        ASSERT_TRUE(array_builder.Append("").ok());
        std::shared_ptr<arrow::Array> arrays;
        ASSERT_TRUE(array_builder.Finish(&arrays).ok());
        check(std::make_shared<ArrayChunkWriter>(element_type, true),
              {arrays},
              true);
    }

    auto child = std::make_shared<arrow::Int32Builder>();
    arrow::ListBuilder lists(arrow::default_memory_pool(), child);
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(child->AppendValues({10, 20, 30}).ok());
    ASSERT_TRUE(lists.AppendNull().ok());
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(child->Append(40).ok());
    std::shared_ptr<arrow::Array> list_array;
    ASSERT_TRUE(lists.Finish(&list_array).ok());
    proto::schema::TypeSchema type;
    type.set_nullable(true);
    type.mutable_array_element()->set_leaf_type(proto::schema::DataType::Int32);
    check(std::make_shared<ColumnarArrayChunkWriter>(type), {list_array});

    const std::vector<FieldId> ids{FieldId(100), FieldId(101), FieldId(102)};
    const std::vector<FieldMeta> metas{
        FieldMeta(FieldName("n"), ids[0], DataType::INT32, true, std::nullopt),
        FieldMeta(FieldName("b"), ids[1], DataType::BOOL, true, std::nullopt),
        FieldMeta(FieldName("s"),
                  ids[2],
                  DataType::VARCHAR,
                  4 * 1024 * 1024,
                  true,
                  std::nullopt)};
    const std::vector<arrow::ArrayVector> columns{
        {numbers->Slice(1, 3)}, {booleans->Slice(1, 3)}, {binary->Slice(1, 3)}};
    const auto memory_chunks = CreateGroupChunk(ids, metas, columns, false);
    const auto file_chunks =
        CreateGroupChunk(ids,
                         metas,
                         columns,
                         false,
                         std::string(directory) + "/group",
                         proto::common::LOW,
                         MmapChunkWritebackMode::FdatasyncOnFinish);
    // Compare each column against a standalone chunk, so a shared group
    // offset bug cannot hide behind matching memory and file layouts.
    const auto* base = file_chunks.at(ids.front())->RawData();
    size_t offset = 0;
    for (size_t i = 0; i < ids.size(); ++i) {
        const auto expected = CreateChunkBuffer(metas[i], columns[i], false);
        const auto& actual = file_chunks.at(ids[i]);
        ASSERT_EQ(actual->RawData(), base + offset);
        for (const auto* chunk :
             {actual.get(), memory_chunks.at(ids[i]).get()}) {
            ASSERT_EQ(chunk->Size(), expected.size);
            EXPECT_EQ(
                std::memcmp(chunk->RawData(), expected.data, expected.size), 0);
        }
        offset += expected.size;
        while (offset % ChunkTarget::ALIGNED_SIZE != 0) {
            ASSERT_EQ(base[offset], 0);
            ++offset;
        }
    }
    EXPECT_EQ(std::filesystem::file_size(std::string(directory) + "/group"),
              offset);
}
