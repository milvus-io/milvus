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
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/array/array_nested.h"
#include "arrow/array/builder_nested.h"
#include "common/Chunk.h"
#include "common/ChunkTarget.h"
#include "common/ChunkWriter.h"
#include "common/FieldMeta.h"
#include "common/Types.h"
#include "gtest/gtest.h"
#include "test_utils/Constants.h"

using milvus::DataType;
using milvus::MemChunkTarget;
using milvus::MMAP_ARRAY_PADDING;
using milvus::VectorArrayChunk;
using milvus::VectorArrayChunkWriter;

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
    auto [calculated_size, row_count] = writer.calculate_size(vec);

    // Expected size:
    // - 12 vectors * byte_width bytes for data
    // - MMAP_ARRAY_PADDING (1) byte for padding
    int expected_data_size = 12 * byte_width();
    int expected_overhead =
        sizeof(milvus::ArrayOffset) * (5 + 1) + MMAP_ARRAY_PADDING;
    EXPECT_EQ(calculated_size, expected_data_size + expected_overhead);
    EXPECT_EQ(row_count, 5);

    // Verify write_to_target works correctly
    auto target = std::make_shared<MemChunkTarget>(calculated_size);
    writer.write_to_target(vec, target);

    // Create chunk from target data
    auto* data = target->release();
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
    auto [calculated_size, row_count] = writer.calculate_size(vec);

    // Expected size with the fix:
    // - 8 vectors * byte_width bytes for data
    // - MMAP_ARRAY_PADDING (1) byte for padding
    int expected_data_size = 8 * byte_width();
    int expected_overhead =
        sizeof(milvus::ArrayOffset) * (4 + 1) + MMAP_ARRAY_PADDING;
    EXPECT_EQ(calculated_size, expected_data_size + expected_overhead);
    EXPECT_EQ(row_count, 4);

    // Verify write_to_target completes successfully and matches calculated size
    auto target = std::make_shared<MemChunkTarget>(calculated_size);
    writer.write_to_target(vec, target);

    // Create chunk from target data
    auto* data = target->release();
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
    auto [calculated_size, row_count] = writer.calculate_size(vec);

    int expected_data_size = expected_vectors * byte_width();
    int expected_overhead =
        sizeof(milvus::ArrayOffset) * (expected_rows + 1) + MMAP_ARRAY_PADDING;
    EXPECT_EQ(calculated_size, expected_data_size + expected_overhead);
    EXPECT_EQ(row_count, expected_rows);

    // Verify write_to_target completes successfully
    auto target = std::make_shared<MemChunkTarget>(calculated_size);
    writer.write_to_target(vec, target);

    // Create chunk from target data
    auto* data = target->release();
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
    auto [calculated_size, row_count] = writer.calculate_size(vec);

    int expected_data_size = 5 * byte_width();
    int expected_overhead =
        sizeof(milvus::ArrayOffset) * (2 + 1) + MMAP_ARRAY_PADDING;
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
    auto [calculated_size, row_count] = writer.calculate_size(vec);

    int expected_data_size = 6 * byte_width();
    int expected_overhead =
        sizeof(milvus::ArrayOffset) * (2 + 1) + MMAP_ARRAY_PADDING;
    EXPECT_EQ(calculated_size, expected_data_size + expected_overhead);
    EXPECT_EQ(row_count, 2);
}

// Test that calculate_size and write_to_target produce consistent results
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
        auto [calculated_size, row_count] = writer.calculate_size(vec);
        EXPECT_EQ(row_count, length);

        // Write and verify the chunk was created successfully
        // This implicitly tests that calculate_size matches the actual write
        auto target = std::make_shared<MemChunkTarget>(calculated_size);
        writer.write_to_target(vec, target);

        // Create chunk from target data
        auto* data = target->release();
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
    auto [calculated_size, row_count] = writer.calculate_size(vec);

    const int expected_vectors = 3;
    const int expected_size =
        milvus::ArrayColumnLayout::NodeDataOffset(row_count, true) +
        sizeof(milvus::ArrayOffset) * (row_count + 1) +
        expected_vectors * dim * sizeof(float) + MMAP_ARRAY_PADDING;
    EXPECT_EQ(calculated_size, expected_size);
    EXPECT_EQ(row_count, 4);

    auto target = std::make_shared<MemChunkTarget>(calculated_size);
    writer.write_to_target(vec, target);

    auto* data = target->release();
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
    auto [size, rows] = writer.calculate_size({array});
    auto target = std::make_shared<MemChunkTarget>(size);
    writer.write_to_target({array}, target);
    VectorArrayChunk chunk(dim,
                           rows,
                           target->release(),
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

TEST_P(VectorArrayChunkWriterParameterizedTest,
       NullableLeafSlicesPreserveLogicalMapping) {
    arrow::ListBuilder builder(arrow::default_memory_pool(),
                               std::make_shared<arrow::BinaryBuilder>());
    auto* values = static_cast<arrow::BinaryBuilder*>(builder.value_builder());
    std::vector<uint8_t> first(byte_width(), 1);
    std::vector<uint8_t> second(byte_width(), 2);
    std::vector<uint8_t> third(byte_width(), 3);
    ASSERT_TRUE(builder.Append().ok());  // discarded prefix row
    ASSERT_TRUE(values->Append(third.data(), third.size()).ok());
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(values->Append(first.data(), first.size()).ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(values->Append(second.data(), second.size()).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append().ok());  // empty
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(values->AppendNull().ok());  // all-null
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(values->Append(third.data(), third.size()).ok());
    ASSERT_TRUE(values->AppendNull().ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    arrow::ArrayVector slices{array->Slice(1, 3), array->Slice(4, 2)};
    VectorArrayChunkWriter writer(dim(), data_type(), true, true);
    const auto [size, rows] = writer.calculate_size(slices);
    auto target = std::make_shared<MemChunkTarget>(size);
    writer.write_to_target(slices, target);
    EXPECT_EQ(target->tell(), size);
    auto* data = target->release();
    VectorArrayChunk chunk(
        dim(), rows, data, size, data_type(), nullptr, true, true);
    EXPECT_EQ(chunk.LogicalElementCount(), 6);
    EXPECT_EQ(chunk.PhysicalElementCount(), 3);
    EXPECT_EQ(chunk.child().RowNums(), 6);
    const milvus::ArrayOffset logical[] = {0, 3, 3, 3, 4, 6};
    const size_t physical[] = {0, 2, 2, 2, 2, 3};
    for (size_t row = 0; row <= 5; ++row) {
        EXPECT_EQ(chunk.LogicalOffsets()[row], logical[row]);
        EXPECT_EQ(chunk.Offsets()[row], physical[row]);
    }
    const int64_t l2p[] = {0, -1, 1, -1, 2, -1};
    for (int64_t logical = 0; logical < 6; ++logical) {
        EXPECT_EQ(chunk.LogicalToPhysical(logical), l2p[logical]);
        EXPECT_EQ(chunk.child().ValueAt(logical) == nullptr, l2p[logical] < 0);
    }
    const int64_t p2l[] = {0, 2, 4};
    for (int64_t physical = 0; physical < 3; ++physical) {
        EXPECT_EQ(chunk.PhysicalToLogical(physical), p2l[physical]);
    }
    EXPECT_EQ(memcmp(chunk.Data(), first.data(), byte_width()), 0);
    EXPECT_EQ(memcmp(chunk.Data() + byte_width(), second.data(), byte_width()),
              0);
    EXPECT_EQ(
        memcmp(chunk.Data() + 2 * byte_width(), third.data(), byte_width()), 0);
    EXPECT_GE(reinterpret_cast<const char*>(chunk.Offsets()), data);
    EXPECT_LT(reinterpret_cast<const char*>(chunk.Offsets()), data + size);
    EXPECT_GE(chunk.child().RawData(), data);
    EXPECT_LT(chunk.Data(), data + size);
    const auto last = chunk.View(4);
    EXPECT_EQ(last.length(), 2);
    EXPECT_EQ(last.physical_length(), 1);
    EXPECT_TRUE(last.element_validity_view()[0]);
    EXPECT_FALSE(last.element_validity_view()[1]);
    EXPECT_ANY_THROW(chunk.LogicalToPhysical(6));
    EXPECT_ANY_THROW(chunk.PhysicalToLogical(3));
}

TEST(VectorArrayChunkWriterTest, AllNullLeafUsesPackedValidityAndRowOffsets) {
    constexpr size_t logical_count = 1 << 20;
    milvus::TargetBitmap validity(logical_count, false);
    const milvus::VectorArrayView value(nullptr,
                                        2,
                                        logical_count,
                                        0,
                                        DataType::VECTOR_FLOAT,
                                        validity.view(),
                                        true);
    const std::vector<milvus::VectorArrayView> rows{value, {}};
    const uint8_t row_bits = 1;
    const auto row_validity = milvus::ValidityView::FromPacked(&row_bits);
    const auto size =
        milvus::VectorArrayChunkSize(rows, true, true, row_validity);
    EXPECT_EQ(size,
              8 + 3 * sizeof(milvus::ArrayOffset) + logical_count / 8 +
                  3 * sizeof(milvus::ArrayOffset) + MMAP_ARRAY_PADDING);
    auto target = std::make_shared<MemChunkTarget>(size);
    milvus::WriteVectorArrayChunk(rows, row_validity, target, true, true);
    EXPECT_EQ(target->tell(), size);
    VectorArrayChunk chunk(2,
                           rows.size(),
                           target->release(),
                           size,
                           DataType::VECTOR_FLOAT,
                           nullptr,
                           true,
                           true);
    EXPECT_EQ(chunk.PhysicalElementCount(), 0);
    EXPECT_EQ(chunk.LogicalElementCount(), logical_count);
    EXPECT_EQ(chunk.View(0).length(), logical_count);
    EXPECT_EQ(chunk.View(0).physical_length(), 0);
    EXPECT_FALSE(chunk.isValid(1));
    EXPECT_EQ(chunk.LogicalOffsets()[2], logical_count);
    EXPECT_EQ(chunk.LogicalToPhysical(logical_count - 1), -1);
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
            milvus::create_chunk_buffer(field_meta, {array}, true, file_path);
        ASSERT_NE(buffer.guard, nullptr);
        EXPECT_TRUE(buffer.guard->is_file_backed());
        EXPECT_TRUE(std::filesystem::exists(file_path));
        auto owned_chunk = milvus::make_chunk_from_buffer(field_meta, buffer);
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
    EXPECT_ANY_THROW(old_writer.calculate_size({array}));
    VectorArrayChunkWriter new_writer(
        2, DataType::VECTOR_FLOAT, false, true, "new");
    EXPECT_ANY_THROW(new_writer.calculate_size({array}));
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
