// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

#include <gtest/gtest.h>
#include <arrow/api.h>

#include "common/ChunkWriter.h"
#include "common/DaxChunkTarget.h"
#include "test_utils/DaxArenaTestPeer.h"

namespace milvus {
namespace {

TEST(DaxChunkTarget, FailedWriteReturnsReservation) {
    auto arena = storage::DaxArenaTestPeer::Create(4096);
    {
        DaxChunkTarget target(arena, 4);
        target.write("abcd", 4);
        EXPECT_THROW(target.write("e", 1), SegcoreError);
        EXPECT_EQ(arena->ReservedBytes(), 4096);
    }
    EXPECT_EQ(arena->ReservedBytes(), 0);
    {
        DaxChunkTarget target(arena, 4);
        target.write("ab", 2);
        EXPECT_THROW(target.release(), SegcoreError);
    }
    EXPECT_EQ(arena->ReservedBytes(), 0);
}

TEST(DaxChunkTarget, MatchesExistingChunkLayoutAndRetainsReaders) {
    const std::vector<FieldId> ids{FieldId(100), FieldId(101)};
    const std::vector<FieldMeta> fields{
        FieldMeta(
            FieldName("number"), ids[0], DataType::INT64, true, std::nullopt),
        FieldMeta(FieldName("text"),
                  ids[1],
                  DataType::VARCHAR,
                  100,
                  true,
                  std::nullopt)};
    arrow::Int64Builder numbers;
    arrow::BinaryBuilder strings;
    ASSERT_TRUE(numbers.Append(17).ok());
    ASSERT_TRUE(numbers.AppendNull().ok());
    ASSERT_TRUE(numbers.Append(-31).ok());
    ASSERT_TRUE(strings.Append("first").ok());
    ASSERT_TRUE(strings.AppendNull().ok());
    ASSERT_TRUE(strings.Append("last").ok());
    const std::vector<arrow::ArrayVector> arrays{
        {numbers.Finish().ValueOrDie()}, {strings.Finish().ValueOrDie()}};
    auto memory = create_group_chunk(ids, fields, arrays, false);
    auto arena = storage::DaxArenaTestPeer::Create(8192);
    auto chunks = create_group_chunk(ids,
                                     fields,
                                     arrays,
                                     false,
                                     "",
                                     proto::common::LoadPriority::HIGH,
                                     MmapChunkWritebackMode::Disabled,
                                     arena);
    ASSERT_EQ(arena->ReservedBytes(), 8192);
    for (const auto id : ids) {
        ASSERT_EQ(chunks.at(id)->Size(), memory.at(id)->Size());
        EXPECT_EQ(memcmp(chunks.at(id)->Data(),
                         memory.at(id)->Data(),
                         chunks.at(id)->Size()),
                  0);
        EXPECT_TRUE(storage::DaxArenaTestPeer::Contains(
            arena, chunks.at(id)->Data(), chunks.at(id)->Size()));
        EXPECT_EQ(chunks.at(id)->CellByteSize().memory_bytes, 0);
        EXPECT_EQ(chunks.at(id)->CellByteSize().file_bytes,
                  chunks.at(id)->Size());
    }
    // A reader of one field keeps the entire group allocation alive.
    auto reader = chunks.at(ids[0]);
    chunks.clear();
    EXPECT_THROW(arena->Allocate(1), SegcoreError);
    EXPECT_EQ(memcmp(reader->Data(), memory.at(ids[0])->Data(), reader->Size()),
              0);
    reader.reset();
    EXPECT_EQ(arena->ReservedBytes(), 0);
    EXPECT_NO_THROW(create_group_chunk(ids,
                                       fields,
                                       arrays,
                                       false,
                                       "",
                                       proto::common::LoadPriority::HIGH,
                                       MmapChunkWritebackMode::Disabled,
                                       arena));
    EXPECT_EQ(arena->ReservedBytes(), 0);
}

}  // namespace
}  // namespace milvus
