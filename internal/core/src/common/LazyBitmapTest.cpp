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
#include <memory>
#include <type_traits>
#include <utility>

#include "common/LazyBitmap.h"
#include "common/Types.h"
#include "common/Vector.h"

using namespace milvus;

static_assert(!std::is_copy_constructible_v<LazyBitmap>);
static_assert(!std::is_copy_assignable_v<LazyBitmap>);

TEST(LazyBitmapTest, AllZeroAnswersWithoutStorage) {
    auto mask = LazyBitmap::MakeAllZero(1000);
    EXPECT_EQ(mask.size(), 1000);
    EXPECT_TRUE(mask.none());
    EXPECT_FALSE(mask.all());
    EXPECT_EQ(mask.count(), 0);
    EXPECT_FALSE(mask.IsMaterialized()) << "read accessors must not allocate";
}

TEST(LazyBitmapTest, EmptyMask) {
    auto mask = LazyBitmap::MakeAllZero(0);
    EXPECT_TRUE(mask.none());
    EXPECT_TRUE(mask.all());
    EXPECT_EQ(mask.count(), 0);
    EXPECT_EQ(mask.Materialize().size(), 0);
}

TEST(LazyBitmapTest, MaterializeAllocatesZeroedBits) {
    auto mask = LazyBitmap::MakeAllZero(130);
    auto bits = mask.Materialize();
    EXPECT_TRUE(mask.IsMaterialized());
    EXPECT_EQ(bits.size(), 130);
    EXPECT_TRUE(bits.none());

    bits.set(7);
    bits.set(129);
    EXPECT_EQ(mask.count(), 2);
    EXPECT_FALSE(mask.none());
    EXPECT_FALSE(mask.all());

    // A second call returns the same storage.
    auto again = mask.Materialize();
    EXPECT_EQ(again.data(), bits.data());
    EXPECT_TRUE(again[7]);
}

TEST(LazyBitmapTest, OwnsBitmap) {
    TargetBitmap bitmap(70, true);
    LazyBitmap mask(std::move(bitmap));
    EXPECT_TRUE(mask.IsMaterialized());
    EXPECT_TRUE(mask.all());
    EXPECT_EQ(mask.count(), 70);

    // Storage follows the bitmap when it moves.
    LazyBitmap moved(std::move(mask));
    EXPECT_EQ(mask.size(), 0);
    EXPECT_FALSE(mask.IsMaterialized());
    EXPECT_EQ(moved.count(), 70);

    mask = std::move(moved);
    EXPECT_EQ(moved.size(), 0);
    EXPECT_FALSE(moved.IsMaterialized());
    EXPECT_EQ(mask.count(), 70);
}

TEST(LazyBitmapTest, BorrowKeepsOwnerAlive) {
    auto column =
        std::make_shared<ColumnVector>(TargetBitmap(64), TargetBitmap(64));
    TargetBitmapView(column->MutableRawData(), 64).set(3);
    std::weak_ptr<ColumnVector> weak = column;

    auto mask =
        LazyBitmap::Borrow(column, column->MutableRawData(), column->size());
    column.reset();
    EXPECT_FALSE(weak.expired());
    EXPECT_EQ(mask.count(), 1);
    EXPECT_TRUE(mask.Materialize()[3]);

    LazyBitmap destination(TargetBitmap(32, true));
    destination = std::move(mask);
    EXPECT_FALSE(mask.IsMaterialized());
    EXPECT_EQ(mask.size(), 0);
    EXPECT_FALSE(weak.expired());
    EXPECT_TRUE(destination.Materialize()[3]);

    destination = LazyBitmap::MakeAllZero(12);
    EXPECT_TRUE(weak.expired());
    EXPECT_EQ(destination.size(), 12);
    EXPECT_FALSE(destination.IsMaterialized());
}

TEST(LazyBitmapTest, VectorCarriesMaskInRowVector) {
    auto output = MakeLazyBitmapOutput(LazyBitmap::MakeAllZero(16));
    EXPECT_EQ(output->size(), 16);
    auto vector = TryGetLazyBitmapVector(output);
    ASSERT_NE(vector, nullptr);
    EXPECT_FALSE(vector->bitmap().IsMaterialized());

    auto column =
        std::make_shared<ColumnVector>(DataType::INT64, 4, std::nullopt);
    EXPECT_EQ(TryGetLazyBitmapVector(column), nullptr);
}

TEST(LazyBitmapTest, CloneEmptyRowWithFixedSizeMask) {
    auto row = MakeLazyBitmapOutput(LazyBitmap(TargetBitmap(64, true)));
    auto clone = row->cloneEmpty(8);
    ASSERT_EQ(clone->size(), 8);
    auto child = TryGetLazyBitmapVector(clone);
    ASSERT_NE(child, nullptr);
    EXPECT_EQ(child->bitmap().size(), 8);
    EXPECT_FALSE(child->bitmap().IsMaterialized());
    EXPECT_EQ(GetLazyBitmapVector(row)->bitmap().count(), 64);
}

TEST(LazyBitmapTest, RowResizeRejectsFixedSizeMask) {
    auto row = MakeLazyBitmapOutput(LazyBitmap::MakeAllZero(64));
    auto child = GetLazyBitmapVector(row);

    EXPECT_THROW(row->resize(8), SegcoreError);
    EXPECT_EQ(row->size(), 64);
    EXPECT_EQ(child->size(), 64);
    EXPECT_EQ(child->bitmap().size(), 64);
    EXPECT_FALSE(child->bitmap().IsMaterialized());
}
