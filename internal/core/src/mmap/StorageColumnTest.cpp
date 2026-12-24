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

#include "mmap/StorageColumn.h"

#include <arrow/api.h>
#include <gtest/gtest.h>

#include "common/OpContext.h"
#include "milvus-storage/common/extend_status.h"
#include "mmap/ChunkStorage.h"
#include "mmap/ColumnGetter.h"

namespace milvus::storage_column_test {

static_assert(std::is_base_of_v<ColumnInterface, StorageColumn>);
static_assert(!std::is_base_of_v<ChunkStorage, StorageColumn>);

namespace api = milvus_storage::api;

// Two two-row chunks sliced from a five-row source exercise nonzero Arrow
// value offsets and validity bit offsets in both Scan and Take.
class TestColumnAccessor final : public api::ColumnAccessor {
 public:
    explicit TestColumnAccessor(std::shared_ptr<arrow::Array> array) {
        const auto schema = arrow::schema({arrow::field("101", array->type())});
        for (int64_t first : {1, 3}) {
            batches.push_back(
                arrow::RecordBatch::Make(schema, 2, {array->Slice(first, 2)}));
        }
    }

    using Infos = std::shared_ptr<const std::vector<api::ChunkInfo>>;
    folly::SemiFuture<arrow::Result<Infos>>
    get_chunk_infos_async(folly::CancellationToken) const override {
        ++opens;
        auto infos = std::make_shared<std::vector<api::ChunkInfo>>(2);
        for (size_t i = 0; i < 2; ++i) {
            (*infos)[i].global_row_end = 2 * (i + 1);
            (*infos)[i].number_of_rows = 2;
        }
        return folly::makeSemiFuture(arrow::Result<Infos>(std::move(infos)));
    }

    folly::SemiFuture<arrow::Result<api::ScanBatch>>
    scan_async(int64_t,
               int64_t,
               std::string,
               folly::CancellationToken) const override {
        return folly::makeSemiFuture(arrow::Result<api::ScanBatch>(
            arrow::Status::NotImplemented("Use chunk scan")));
    }

    folly::SemiFuture<arrow::Result<api::ScanBatch>>
    scan_async(int64_t id,
               std::string,
               folly::CancellationToken) const override {
        ++scans;
        if (!status.ok()) {
            return folly::makeSemiFuture(arrow::Result<api::ScanBatch>(status));
        }
        return folly::makeSemiFuture(arrow::Result<api::ScanBatch>(
            api::ScanBatch{id * 2, id * 2 + 2, batches.at(id)}));
    }

    folly::SemiFuture<arrow::Result<api::TakeBatch>>
    take_async(std::vector<int64_t> offsets,
               folly::CancellationToken) const override {
        ++takes;
        taken = std::move(offsets);
        api::TakeBatch result;
        result.batches = batches;
        for (auto row : taken) {
            result.rows.push_back({row / 2, row % 2});
        }
        return folly::makeSemiFuture(
            arrow::Result<api::TakeBatch>(std::move(result)));
    }

    folly::SemiFuture<arrow::Status>
    prefetch_async(int64_t start,
                   int64_t count,
                   folly::CancellationToken) const override {
        prefetched = {start, count};
        return folly::makeSemiFuture(arrow::Status::OK());
    }

    folly::SemiFuture<arrow::Status>
    prefetch_async(int64_t, folly::CancellationToken) const override {
        return folly::makeSemiFuture(arrow::Status::OK());
    }

    std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
    mutable std::pair<int64_t, int64_t> prefetched{-1, 0};
    mutable int opens = 0;
    mutable int scans = 0;
    mutable int takes = 0;
    mutable std::vector<int64_t> taken;
    arrow::Status status;
};

TEST(StorageColumnTest, CursorOwnsOnlyItsReadAndPreservesSliceOffsets) {
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.AppendValues({0, 10}).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.AppendValues({30, 40}).ok());
    auto accessor =
        std::make_shared<TestColumnAccessor>(builder.Finish().ValueOrDie());
    StorageColumn column(
        FieldMeta(
            FieldName("n"), FieldId(101), DataType::INT64, true, std::nullopt),
        {nullptr, "101", 4, false, accessor});
    ColumnGetter<int64_t> getter(nullptr, column);
    EXPECT_THROW(ColumnGetter<double>(nullptr, column), SegcoreError);
    column.Prepare(nullptr);
    EXPECT_EQ(column.NumRows(), 4);
    EXPECT_EQ(column.DataByteSize(), 0);
    auto warmup = ScanOptions::ForData(1, TargetType::None);
    warmup.prefetch = true;
    ASSERT_NE(column.Scan(nullptr, warmup), nullptr);
    EXPECT_EQ(accessor->prefetched, std::make_pair(int64_t{1}, int64_t{3}));
    EXPECT_EQ(accessor->scans, 0);
    EXPECT_EQ(accessor->opens, 0);
    const auto options = ScanOptions::ForData(0, TargetType::Int64);
    auto cursor = column.Scan(nullptr, options);
    ScanBatch batch;
    ASSERT_TRUE(cursor->Next(1, ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.values.data_as<int64_t>()[0], 10);
    ASSERT_TRUE(cursor->Next(2, ScanReadMode::ValidityOnly, &batch));
    EXPECT_EQ(batch.size, 1);
    ASSERT_TRUE(batch.validity);
    EXPECT_FALSE(batch.validity[0]);
    EXPECT_TRUE(batch.values.empty());
    EXPECT_EQ(accessor->scans, 1);
    cursor->Seek(3);
    ASSERT_TRUE(cursor->Next(2, ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(batch.values.data_as<int64_t>()[0], 40);
    EXPECT_EQ(cursor->Position(), 4);
    EXPECT_FALSE(cursor->Next(1, ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(accessor->scans, 2);
    cursor = column.Scan(nullptr, options);
    ASSERT_TRUE(cursor->Next(1, ScanReadMode::DataAndValidity, &batch));
    EXPECT_EQ(accessor->scans, 3);
    EXPECT_EQ(accessor->opens, 1);

    const int32_t rows[]{3, 1, -1, 3, 0};
    TargetBitmap mask(5, true);
    mask[2] = false;
    const auto view = mask.view();
    auto take = column.Take(nullptr,
                            {OffsetView::From(rows, 5),
                             TargetType::Int64,
                             nullptr,
                             TakePinPolicy::Batch,
                             &view});
    EXPECT_EQ(accessor->taken, (std::vector<int64_t>{3, 1, 3, 0}));
    EXPECT_EQ(take->Get<int64_t>(0).value, 40);
    EXPECT_FALSE(take->IsValid(1));
    EXPECT_THROW(take->Get<int64_t>(2), SegcoreError);
    EXPECT_EQ(take->Get<int64_t>(3).value, 40);
    EXPECT_EQ(take->Get<int64_t>(4).value, 10);
    // The getter takes each logical chunk once, even across backward seeks.
    const auto takes = accessor->takes;
    EXPECT_EQ(getter.Get(2), 30);
    EXPECT_EQ(accessor->taken, (std::vector<int64_t>{2, 3}));
    EXPECT_EQ(getter.Get(3), 40);
    EXPECT_EQ(accessor->takes, takes + 1);
    EXPECT_FALSE(getter.Get(1).has_value());
    EXPECT_EQ(accessor->taken, (std::vector<int64_t>{0, 1}));
    EXPECT_EQ(getter.Get(2), 30);
    EXPECT_EQ(accessor->takes, takes + 2);
    EXPECT_THROW(getter.Get(4), SegcoreError);
    EXPECT_THROW(getter.Get(-1), SegcoreError);
}

TEST(StorageColumnTest, ArrowViewsAndGetterLifetimes) {
    ScanBatch batch;
    OwnedTakeData owned;
    std::optional<std::string> copied;
    {
        arrow::StringBuilder builder;
        ASSERT_TRUE(builder.Append("ignored").ok());
        ASSERT_TRUE(builder.Append("a").ok());
        ASSERT_TRUE(builder.AppendNull().ok());
        ASSERT_TRUE(builder.Append("ccc").ok());
        ASSERT_TRUE(builder.Append("dddd").ok());
        auto accessor =
            std::make_shared<TestColumnAccessor>(builder.Finish().ValueOrDie());
        StorageColumn column(FieldMeta(FieldName("s"),
                                       FieldId(101),
                                       DataType::VARCHAR,
                                       16,
                                       true,
                                       std::nullopt),
                             {nullptr, "101", 4, false, accessor});
        auto cursor = column.Scan(
            nullptr, ScanOptions::ForData(2, TargetType::StringView));
        ASSERT_TRUE(cursor->Next(2, ScanReadMode::DataAndValidity, &batch));
        const int64_t rows[]{3, 1, 0, 3};
        auto take = column.Take(
            nullptr, {OffsetView::From(rows, 4), TargetType::StringView});
        EXPECT_EQ(take->Get<std::string_view>(0).value.value(), "dddd");
        EXPECT_FALSE(take->IsValid(1));
        TakeBatch views;
        ASSERT_TRUE(take->NextBatch(&views));
        EXPECT_EQ(views.values.data_as<std::string_view>()[2], "a");
        owned = take->GetOwn();
        const ColumnInterface& logical = column;
        ColumnGetter<std::string_view> getter(nullptr, logical);
        const auto first = getter.Get(0);
        EXPECT_FALSE(getter.Get(1).has_value());
        EXPECT_EQ(getter.Get(3), "dddd");
        EXPECT_EQ(first, "a");
        ColumnGetter<std::string_view> transient(
            nullptr, logical, GetterPinPolicy::Transient);
        EXPECT_THROW(transient.Get(0), SegcoreError);
        copied = transient.GetOwn(2);
        EXPECT_EQ(accessor->taken, (std::vector<int64_t>{2}));
        EXPECT_FALSE(transient.GetOwn(1).has_value());
    }
    ASSERT_TRUE(batch.owner);
    EXPECT_EQ(batch.values.data_as<std::string_view>()[0], "ccc");
    EXPECT_EQ(owned.values.data_as<std::string_view>()[3], "dddd");
    EXPECT_EQ(copied, "ccc");
}

TEST(StorageColumnTest, PhysicalFieldsStayOnChunkStorage) {
    EXPECT_FALSE(StorageColumn::Supports(FieldMeta(FieldName("v"),
                                                   FieldId(101),
                                                   DataType::VECTOR_INT8,
                                                   2,
                                                   std::nullopt,
                                                   true,
                                                   std::nullopt)));
    EXPECT_FALSE(StorageColumn::Supports(FieldMeta(FieldName("a"),
                                                   FieldId(102),
                                                   DataType::ARRAY,
                                                   DataType::INT64,
                                                   true,
                                                   false,
                                                   std::nullopt)));
}

TEST(StorageColumnTest, PropagatesStorageStatusAndCancellation) {
    arrow::BooleanBuilder builder;
    for (const bool value : {false, true, false, true, false}) {
        ASSERT_TRUE(builder.Append(value).ok());
    }
    auto accessor =
        std::make_shared<TestColumnAccessor>(builder.Finish().ValueOrDie());
    StorageColumn column(
        FieldMeta(
            FieldName("b"), FieldId(101), DataType::BOOL, false, std::nullopt),
        {nullptr, "101", 4, false, accessor});
    auto cursor =
        column.Scan(nullptr, ScanOptions::ForData(0, TargetType::Bool));
    ScanBatch batch;
    const auto check = [&](arrow::Status status, ErrorCode code) {
        accessor->status = std::move(status);
        try {
            cursor->Next(2, ScanReadMode::DataAndValidity, &batch);
            FAIL() << "Expected a propagated storage failure";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), code);
        }
        EXPECT_EQ(cursor->Position(), 0);
    };
    check(milvus_storage::MakeExtendError(
              milvus_storage::ExtendStatusCode::StorageTransientThrottling,
              "throttled"),
          ErrorCode::StorageTransientError);
    check(arrow::Status::Cancelled("canceled"), ErrorCode::FollyCancel);
    accessor->status = arrow::Status::OK();
    ASSERT_TRUE(cursor->Next(2, ScanReadMode::DataAndValidity, &batch));
    EXPECT_TRUE(batch.values.data_as<bool>()[0]);
    EXPECT_FALSE(batch.values.data_as<bool>()[1]);
    const int64_t offsets[]{3, 2};
    auto result =
        column.Take(nullptr, {OffsetView::From(offsets, 2), TargetType::Bool});
    EXPECT_EQ(result->Get<bool>(0).value, false);
    EXPECT_EQ(result->Get<bool>(1).value, true);
}

}  // namespace milvus::storage_column_test
