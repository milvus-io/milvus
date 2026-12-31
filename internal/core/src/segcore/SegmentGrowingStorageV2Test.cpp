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

#include <folly/CancellationToken.h>
#include <folly/Conv.h>
#include <folly/ScopeGuard.h>
#include <arrow/record_batch.h>
#include <arrow/util/key_value_metadata.h>
#include <gtest/gtest.h>
#include <algorithm>
#include <cstdint>
#include "arrow/table_builder.h"
#include "arrow/type_fwd.h"
#include "common/FieldDataInterface.h"
#include "common/OpContext.h"
#include "common/Schema.h"
#include "common/TracerBase.h"
#include "common/Types.h"
#include "gtest/gtest.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/packed/writer.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/Utils.h"
#include "segcore/memory_planner.h"
#include "test_utils/Constants.h"
#include "test_utils/DataGen.h"
#include "pb/schema.pb.h"
#include <iostream>
#include <memory>
#include <string>
#include <vector>

using namespace milvus;
using namespace milvus::segcore;

class TestGrowingStorageV2 : public ::testing::Test {
    void
    SetUp() override {
        fs_ = milvus_storage::ArrowFileSystemSingleton::GetInstance()
                  .GetArrowFileSystem();
        SetUpCommonData();
    }

    void
    SetUpCommonData() {
        record_batch_ = randomRecordBatch();
        table_ = arrow::Table::FromRecordBatches({record_batch_}).ValueOrDie();
        schema_ = table_->schema();
    }

    std::shared_ptr<arrow::RecordBatch>
    randomRecordBatch() {
        arrow::Int64Builder ts_builder;
        arrow::Int64Builder pk_builder;
        arrow::StringBuilder str_builder;

        ts_values = {rand() % 10000, rand() % 10000, rand() % 10000};
        pk_values = {rand() % 10000000, rand() % 10000000, rand() % 10000000};
        str_values = {
            random_string(10000), random_string(10000), random_string(10000)};

        ts_builder.AppendValues(ts_values).ok();
        pk_builder.AppendValues(pk_values).ok();
        str_builder.AppendValues(str_values).ok();

        std::shared_ptr<arrow::Array> ts_array;
        std::shared_ptr<arrow::Array> pk_array;
        std::shared_ptr<arrow::Array> str_array;

        ts_builder.Finish(&ts_array).ok();
        pk_builder.Finish(&pk_array).ok();
        str_builder.Finish(&str_array).ok();

        std::vector<std::shared_ptr<arrow::Array>> arrays = {
            ts_array, pk_array, str_array};
        auto schema = arrow::schema(
            {arrow::field("ts",
                          arrow::int64(),
                          true,
                          arrow::key_value_metadata(
                              {milvus_storage::ARROW_FIELD_ID_KEY}, {"100"})),
             arrow::field("pk",
                          arrow::int64(),
                          false,
                          arrow::key_value_metadata(
                              {milvus_storage::ARROW_FIELD_ID_KEY}, {"101"})),
             arrow::field("str",
                          arrow::utf8(),
                          true,
                          arrow::key_value_metadata(
                              {milvus_storage::ARROW_FIELD_ID_KEY}, {"102"}))});
        return arrow::RecordBatch::Make(schema, 3, arrays);
    }

    std::string
    random_string(size_t length) {
        auto randchar = []() -> char {
            const char charset[] =
                "0123456789"
                "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                "abcdefghijklmnopqrstuvwxyz";
            const size_t max_index = (sizeof(charset) - 1);
            return charset[rand() % max_index];
        };
        std::string str(length, 0);
        std::generate_n(str.begin(), length, randchar);
        return str;
    }

 protected:
    milvus_storage::ArrowFileSystemPtr fs_;
    std::shared_ptr<arrow::Schema> schema_;
    std::shared_ptr<arrow::RecordBatch> record_batch_;
    std::shared_ptr<arrow::Table> table_;
    std::string path_ = TestLocalPath;

    std::vector<int64_t> ts_values;
    std::vector<int64_t> pk_values;
    std::vector<std::basic_string<char>> str_values;
};

TEST_F(TestGrowingStorageV2, LoadFieldData) {
    int batch_size = 1000;

    auto paths = std::vector<std::string>{path_ + "/10000.parquet",
                                          path_ + "/10001.parquet"};
    auto column_groups = std::vector<std::vector<int>>{{2}, {0, 1}};
    auto writer_memory = 16 * 1024 * 1024;
    auto storage_config = milvus_storage::StorageConfig();
    auto result = milvus_storage::PackedRecordBatchWriter::Make(
        fs_,
        paths,
        schema_,
        storage_config,
        column_groups,
        writer_memory,
        ::parquet::default_writer_properties());
    EXPECT_TRUE(result.ok());
    auto writer = result.ValueOrDie();
    for (int i = 0; i < batch_size; ++i) {
        EXPECT_TRUE(writer->Write(record_batch_).ok());
    }
    EXPECT_TRUE(writer->Close().ok());

    auto schema = std::make_shared<milvus::Schema>();
    auto ts_fid = schema->AddDebugField("ts", milvus::DataType::INT64, true);
    auto pk_fid = schema->AddDebugField("pk", milvus::DataType::INT64, false);
    auto str_fid =
        schema->AddDebugField("str", milvus::DataType::VARCHAR, true);
    schema->set_primary_field_id(pk_fid);
    auto segment =
        milvus::segcore::CreateGrowingSegment(schema, milvus::empty_index_meta);
    LoadFieldDataInfo load_info;
    load_info.field_infos = {
        {0,
         FieldBinlogInfo{0,
                         3000,
                         std::vector<int64_t>{3000},
                         std::vector<int64_t>{3000},
                         false,
                         "",
                         std::vector<std::string>{paths[0]}}},
        {1,
         FieldBinlogInfo{1,
                         3000,
                         std::vector<int64_t>{3000},
                         std::vector<int64_t>{3000},
                         false,
                         "",
                         std::vector<std::string>{paths[1]}}},
    };
    load_info.storage_version = 2;
    segment->LoadFieldData(load_info);
}

// The log IDs of the string group always go down. Those of the other group
// change by the parameter, so either one group descends or both do.
class GrowingStorageV2OrderTest : public TestGrowingStorageV2,
                                  public ::testing::WithParamInterface<int> {};

INSTANTIATE_TEST_SUITE_P(LogIdStep,
                         GrowingStorageV2OrderTest,
                         ::testing::Values(2, -2));

TEST_P(GrowingStorageV2OrderTest, LoadMultipleFilesInBinlogOrder) {
    const auto directory = path_ + "/growing-binlog-order";
    ASSERT_TRUE(fs_->CreateDir(directory).ok());
    auto cleanup = folly::makeGuard([&] { (void)fs_->DeleteDir(directory); });
    LoadFieldDataInfo info;
    info.storage_version = 2;
    milvus_storage::StorageConfig config{};
    std::vector<std::vector<int>> groups = {{2}, {0, 1}};
    // The recorded order defines the rows, whatever the file names say.
    const int first = GetParam() > 0 ? 2 : 6;
    for (int row = 0; row < 3; ++row) {
        std::vector<std::string> paths{
            directory + "/" + std::to_string(5 - 2 * row),
            directory + "/" + std::to_string(first + GetParam() * row)};
        for (int group : {0, 1}) {
            auto& field = info.field_infos[group];
            field.field_id = group;
            field.row_count = record_batch_->num_rows();
            field.insert_files.push_back(paths[group]);
            field.entries_nums.push_back(1);
        }
        auto result = milvus_storage::PackedRecordBatchWriter::Make(
            fs_,
            paths,
            schema_,
            config,
            groups,
            16 * 1024 * 1024,
            ::parquet::default_writer_properties());
        ASSERT_TRUE(result.ok()) << result.status();
        auto writer = result.ValueOrDie();
        ASSERT_TRUE(writer->Write(record_batch_->Slice(row, 1)).ok());
        ASSERT_TRUE(writer->Close().ok());
    }

    auto schema = std::make_shared<Schema>();
    auto ts = schema->AddDebugField("ts", DataType::INT64, true);
    auto pk = schema->AddDebugField("pk", DataType::INT64, false);
    auto str = schema->AddDebugField("str", DataType::VARCHAR, true);
    schema->set_primary_field_id(pk);
    int64_t offsets[] = {0, 1, 2};
    auto check_rows = [&](SegmentInternalInterface& segment) {
        segment.LoadFieldData(info);
        ASSERT_EQ(segment.get_row_count(), 3);
        auto timestamps = segment.bulk_subscript(nullptr, ts, offsets, 3);
        auto keys = segment.bulk_subscript(nullptr, pk, offsets, 3);
        auto strings = segment.bulk_subscript(nullptr, str, offsets, 3);
        for (int row = 0; row < 3; ++row) {
            EXPECT_EQ(timestamps->scalars().long_data().data(row),
                      ts_values[row]);
            EXPECT_EQ(keys->scalars().long_data().data(row), pk_values[row]);
            EXPECT_EQ(strings->scalars().string_data().data(row),
                      str_values[row]);
        }
    };
    check_rows(*CreateGrowingSegment(schema, empty_index_meta));
    check_rows(*CreateSealedSegment(schema));

    // Old binlogs still contain the string field after it is dropped.
    auto reduced = std::make_shared<Schema>();
    reduced->AddDebugField("ts", DataType::INT64, true);
    auto reduced_pk = reduced->AddDebugField("pk", DataType::INT64, false);
    reduced->set_primary_field_id(reduced_pk);
    auto reloaded = CreateGrowingSegment(reduced, empty_index_meta);
    reloaded->LoadFieldData(info);
    ASSERT_EQ(reloaded->get_row_count(), 3);
    auto reloaded_keys =
        reloaded->bulk_subscript(nullptr, reduced_pk, offsets, 3);
    for (int row = 0; row < 3; ++row) {
        EXPECT_EQ(reloaded_keys->scalars().long_data().data(row),
                  pk_values[row]);
    }

    // A truncated binlog must not leave any rows visible.
    auto output =
        fs_->OpenOutputStream(info.field_infos.at(0).insert_files.front());
    ASSERT_TRUE(output.ok()) << output.status();
    ASSERT_TRUE(output.ValueOrDie()->Close().ok());
    auto failed = CreateGrowingSegment(schema, empty_index_meta);
    EXPECT_THROW(failed->LoadFieldData(info), SegcoreError);
    EXPECT_EQ(failed->get_row_count(), 0);
}

TEST_F(TestGrowingStorageV2, LoadWithStrategy) {
    int batch_size = 1000;

    auto paths = std::vector<std::string>{path_ + "/10000.parquet",
                                          path_ + "/10001.parquet"};
    auto column_groups = std::vector<std::vector<int>>{{2}, {0, 1}};
    auto writer_memory = 16 * 1024 * 1024;
    auto storage_config = milvus_storage::StorageConfig();
    auto result = milvus_storage::PackedRecordBatchWriter::Make(
        fs_,
        paths,
        schema_,
        storage_config,
        column_groups,
        writer_memory,
        ::parquet::default_writer_properties());
    EXPECT_TRUE(result.ok());
    auto writer = result.ValueOrDie();
    for (int i = 0; i < batch_size; ++i) {
        EXPECT_TRUE(writer->Write(record_batch_).ok());
    }
    EXPECT_TRUE(writer->Close().ok());

    auto channel = std::make_shared<milvus::ArrowReaderChannel>();
    int64_t memory_limit = 1024 * 1024 * 1024;  // 1GB
    uint64_t parallel_degree = 2;

    // read all row groups
    auto reader_result =
        milvus_storage::FileRowGroupReader::Make(fs_, paths[0]);
    AssertInfo(reader_result.ok(),
               "[StorageV2] Failed to create file row group reader: " +
                   reader_result.status().ToString());
    auto fr = reader_result.ValueOrDie();
    auto row_group_metadata = fr->file_metadata()->GetRowGroupMetadataVector();
    auto status = fr->Close();
    AssertInfo(
        status.ok(),
        "failed to close file reader when get row group metadata from file: " +
            paths[0] + " with error: " + status.ToString());
    std::vector<int64_t> row_groups(row_group_metadata.size());
    std::iota(row_groups.begin(), row_groups.end(), 0);
    std::vector<std::vector<int64_t>> row_group_lists = {row_groups};

    // Test MemoryBasedSplitStrategy
    {
        auto strategy =
            std::make_unique<MemoryBasedSplitStrategy>(row_group_metadata);
        milvus::segcore::LoadWithStrategy({paths[0]},
                                          channel,
                                          memory_limit,
                                          std::move(strategy),
                                          row_group_lists,
                                          fs_);

        // Verify each batch matches row group metadata
        std::shared_ptr<milvus::ArrowDataWrapper> wrapper;
        int64_t total_rows = 0;
        int64_t current_row_group = 0;

        while (channel->pop(wrapper)) {
            for (const auto& table_info : wrapper->arrow_tables) {
                // Verify batch size matches row group metadata
                EXPECT_EQ(table_info.table->num_rows(),
                          row_group_metadata.Get(current_row_group).row_num());
                total_rows += table_info.table->num_rows();
                current_row_group++;
            }
        }

        // Verify total rows match sum of all row groups
        int64_t expected_total_rows = 0;
        for (size_t i = 0; i < row_group_metadata.size(); ++i) {
            expected_total_rows += row_group_metadata.Get(i).row_num();
        }
        EXPECT_EQ(total_rows, expected_total_rows);
    }

    // Test ParallelDegreeSplitStrategy
    {
        channel = std::make_shared<milvus::ArrowReaderChannel>();
        auto strategy =
            std::make_unique<ParallelDegreeSplitStrategy>(parallel_degree);
        milvus::segcore::LoadWithStrategy({paths[0]},
                                          channel,
                                          memory_limit,
                                          std::move(strategy),
                                          row_group_lists,
                                          fs_);

        std::shared_ptr<milvus::ArrowDataWrapper> wrapper;
        int64_t total_rows = 0;

        while (channel->pop(wrapper)) {
            for (const auto& table_info : wrapper->arrow_tables) {
                // Verify batch size matches row group metadata
                EXPECT_EQ(table_info.table->num_rows(),
                          row_group_metadata.Get(table_info.row_group_index)
                              .row_num());
                total_rows += table_info.table->num_rows();
            }
        }

        // Verify total rows match sum of all row groups
        int64_t expected_total_rows = 0;
        for (size_t i = 0; i < row_group_metadata.size(); ++i) {
            expected_total_rows += row_group_metadata.Get(i).row_num();
        }
        EXPECT_EQ(total_rows, expected_total_rows);

        // Test with non-continuous row groups
        channel = std::make_shared<milvus::ArrowReaderChannel>();
        row_group_lists = {{0, 2}};  // Skip middle row group
        strategy =
            std::make_unique<ParallelDegreeSplitStrategy>(parallel_degree);
        milvus::segcore::LoadWithStrategy({paths[0]},
                                          channel,
                                          memory_limit,
                                          std::move(strategy),
                                          row_group_lists,
                                          fs_);

        total_rows = 0;
        std::vector<int64_t> selected_row_groups = {0, 2};

        while (channel->pop(wrapper)) {
            for (const auto& table_info : wrapper->arrow_tables) {
                // row_group_index is the actual row group ID (0 or 2), not an index
                // We need to find its position in selected_row_groups
                auto it = std::find(selected_row_groups.begin(),
                                    selected_row_groups.end(),
                                    table_info.row_group_index);
                ASSERT_NE(it, selected_row_groups.end())
                    << "Row group " << table_info.row_group_index
                    << " not found in selected_row_groups";
                EXPECT_EQ(table_info.table->num_rows(),
                          row_group_metadata.Get(table_info.row_group_index)
                              .row_num());
                total_rows += table_info.table->num_rows();
            }
        }

        // Verify total rows match sum of selected row groups
        expected_total_rows = 0;
        for (int64_t rg : selected_row_groups) {
            expected_total_rows += row_group_metadata.Get(rg).row_num();
        }
        EXPECT_EQ(total_rows, expected_total_rows);
    }
}

TEST_F(TestGrowingStorageV2, TestAllDataTypes) {
    auto schema = gen_all_data_types_schema();
    auto vec = schema->get_field_id(FieldName("embeddings"));

    std::map<std::string, std::string> index_params = {
        {"index_type", "IVF_FLAT"},
        {"metric_type", knowhere::metric::L2},
        {"nlist", "128"}};
    std::map<std::string, std::string> type_params = {{"dim", "128"}};
    FieldIndexMeta fieldIndexMeta(
        vec, std::move(index_params), std::move(type_params));
    auto config = SegcoreConfig::default_config();
    config.set_chunk_rows(1024);
    config.set_enable_interim_segment_index(true);
    std::map<FieldId, FieldIndexMeta> filedMap = {{vec, fieldIndexMeta}};
    IndexMetaPtr metaPtr =
        std::make_shared<CollectionIndexMeta>(100000, std::move(filedMap));
    auto segment_growing = CreateGrowingSegment(schema, metaPtr, 1, config);
    auto segment = dynamic_cast<SegmentGrowingImpl*>(segment_growing.get());

    int64_t per_batch = 1000;
    int64_t n_batch = 3;
    int64_t dim = 128;
    // Write data to storage v2
    auto paths = std::vector<std::string>{path_ + "/19530.parquet",
                                          path_ + "/19531.parquet"};
    auto column_groups = std::vector<std::vector<int>>{
        {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}, {15}};
    auto writer_memory = 16 * 1024 * 1024;
    auto storage_config = milvus_storage::StorageConfig();
    auto arrow_schema = schema->ConvertToArrowSchema();
    auto result = milvus_storage::PackedRecordBatchWriter::Make(
        fs_,
        paths,
        arrow_schema,
        storage_config,
        column_groups,
        writer_memory,
        ::parquet::default_writer_properties());
    EXPECT_TRUE(result.ok());
    auto writer = result.ValueOrDie();
    int64_t total_rows = 0;
    for (int64_t i = 0; i < n_batch; i++) {
        auto dataset = DataGen(schema, per_batch);
        auto record_batch =
            ConvertToArrowRecordBatch(dataset, dim, arrow_schema);
        total_rows += record_batch->num_rows();

        EXPECT_TRUE(writer->Write(record_batch).ok());
    }
    EXPECT_TRUE(writer->Close().ok());

    // Load data back from storage v2
    LoadFieldDataInfo load_info;
    load_info.field_infos = {
        {0,
         FieldBinlogInfo{0,
                         total_rows,
                         std::vector<int64_t>{total_rows},
                         std::vector<int64_t>{total_rows * 4},
                         false,
                         "",
                         std::vector<std::string>{paths[0]}}},
        {1,
         FieldBinlogInfo{1,
                         total_rows,
                         std::vector<int64_t>{total_rows},
                         std::vector<int64_t>{total_rows * 4},
                         false,
                         "",
                         std::vector<std::string>{paths[1]}}},
    };
    load_info.storage_version = 2;
    segment->LoadFieldData(load_info);
}

TEST_F(TestGrowingStorageV2, LoadPreCancelledSkipsStorageV1AndV2) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    schema->set_primary_field_id(pk);

    folly::CancellationSource cancel_source;
    cancel_source.requestCancellation();
    milvus::OpContext op_ctx(cancel_source.getToken());
    milvus::tracer::TraceContext trace_ctx;

    // StorageV2 via SegmentGrowingImpl::Load with non-existent binlogs:
    // cancellation must abort before opening any Parquet file or reserving rows.
    {
        auto segment = CreateGrowingSegment(schema, empty_index_meta, 101);
        milvus::proto::segcore::SegmentLoadInfo load_info;
        load_info.set_collectionid(1);
        load_info.set_partitionid(2);
        load_info.set_segmentid(101);
        load_info.set_storageversion(STORAGE_V2);
        load_info.set_num_of_rows(10);
        auto* field_binlog = load_info.add_binlog_paths();
        field_binlog->set_fieldid(0);
        auto* binlog = field_binlog->add_binlogs();
        binlog->set_entries_num(10);
        binlog->set_log_path(path_ + "/nonexistent_v2.parquet");
        segment->SetLoadInfo(load_info);

        try {
            segment->Load(trace_ctx, &op_ctx);
            FAIL() << "expected ErrorCode::FollyCancel for StorageV2";
        } catch (const SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), ErrorCode::FollyCancel);
        }
        EXPECT_EQ(segment->get_row_count(), 0);
    }

    // StorageV1 via SegmentGrowingImpl::LoadFieldData with non-existent binlogs:
    // cancellation must abort before PreInsert or touching remote chunk manager.
    {
        auto segment_growing =
            CreateGrowingSegment(schema, empty_index_meta, 102);
        auto* segment =
            dynamic_cast<SegmentGrowingImpl*>(segment_growing.get());
        ASSERT_NE(segment, nullptr);

        LoadFieldDataInfo load_info;
        load_info.storage_version = 0;
        load_info.field_infos = {
            {RowFieldID.get(),
             FieldBinlogInfo{RowFieldID.get(),
                             10,
                             {10},
                             {80},
                             false,
                             "",
                             {"/nonexistent_rowid"}}},
            {TimestampFieldID.get(),
             FieldBinlogInfo{TimestampFieldID.get(),
                             10,
                             {10},
                             {80},
                             false,
                             "",
                             {"/nonexistent_ts"}}},
            {pk.get(),
             FieldBinlogInfo{
                 pk.get(), 10, {10}, {80}, false, "", {"/nonexistent_pk"}}},
            {vec.get(),
             FieldBinlogInfo{
                 vec.get(), 10, {10}, {160}, false, "", {"/nonexistent_vec"}}},
        };

        try {
            segment->LoadFieldData(load_info, &op_ctx);
            FAIL() << "expected ErrorCode::FollyCancel for StorageV1";
        } catch (const SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), ErrorCode::FollyCancel);
        }
        EXPECT_EQ(segment->get_row_count(), 0);
    }
}