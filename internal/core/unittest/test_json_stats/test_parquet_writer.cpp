#include <arrow/type.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <filesystem>
#include <map>
#include <memory>
#include <new>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/protobuf_utils.h"
#include "gtest/gtest.h"
#include "segcore/json_stats/parquet_writer.h"
#include "segcore/json_stats/utils.h"
#include "segcore/default_fs.h"
#include "storage/StatusToErrorCode.h"
#include "test_utils/Constants.h"

namespace milvus::index {
namespace {

class MockMemoryPool : public arrow::ProxyMemoryPool {
 public:
    MockMemoryPool() : arrow::ProxyMemoryPool(arrow::default_memory_pool()) {
    }

    using arrow::ProxyMemoryPool::Allocate;
    MOCK_METHOD(arrow::Status,
                Allocate,
                (int64_t, int64_t, uint8_t**),
                (override));
};

}  // namespace

TEST(JsonStatsArrowBuilderTest, PreservesBadAlloc) {
    MockMemoryPool pool;
    auto builder = std::make_shared<arrow::StringBuilder>(&pool);
    EXPECT_CALL(pool, Allocate).WillOnce(testing::Throw(std::bad_alloc{}));

    EXPECT_THROW(AppendJsonStatsValueToBuilder("value", builder),
                 std::bad_alloc);
}

TEST(JsonStatsArrowBuilderTest, PreservesTypedError) {
    MockMemoryPool pool;
    auto builder = std::make_shared<arrow::StringBuilder>(&pool);
    EXPECT_CALL(pool, Allocate)
        .WillOnce(testing::Throw(
            SegcoreError(MemAllocateFailed, "injected allocation failure")));

    try {
        AppendJsonStatsValueToBuilder("value", builder);
        FAIL() << "expected an allocation failure";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), MemAllocateFailed);
        EXPECT_STREQ(error.what(), "injected allocation failure");
    }
}

TEST(JsonStatsArrowBuilderTest, PreservesArrowOutOfMemory) {
    MockMemoryPool pool;
    auto builder = std::make_shared<arrow::StringBuilder>(&pool);
    EXPECT_CALL(pool, Allocate)
        .WillOnce(testing::Return(
            arrow::Status::OutOfMemory("injected allocation failure")));

    auto status = AppendJsonStatsValueToBuilder("value", builder);
    EXPECT_TRUE(status.IsOutOfMemory());
    EXPECT_EQ(storage::ArrowStatusToErrorCode(status), MemAllocateFailed);
}

TEST(JsonStatsArrowBuilderTest, PreservesUnsupportedType) {
    auto builder = std::make_shared<arrow::Date32Builder>();
    try {
        AppendJsonStatsValueToBuilder("1", builder);
        FAIL() << "expected an unsupported type error";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), Unsupported);
    }
}

class ParquetWriterFactoryTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        // Setup test column map
        column_map_ = {
            {JsonKey("int_key", JSONType::INT64), JsonKeyLayoutType::DYNAMIC},
            {JsonKey("string_key", JSONType::STRING),
             JsonKeyLayoutType::DYNAMIC},
            {JsonKey("double_key", JSONType::DOUBLE), JsonKeyLayoutType::TYPED},
            {JsonKey("bool_key", JSONType::BOOL), JsonKeyLayoutType::TYPED},
            {JsonKey("shared_key", JSONType::STRING),
             JsonKeyLayoutType::SHARED}};

        path_prefix_ = "test_prefix";
    }

    std::map<JsonKey, JsonKeyLayoutType> column_map_;
    std::string path_prefix_;
};

TEST_F(ParquetWriterFactoryTest, ColumnGroupingStrategyFactoryTest) {
    // Test creating default strategy
    auto default_strategy = ColumnGroupingStrategyFactory::CreateStrategy(
        ColumnGroupingStrategyType::DEFAULT);
    EXPECT_NE(default_strategy, nullptr);

    // Test creating with invalid type
    EXPECT_THROW(ColumnGroupingStrategyFactory::CreateStrategy(
                     static_cast<ColumnGroupingStrategyType>(999)),
                 std::runtime_error);
}

TEST_F(ParquetWriterFactoryTest, CreateContextBasicTest) {
    // Test creating context with basic column map
    auto context =
        ParquetWriterFactory::CreateContext(column_map_, path_prefix_);

    // Verify schema
    EXPECT_NE(context.schema, nullptr);
    EXPECT_EQ(context.schema->num_fields(), column_map_.size());

    // Verify builders
    EXPECT_FALSE(context.builders.empty());
    EXPECT_FALSE(context.builders_map.empty());
    EXPECT_EQ(context.builders.size(), column_map_.size());
    EXPECT_EQ(context.builders_map.size(), column_map_.size() - 1);

    // Verify metadata
    EXPECT_TRUE(context.kv_metadata.empty());

    // Verify column groups
    EXPECT_FALSE(context.column_groups.empty());

    // Verify file paths
    EXPECT_FALSE(context.file_paths.empty());
    EXPECT_EQ(context.file_paths.size(), context.column_groups.size());
}

TEST_F(ParquetWriterFactoryTest, CreateContextWithSharedFields) {
    // Test creating context with shared fields
    std::map<JsonKey, JsonKeyLayoutType> shared_map = {
        {JsonKey("shared_key1", JSONType::STRING), JsonKeyLayoutType::SHARED},
        {JsonKey("shared_key2", JSONType::STRING), JsonKeyLayoutType::SHARED},
        {JsonKey("normal_key", JSONType::INT64), JsonKeyLayoutType::TYPED}};

    auto context =
        ParquetWriterFactory::CreateContext(shared_map, path_prefix_);

    // Verify schema includes shared fields
    EXPECT_NE(context.schema, nullptr);
    EXPECT_EQ(context.schema->num_fields(), 2);

    EXPECT_EQ(context.builders_map.size(), 1);
}

TEST_F(ParquetWriterFactoryTest, CreateContextWithColumnGroups) {
    // Test creating context and verify column grouping
    auto context =
        ParquetWriterFactory::CreateContext(column_map_, path_prefix_);

    // Verify column groups are created
    EXPECT_FALSE(context.column_groups.empty());

    // Verify each column is assigned to a group
    std::set<int> group_ids;
    for (const auto& group : context.column_groups) {
        for (const auto& col_idx : group) {
            group_ids.insert(col_idx);
        }
    }

    // All columns should be assigned to a group
    EXPECT_EQ(group_ids.size(), column_map_.size());
}

TEST_F(ParquetWriterFactoryTest, CloseReturnsStatusAndIsIdempotent) {
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    auto path_prefix =
        std::filesystem::path(TestLocalPath) / "json_stats_writer_close";
    std::filesystem::remove_all(path_prefix);
    ASSERT_TRUE(std::filesystem::create_directories(path_prefix));

    std::map<JsonKey, JsonKeyLayoutType> column_map = {
        {JsonKey("/int", JSONType::INT64), JsonKeyLayoutType::TYPED},
        {JsonKey("/shared", JSONType::STRING), JsonKeyLayoutType::SHARED},
    };

    milvus_storage::StorageConfig storage_config;
    JsonStatsParquetWriter writer(fs, storage_config, 16 * 1024 * 1024, 1024);
    auto context =
        ParquetWriterFactory::CreateContext(column_map, path_prefix.string());
    context.column_groups = {{0}, {1}};
    context.file_paths.push_back(
        CreateColumnGroupParquetPath(path_prefix.string(), 1, 0));
    const auto paths = context.file_paths;
    writer.Init(std::move(context));

    writer.AppendValue(JsonKey("/int", JSONType::INT64).ToColumnName(), "42");
    writer.AppendSharedRow(nullptr, 0);
    writer.AddCurrentRow();

    auto status = writer.Close();
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_TRUE(writer.Close().ok());
    const auto& sizes = writer.GetPathsToSize();
    ASSERT_EQ(paths.size(), sizes.size());
    for (const auto& path : paths) {
        EXPECT_EQ(std::filesystem::file_size(path), sizes.at(path));
    }

    std::filesystem::remove_all(path_prefix);
}

TEST_F(ParquetWriterFactoryTest,
       AppendRecordBatchDoesNotRematerializeIntoWriterBuilders) {
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    auto path_prefix = std::filesystem::path(TestLocalPath) /
                       "json_stats_writer_direct_record_batch";
    std::filesystem::remove_all(path_prefix);
    ASSERT_TRUE(std::filesystem::create_directories(path_prefix));

    std::map<JsonKey, JsonKeyLayoutType> column_map = {
        {JsonKey("/int", JSONType::INT64), JsonKeyLayoutType::TYPED},
        {JsonKey("/shared", JSONType::STRING), JsonKeyLayoutType::SHARED},
    };
    auto context =
        ParquetWriterFactory::CreateContext(column_map, path_prefix.string());
    auto schema = context.schema;
    auto writer_builders = context.builders;

    milvus_storage::StorageConfig storage_config;
    JsonStatsParquetWriter writer(fs, storage_config, 16 * 1024 * 1024, 1024);
    writer.Init(std::move(context));

    writer.AppendValue(JsonKey("/int", JSONType::INT64).ToColumnName(), "5");
    writer.AppendSharedRow(nullptr, 0);
    writer.AddCurrentRow();
    for (const auto& builder : writer_builders) {
        ASSERT_EQ(builder->length(), 1);
    }

    auto input_builders = CreateArrowBuilders(column_map).first;
    auto int_builder =
        std::static_pointer_cast<arrow::Int64Builder>(input_builders.front());
    auto shared_builder =
        std::static_pointer_cast<arrow::BinaryBuilder>(input_builders.back());
    for (int64_t value : {int64_t{10}, int64_t{20}, int64_t{30}}) {
        ASSERT_TRUE(int_builder->Append(value).ok());
        ASSERT_TRUE(shared_builder->AppendNull().ok());
    }

    std::vector<std::shared_ptr<arrow::Array>> arrays;
    arrays.reserve(input_builders.size());
    for (auto& builder : input_builders) {
        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder->Finish(&array).ok());
        arrays.push_back(std::move(array));
    }
    auto batch = arrow::RecordBatch::Make(schema, 3, std::move(arrays));

    auto status = writer.AppendRecordBatch(batch);
    ASSERT_TRUE(status.ok()) << status.ToString();
    for (const auto& builder : writer_builders) {
        EXPECT_EQ(builder->length(), 0);
    }
    const auto memory_size = writer.GetTotalSize();
    EXPECT_GT(memory_size, 0);
    EXPECT_TRUE(writer.GetPathsToSize().empty());

    status = writer.Close();
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(memory_size, writer.GetTotalSize());
    ASSERT_EQ(writer.GetPathsToSize().size(), 1);
    const auto& [path, size] = *writer.GetPathsToSize().begin();
    EXPECT_EQ(std::filesystem::file_size(path), size);
    std::filesystem::remove_all(path_prefix);
}

TEST_F(ParquetWriterFactoryTest, ByteLimitClosesBatchesBetweenRows) {
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    auto path_prefix =
        std::filesystem::path(TestLocalPath) / "json_stats_writer_byte_limit";
    std::filesystem::remove_all(path_prefix);
    ASSERT_TRUE(std::filesystem::create_directories(path_prefix));

    const JsonKey key("/str", JSONType::STRING);
    std::map<JsonKey, JsonKeyLayoutType> column_map = {
        {key, JsonKeyLayoutType::TYPED},
        {JsonKey("/shared", JSONType::STRING), JsonKeyLayoutType::SHARED},
    };
    milvus_storage::StorageConfig storage_config;
    JsonStatsParquetWriter writer(fs,
                                  storage_config,
                                  16 * 1024 * 1024,
                                  /*batch_size=*/1024,
                                  parquet::default_writer_properties(),
                                  /*max_batch_bytes=*/16);
    writer.Init(
        ParquetWriterFactory::CreateContext(column_map, path_prefix.string()));

    // Each row adds 10 string bytes and a null shared value, so the byte
    // limit closes a batch after every second row.
    for (size_t row = 0; row < 5; ++row) {
        writer.AppendValue(key.ToColumnName(), "0123456789");
        writer.AppendSharedRow(nullptr, 0);
        EXPECT_EQ(writer.AddCurrentRow(), row + 1);
    }
    EXPECT_EQ(writer.WrittenBatchCount(), 2);
    auto status = writer.Close();
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(writer.WrittenBatchCount(), 3);

    std::filesystem::remove_all(path_prefix);
}

}  // namespace milvus::index

namespace milvus::index {
TEST(JsonStatsArrowBuilderTest, EmptyStringIsDistinctFromNull) {
    auto builder = std::make_shared<arrow::StringBuilder>();
    ASSERT_TRUE(AppendJsonStatsValueToBuilder("", builder).ok());
    ASSERT_TRUE(AppendJsonStatsValueToBuilder("", builder, true).ok());
    ASSERT_TRUE(AppendJsonStatsValueToBuilder("x", builder).ok());
    std::shared_ptr<arrow::Array> result;
    ASSERT_TRUE(builder->Finish(&result).ok());
    auto strings = std::static_pointer_cast<arrow::StringArray>(result);
    ASSERT_EQ(strings->length(), 3);
    EXPECT_TRUE(strings->IsValid(0));
    EXPECT_EQ(strings->GetString(0), "");
    EXPECT_TRUE(strings->IsNull(1));
    EXPECT_EQ(strings->GetString(2), "x");
}
}  // namespace milvus::index
