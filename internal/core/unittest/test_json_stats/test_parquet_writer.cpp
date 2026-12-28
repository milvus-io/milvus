#include <arrow/type.h>
#include <gtest/gtest.h>
#include <filesystem>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/protobuf_utils.h"
#include "gtest/gtest.h"
#include "index/json_stats/parquet_writer.h"
#include "index/json_stats/utils.h"
#include "segcore/default_fs.h"
#include "test_utils/Constants.h"

namespace milvus::index {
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
    EXPECT_EQ(context.builders_map.size(), column_map_.size());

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

    EXPECT_EQ(context.builders_map.size(), 3);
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
    writer.Init(std::move(context));

    writer.AppendValue(JsonKey("/int", JSONType::INT64).ToColumnName(), "42");
    writer.AppendSharedRow(nullptr, 0);
    writer.AddCurrentRow();

    auto status = writer.Close();
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_TRUE(writer.Close().ok());
    EXPECT_FALSE(writer.GetPathsToSize().empty());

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
