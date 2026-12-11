#include <arrow/builder.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "bitset/bitset.h"
#include "common/FieldData.h"
#include "common/FieldMeta.h"
#include "common/Tracer.h"
#include "common/TracerBase.h"
#include "common/Types.h"
#include "gtest/gtest.h"
#include "index/Meta.h"
#include "index/ScalarIndexSort.h"
#include "milvus-storage/filesystem/fs.h"
#include "pb/common.pb.h"
#include "storage/ChunkManager.h"
#include "storage/FileManager.h"
#include "storage/ThreadPools.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "test_utils/Constants.h"
#include "test_utils/TmpPath.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::index;

static storage::FileManagerContext
CreateScalarSortTestFileManagerContext() {
    storage::StorageConfig storage_config;
    storage_config.storage_type = "local";
    storage_config.root_path = TestLocalPath;
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = storage::InitArrowFileSystem(storage_config);
    storage::FieldDataMeta field_meta{1, 2, 3, 101};
    field_meta.field_schema.set_data_type(proto::schema::DataType::Int64);
    storage::IndexMeta index_meta{3, 101, 1000, 10000};
    storage::FileManagerContext ctx(field_meta, index_meta, chunk_manager, fs);
    return ctx;
}

void
test_stlsort_for_range(
    const std::vector<int64_t>& data,
    DataType data_type,
    bool enable_mmap,
    std::function<TargetBitmap(
        const std::shared_ptr<ScalarIndexSort<int64_t>>&)> exec_expr,
    const std::vector<bool>& expected_result) {
    size_t nb = data.size();
    std::vector<std::string> index_files;
    {
        Config config;

        auto index = std::make_shared<index::ScalarIndexSort<int64_t>>(
            CreateScalarSortTestFileManagerContext());
        index->Build(nb, data.data());

        auto create_index_result = index->UploadUnified({});
        index_files = create_index_result->GetIndexFiles();
    }
    {
        Config config;
        config[milvus::index::ENABLE_MMAP] = enable_mmap;
        config[milvus::LOAD_PRIORITY] =
            milvus::proto::common::LoadPriority::HIGH;
        config["index_files"] = index_files;

        auto index = std::make_shared<index::ScalarIndexSort<int64_t>>(
            CreateScalarSortTestFileManagerContext());
        index->LoadUnified(config);

        auto cnt = index->Count();
        ASSERT_EQ(cnt, nb);
        auto bitset = exec_expr(index);
        for (size_t i = 0; i < nb; i++) {
            ASSERT_EQ(bitset[i], expected_result[i]);
        }
    }
}
TEST(StlSortIndexTest, TestRange) {
    std::vector<int64_t> data = {10, 2, 6, 5, 9, 3, 7, 8, 4, 1};
    {
        std::vector<bool> expected_result = {
            false, false, true, true, false, true, true, false, true, false};
        auto exec_expr =
            [](const std::shared_ptr<ScalarIndexSort<int64_t>>& index) {
                return index->Range(3, true, 7, true);
            };

        test_stlsort_for_range(
            data, DataType::INT64, false, exec_expr, expected_result);

        test_stlsort_for_range(
            data, DataType::INT64, true, exec_expr, expected_result);
    }

    {
        std::vector<bool> expected_result(data.size(), false);
        auto exec_expr =
            [](const std::shared_ptr<ScalarIndexSort<int64_t>>& index) {
                return index->Range(10, false, 70, true);
            };

        test_stlsort_for_range(
            data, DataType::INT64, false, exec_expr, expected_result);

        test_stlsort_for_range(
            data, DataType::INT64, true, exec_expr, expected_result);
    }
}

TEST(StlSortIndexTest, TestIn) {
    std::vector<int64_t> data = {10, 2, 6, 5, 9, 3, 7, 8, 4, 1};
    std::vector<bool> expected_result = {
        false, false, false, true, false, true, true, false, false, false};

    std::vector<int64_t> values = {3, 5, 7};

    auto exec_expr =
        [&values](const std::shared_ptr<ScalarIndexSort<int64_t>>& index) {
            return index->In(values.size(), values.data());
        };
    test_stlsort_for_range(
        data, DataType::INT64, false, exec_expr, expected_result);

    test_stlsort_for_range(
        data, DataType::INT64, true, exec_expr, expected_result);
}

TEST(StlSortIndexTest, MmapByteSizeCountsValidBitsetOnce) {
    constexpr size_t kAlignment = 32;
    constexpr uint64_t kMmapIndexPadding = 1;
    const std::vector<int64_t> data = {
        10, 2, 6, 5, 9, 3, 7, 8, 4, 1, 11, 12, 13};

    std::vector<std::string> index_files;
    {
        auto index = std::make_shared<index::ScalarIndexSort<int64_t>>(
            CreateScalarSortTestFileManagerContext());
        index->Build(data.size(), data.data());

        auto create_index_result = index->UploadUnified({});
        index_files = create_index_result->GetIndexFiles();
    }

    auto index = std::make_shared<index::ScalarIndexSort<int64_t>>(
        CreateScalarSortTestFileManagerContext());
    Config config;
    config[milvus::index::ENABLE_MMAP] = true;
    config[milvus::LOAD_PRIORITY] = milvus::proto::common::LoadPriority::HIGH;
    config["index_files"] = index_files;
    index->LoadUnified(config);

    auto index_data_bytes = data.size() * sizeof(IndexStructure<int64_t>);
    auto aligned_data_bytes =
        ((index_data_bytes + kAlignment - 1) / kAlignment) * kAlignment;
    TargetBitmap valid_bitset(data.size(), true);
    auto expected_byte_size = aligned_data_bytes + kMmapIndexPadding +
                              data.size() * sizeof(int32_t) +
                              valid_bitset.size_in_bytes();

    ASSERT_EQ(index->ByteSize(), static_cast<int64_t>(expected_byte_size));
}

// V2 compat test removed: kScalarIndexUseV3 flag deleted,
// Upload()/Load() now always route to V3 paths.

TEST(StlSortIndexTest, NestedElementNullableNativeListRoundTripAndAllNull) {
    storage::StorageConfig storage_config;
    storage_config.storage_type = "local";
    storage_config.root_path = TestLocalPath;
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = storage::InitArrowFileSystem(storage_config);

    int64_t build_id = 9100;
    for (const bool all_null : {false, true}) {
        for (const bool enable_mmap : {false, true}) {
            SCOPED_TRACE(
                fmt::format("all_null={} mmap={}", all_null, enable_mmap));
            proto::schema::FieldSchema schema;
            schema.set_fieldid(101);
            schema.set_name("items[scores]");
            schema.set_data_type(proto::schema::DataType::Array);
            schema.set_element_type(proto::schema::DataType::Int64);
            schema.set_nullable(true);
            schema.set_element_nullable(true);
            const auto meta = FieldMeta::ParseFrom(schema);

            auto child = std::make_shared<arrow::Int64Builder>();
            arrow::ListBuilder list(
                arrow::default_memory_pool(), child, GetArrowDataType(meta));
            ASSERT_TRUE(list.Append().ok());
            if (all_null) {
                ASSERT_TRUE(child->AppendNull().ok());
                ASSERT_TRUE(child->AppendNull().ok());
                ASSERT_TRUE(child->AppendNull().ok());
            } else {
                ASSERT_TRUE(child->Append(10).ok());
                ASSERT_TRUE(child->AppendNull().ok());
                ASSERT_TRUE(child->Append(20).ok());
            }
            ASSERT_TRUE(list.AppendNull().ok());
            std::shared_ptr<arrow::Array> arr;
            ASSERT_TRUE(list.Finish(&arr).ok());
            auto fd = storage::CreateFieldData(DataType::ARRAY,
                                               DataType::NONE,
                                               true,
                                               1,
                                               0,
                                               meta.get_array_type_schema());
            fd->FillFieldData(arr);

            storage::FieldDataMeta fm_meta{1, 2, 3, 101, schema};
            storage::IndexMeta idx_meta{3, 101, build_id, 1};
            storage::FileManagerContext ctx(
                fm_meta, idx_meta, chunk_manager, fs);
            auto idx =
                std::make_shared<index::ScalarIndexSort<int64_t>>(ctx, true);
            idx->BuildWithFieldData({fd});
            auto files = idx->UploadUnified({})->GetIndexFiles();

            ctx.set_for_loading_index(true);
            auto loaded =
                std::make_shared<index::ScalarIndexSort<int64_t>>(ctx, true);
            Config cfg;
            cfg["index_files"] = files;
            cfg[milvus::LOAD_PRIORITY] =
                milvus::proto::common::LoadPriority::HIGH;
            cfg[ENABLE_MMAP] = enable_mmap;
            loaded->LoadUnified(cfg);

            EXPECT_TRUE(loaded->IsNestedIndex());
            EXPECT_EQ(loaded->Count(), 3);
            const auto is_null = loaded->IsNull();
            const int64_t k10 = 10;
            const auto eq = loaded->In(1, &k10);
            const auto neq = loaded->NotIn(1, &k10);
            const auto gt = loaded->Range(15, OpType::GreaterThan);
            for (size_t i = 0; i < 3; ++i) {
                EXPECT_EQ(bool(is_null[i]), all_null || i == 1) << i;
                EXPECT_EQ(bool(eq[i]), !all_null && i == 0) << i;
                EXPECT_EQ(bool(neq[i]), !all_null && i == 2) << i;
                EXPECT_EQ(bool(gt[i]), !all_null && i == 2) << i;
            }
            ++build_id;
        }
    }
}
