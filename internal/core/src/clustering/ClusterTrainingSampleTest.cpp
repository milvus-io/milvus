// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <cmath>
#include <cstring>
#include <filesystem>
#include <map>
#include <random>
#include <string>
#include <vector>

#include <arrow/api.h>
#include <gtest/gtest.h>
#include <parquet/arrow/writer.h>

#include "clustering/TrainingSample.h"
#include "common/EasyAssert.h"
#include "common/Schema.h"
#include "milvus-storage/common/constants.h"
#include "storage/loon_ffi/util.h"
#include "test_utils/ManifestTestUtil.h"
#include "test_utils/storage_test_utils.h"

namespace milvus::clustering {

TEST(ClusterAnalyzeTest,
     FrozenTrainingAppliesMinOfTrainSizeLimitAndRatioAndSamplesProportionally) {
    EXPECT_EQ(TrainingSampleRows(25), 3);
    EXPECT_EQ(TrainingSampleRows(10'000'000), 1'000'000);
    EXPECT_EQ(TrainingSampleRows(3, 0.10), 1);
    EXPECT_EQ(TrainingSampleRows(10'000'000, 0.01), 100'000);
    // 100 GiB raw (200M rows * 512 B) -> 10% = 10 GiB capped by 4096 MiB (4 GiB = 8,388,608 rows, 4% effective ratio).
    constexpr int64_t kFourGiB = 4096LL * 1024LL * 1024LL;
    EXPECT_EQ(TrainingSampleRows(209'715'200, 0.10, kFourGiB, 512), 8'388'608);
    // 20 GiB raw (40M rows * 512 B) -> 10% = 2 GiB (< 4 GiB) -> uncapped 10% (4,194,304 rows).
    EXPECT_EQ(TrainingSampleRows(41'943'040, 0.10, kFourGiB, 512), 4'194'304);
    try {
        TrainingSampleRows(0);
        FAIL() << "trained with zero frozen rows";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), DataFormatBroken);
    }

    // Verify proportional sampling across heterogeneous segments [100, 300, 600] (total=1000) at 4% (40 rows -> [4, 12, 24]).
    storage::FieldDataMeta fmeta{1, 2, 0, 101};
    storage::IndexMeta imeta{0, 101, 1, 1};
    storage::FileManagerContext dummy_ctx(fmeta, imeta, nullptr, nullptr);
    std::vector<TrainingSegment> segs = {
        {10, 100, {}, ""},
        {20, 300, {}, ""},
        {30, 600, {}, ""},
    };
    std::map<int64_t, int64_t> sampled_per_seg;
    std::vector<float> dest(40 * 4, 0.0f);
    std::mt19937_64 rng(12345);
    auto stats = ReadTrainingBlocks(
        dummy_ctx,
        101,
        DataType::VECTOR_FLOAT,
        4,
        /*nullable=*/false,
        segs,
        /*sample_rows=*/40,
        rng,
        reinterpret_cast<uint8_t*>(dest.data()),
        [] {},
        [&](int64_t seg_id, const TrainingBatchVisitor& consume) {
            int64_t n = seg_id == 10 ? 100 : (seg_id == 20 ? 300 : 600);
            std::vector<float> raw(static_cast<size_t>(n * 4),
                                   static_cast<float>(seg_id));
            consume(n, [&](int64_t r) -> const uint8_t* {
                return reinterpret_cast<const uint8_t*>(raw.data() + r * 4);
            });
        });
    EXPECT_EQ(stats.valid_rows_sampled, 40);
    for (int64_t i = 0; i < 40; ++i) {
        sampled_per_seg[static_cast<int64_t>(
            dest[static_cast<size_t>(i * 4)])]++;
    }
    EXPECT_EQ(sampled_per_seg[10], 4);
    EXPECT_EQ(sampled_per_seg[20], 12);
    EXPECT_EQ(sampled_per_seg[30], 24);
}

TEST(ClusterAnalyzeTest,
     ReadTrainingBlocksSupportsNullableBinaryVectorsV2AndV3) {
    const std::string root = (std::filesystem::temp_directory_path() /
                              "cluster_training_sample_v2v3")
                                 .string();
    std::error_code ec;
    std::filesystem::remove_all(root, ec);
    std::filesystem::create_directories(root);

    constexpr int64_t field_id = 101;
    constexpr int dim = 4;
    const size_t row_bytes = static_cast<size_t>(dim) * sizeof(float);

    auto storage_config = gen_local_storage_config(root);
    auto cm = storage::CreateChunkManager(storage_config);
    auto fs = storage::InitArrowFileSystem(storage_config);
    storage::FieldDataMeta field_meta{1, 2, 0, field_id};
    storage::IndexMeta index_meta{0, field_id, 10, 1};
    storage::FileManagerContext ctx(field_meta, index_meta, cm, fs);
    ctx.set_loon_ffi_properties(MakeInternalProperties(storage_config));

    auto write_v2_binary_parquet =
        [&](const std::string& path,
            const std::vector<std::vector<uint8_t>>& payloads,
            const std::vector<bool>& valid) {
            std::filesystem::create_directories(
                std::filesystem::path(path).parent_path());
            arrow::BinaryBuilder builder;
            for (size_t i = 0; i < valid.size(); ++i) {
                if (!valid[i]) {
                    ASSERT_TRUE(builder.AppendNull().ok());
                } else {
                    ASSERT_TRUE(
                        builder
                            .Append(payloads[i].data(),
                                    static_cast<int32_t>(payloads[i].size()))
                            .ok());
                }
            }
            auto arr = builder.Finish().ValueOrDie();
            auto meta =
                arrow::key_value_metadata({milvus_storage::ARROW_FIELD_ID_KEY},
                                          {std::to_string(field_id)});
            auto schema = arrow::schema(
                {arrow::field("vec", arrow::binary(), true, meta)});
            auto table = arrow::Table::Make(schema, {arr});
            auto sink = fs->OpenOutputStream(path).ValueOrDie();
            ASSERT_TRUE(parquet::arrow::WriteTable(
                            *table,
                            arrow::default_memory_pool(),
                            sink,
                            4,
                            parquet::default_writer_properties(),
                            parquet::ArrowWriterProperties::Builder()
                                .store_schema()
                                ->build())
                            .ok());
            ASSERT_TRUE(sink->Close().ok());
        };

    auto make_vec_bytes = [&](float v0, float v1, float v2, float v3) {
        std::vector<float> f = {v0, v1, v2, v3};
        std::vector<uint8_t> b(row_bytes);
        std::memcpy(b.data(), f.data(), row_bytes);
        return b;
    };

    // 1. V2 packed Parquet with mixed NULL and non-NULL rows + all-valid BinaryArray file.
    const std::string v2_file1 = root + "/insert_log/1/2/2001/0/1";
    write_v2_binary_parquet(v2_file1,
                            {{},
                             make_vec_bytes(1.0f, 2.0f, 3.0f, 4.0f),
                             {},
                             make_vec_bytes(5.0f, 6.0f, 7.0f, 8.0f)},
                            {false, true, false, true});
    const std::string v2_file2 = root + "/insert_log/1/2/2001/0/2";
    write_v2_binary_parquet(v2_file2,
                            {make_vec_bytes(9.0f, 10.0f, 11.0f, 12.0f),
                             make_vec_bytes(13.0f, 14.0f, 15.0f, 16.0f)},
                            {true, true});

    std::vector<float> out_v2(6 * dim, 0.0f);
    std::mt19937_64 rng_v2(42);
    TrainingSegment seg_v2{2001, 6, {v2_file1, v2_file2}, ""};
    auto stats_v2 =
        ReadTrainingBlocks(ctx,
                           field_id,
                           DataType::VECTOR_FLOAT,
                           dim,
                           /*nullable=*/true,
                           {seg_v2},
                           /*sample_rows=*/6,
                           rng_v2,
                           reinterpret_cast<uint8_t*>(out_v2.data()),
                           [] {});
    EXPECT_EQ(stats_v2.rows_read, 6);
    EXPECT_EQ(stats_v2.valid_rows_sampled, 4);

    // 2. Corrupt V2 BinaryArray with wrong byte width on a valid row must fail with DataFormatBroken.
    const std::string bad_v2_file = root + "/insert_log/1/2/2002/0/1";
    write_v2_binary_parquet(
        bad_v2_file,
        {std::vector<uint8_t>{1, 2, 3}},  // 3 bytes != 16 bytes
        {true});
    std::vector<float> out_bad(dim, 0.0f);
    std::mt19937_64 rng_bad(7);
    TrainingSegment seg_bad{2002, 1, {bad_v2_file}, ""};
    try {
        ReadTrainingBlocks(ctx,
                           field_id,
                           DataType::VECTOR_FLOAT,
                           dim,
                           /*nullable=*/true,
                           {seg_bad},
                           /*sample_rows=*/1,
                           rng_bad,
                           reinterpret_cast<uint8_t*>(out_bad.data()),
                           [] {});
        FAIL() << "expected DataFormatBroken on wrong nullable BinaryArray "
                  "byte width";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), DataFormatBroken);
    }

    // 3. V3 Manifest with nullable dense vector (stored as Arrow BinaryArray).
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto vec_fid = schema->AddDebugField("vec",
                                         DataType::VECTOR_FLOAT,
                                         dim,
                                         knowhere::metric::L2,
                                         /*nullable=*/true);
    schema->set_primary_field_id(pk_fid);

    auto loon_schema = schema->ConvertToLoonArrowSchema();
    arrow::Int64Builder pk_builder;
    arrow::BinaryBuilder vec_builder;
    for (int64_t r = 0; r < 6; ++r) {
        ASSERT_TRUE(pk_builder.Append(r).ok());
        if (r % 2 == 0) {
            ASSERT_TRUE(vec_builder.AppendNull().ok());
        } else {
            auto bytes =
                make_vec_bytes(static_cast<float>(r), 1.0f, 2.0f, 3.0f);
            ASSERT_TRUE(
                vec_builder
                    .Append(bytes.data(), static_cast<int32_t>(bytes.size()))
                    .ok());
        }
    }
    auto batch = arrow::RecordBatch::Make(
        loon_schema,
        6,
        {pk_builder.Finish().ValueOrDie(), vec_builder.Finish().ValueOrDie()});
    const std::string v3_base = root + "/v3_nullable_seg";
    const int64_t ver = milvus::test::WriteRecordBatchesToV3(
        schema,
        v3_base,
        {batch},
        milvus::test::GenerateColumnGroupPattern(schema));
    const std::string manifest_json = "{\"base_path\":\"" + v3_base +
                                      "\",\"ver\":" + std::to_string(ver) + "}";

    storage::FieldDataMeta v3_fmeta{1, 2, 0, vec_fid.get()};
    storage::IndexMeta v3_imeta{0, vec_fid.get(), 11, 1};
    storage::FileManagerContext v3_ctx(v3_fmeta, v3_imeta, cm, fs);
    v3_ctx.set_loon_ffi_properties(MakeInternalProperties(storage_config));

    std::vector<float> out_v3(6 * dim, 0.0f);
    std::mt19937_64 rng_v3(99);
    TrainingSegment seg_v3{2003, 6, {}, manifest_json};
    auto stats_v3 =
        ReadTrainingBlocks(v3_ctx,
                           vec_fid.get(),
                           DataType::VECTOR_FLOAT,
                           dim,
                           /*nullable=*/true,
                           {seg_v3},
                           /*sample_rows=*/6,
                           rng_v3,
                           reinterpret_cast<uint8_t*>(out_v3.data()),
                           [] {});
    EXPECT_EQ(stats_v3.rows_read, 6);
    EXPECT_EQ(stats_v3.valid_rows_sampled, 3);

    std::filesystem::remove_all(root, ec);
}

}  // namespace milvus::clustering
