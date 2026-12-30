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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Copyright (C) 2019-2026 Zilliz. All rights reserved.

#include <gtest/gtest.h>
#include <map>

#include <arrow/api.h>
#include <arrow/io/memory.h>
#include <arrow/util/base64.h>
#include <parquet/arrow/writer.h>

#include "common/PrometheusClient.h"
#include "index/contracts/query/IVectorReader.h"
#include "index/vector/ClusterData.h"
#include "indexbuilder/ClusterStatsInput.h"
#include "indexbuilder/test_utils/SourceBuildTestUtils.h"
#include "knowhere/comp/index_param.h"
#include "query/SearchOnSealed.h"

namespace milvus::indexbuilder::test {
namespace {
double
LeafCounter(const std::string& family_name, const std::string& outcome) {
    for (const auto& family :
         milvus::monitor::getPrometheusClient().GetRegistry().Collect()) {
        if (family.name == family_name) {
            for (const auto& metric : family.metric) {
                for (const auto& label : metric.label) {
                    if (label.name == "outcome" && label.value == outcome) {
                        return metric.counter.value;
                    }
                }
            }
        }
    }
    return 0;
}

std::vector<uint8_t>
EncodeStatsParquetWithRawMeta(const std::vector<int32_t>& ids,
                              const std::string& format_ver,
                              const std::string& group_id_str,
                              const std::string& num_rows_str,
                              const std::string& summary_b64) {
    arrow::Int32Builder builder;
    if (!builder.AppendValues(ids).ok()) {
        throw std::runtime_error("failed building MCLV test column");
    }
    auto arr = builder.Finish().ValueOrDie();
    auto kv = arrow::key_value_metadata(
        {"cluster.mclv.format_version",
         "cluster.mclv.group_id",
         "cluster.mclv.num_rows",
         "cluster.mclv.summary"},
        {format_ver, group_id_str, num_rows_str, summary_b64});
    auto schema = arrow::schema(
        {arrow::field("cluster_local_id", arrow::int32(), false)});
    auto table = arrow::Table::Make(schema, {arr});
    auto sink = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto props = parquet::WriterProperties::Builder()
                     .compression(arrow::Compression::ZSTD)
                     ->enable_page_checksum()
                     ->build();
    auto writer = parquet::arrow::FileWriter::Open(
                      *schema, arrow::default_memory_pool(), sink, props)
                      .ValueOrDie();
    auto st = writer->AddKeyValueMetadata(kv);
    if (!st.ok()) {
        throw std::runtime_error(st.ToString());
    }
    st = writer->WriteTable(*table, std::max<int64_t>(1, ids.size()));
    if (!st.ok()) {
        throw std::runtime_error(st.ToString());
    }
    st = writer->Close();
    if (!st.ok()) {
        throw std::runtime_error(st.ToString());
    }
    auto buf = sink->Finish().ValueOrDie();
    return std::vector<uint8_t>(buf->data(), buf->data() + buf->size());
}

std::string
EncodeSummaryBase64(const std::vector<std::pair<int32_t, int32_t>>& pairs) {
    std::string raw_summary;
    raw_summary.resize(pairs.size() * 8);
    size_t idx = 0;
    for (const auto& [cid, cnt] : pairs) {
        const uint32_t u_cid = static_cast<uint32_t>(cid);
        const uint32_t u_cnt = static_cast<uint32_t>(cnt);
        for (int b = 0; b < 4; ++b) {
            raw_summary[idx * 8 + b] =
                static_cast<char>((u_cid >> (b * 8)) & 0xFF);
            raw_summary[idx * 8 + 4 + b] =
                static_cast<char>((u_cnt >> (b * 8)) & 0xFF);
        }
        ++idx;
    }
    return arrow::util::base64_encode(raw_summary);
}

std::vector<uint8_t>
EncodeStatsParquet(const std::vector<int32_t>& ids,
                   int64_t group_id = 9,
                   const std::string& format_ver = "1") {
    std::map<int32_t, int32_t> counts;
    for (auto id : ids) {
        counts[id]++;
    }
    std::vector<std::pair<int32_t, int32_t>> pairs(counts.begin(),
                                                   counts.end());
    return EncodeStatsParquetWithRawMeta(ids,
                                         format_ver,
                                         std::to_string(group_id),
                                         std::to_string(ids.size()),
                                         EncodeSummaryBase64(pairs));
}

TEST(ClusterStatsCodecTest, PreservesStableIdsFromParquetMCLV) {
    auto bytes = EncodeStatsParquet({901, 33, 901});
    knowhere::ClusterData result;
    AppendClusterStats(bytes, 3, result);
    EXPECT_EQ(result.cluster_ids, (std::vector<int32_t>{901, 33, 901}));
}

TEST(ClusterStatsCodecTest, RejectsCorruptAndInvalidRows) {
    const auto check_bad = [](const std::vector<uint8_t>& bytes, size_t rows) {
        knowhere::ClusterData result;
        EXPECT_ANY_THROW(AppendClusterStats(bytes, rows, result));
    };
    auto bytes = EncodeStatsParquet({10});
    check_bad(bytes, 0);
    check_bad(bytes, 2);
    auto corrupt = bytes;
    corrupt.back() ^= 1;
    check_bad(corrupt, 1);
    check_bad(EncodeStatsParquet({10}, 9, "2"), 1);
    check_bad(EncodeStatsParquet({10}, 0, "1"), 1);
    check_bad(EncodeStatsParquet({0}), 1);
    check_bad(EncodeStatsParquet({-1}), 1);
    check_bad(EncodeStatsParquet({std::numeric_limits<int32_t>::max()}), 1);
    {
        knowhere::ClusterData ok_group;
        EXPECT_NO_THROW(AppendClusterStats(bytes, 1, ok_group, 9));
        knowhere::ClusterData mismatch_group;
        EXPECT_ANY_THROW(AppendClusterStats(bytes, 1, mismatch_group, 7));
        knowhere::ClusterData negative_group;
        EXPECT_ANY_THROW(AppendClusterStats(bytes, 1, negative_group, -1));
    }
}

TEST(ClusterStatsCodecTest, RejectsWrongVectorRowDomain) {
    auto data = std::make_shared<knowhere::ClusterData>();
    data->cluster_ids = {101, 7};
    EXPECT_NO_THROW(index::ValidateClusterData<float>(data, 2, false, false));
    EXPECT_NO_THROW(index::ValidateClusterData<float16>(data, 2, false, false));
    EXPECT_NO_THROW(
        index::ValidateClusterData<bfloat16>(data, 2, false, false));
    EXPECT_ANY_THROW(index::ValidateClusterData<int8>(data, 2, false, false));
    EXPECT_ANY_THROW(index::ValidateClusterData<float>(data, 1, false, false));
    EXPECT_ANY_THROW(index::ValidateClusterData<float>(data, 2, true, false));
    EXPECT_ANY_THROW(index::ValidateClusterData<float>(data, 2, false, true));
}

class ClusterStatsBuildTest : public SourceBuildTest {};

class GlobalClusterPipelineTest : public SourceBuildTest {
 protected:
    template <typename T, DataType type>
    void
    Check(const std::string& metric,
          int32_t version =
              knowhere::Version::GetMaximumVersion().VersionNumber(),
          bool field_nullable = false) {
        constexpr int64_t rows = 128, dim = 16, count = 4;
        auto prepared = Prepare(type,
                                DataType::NONE,
                                field_nullable,
                                knowhere::IndexEnum::INDEX_HNSW,
                                rows,
                                dim,
                                {{knowhere::meta::METRIC_TYPE, metric},
                                 {knowhere::indexparam::HNSW_M, 16},
                                 {knowhere::indexparam::EFCONSTRUCTION, 96}},
                                3,
                                version);
        std::vector<T> values(rows * dim);
        for (int64_t r = 0; r < rows; ++r) {
            for (int64_t d = 0; d < dim; ++d) {
                values[r * dim + d] = T(std::sin(float(r * 37 + d * 13)) +
                                        float((r % 4) * (d % 3)));
            }
        }
        auto field =
            storage::CreateFieldData(type, DataType::NONE, field_nullable, dim);
        if (field_nullable) {
            std::vector<uint8_t> all_valid((rows + 7) / 8, 0xFF);
            field->FillFieldData(values.data(), all_valid.data(), rows, 0);
        } else {
            field->FillFieldData(values.data(), rows);
        }
        WriteInsert(prepared, field);
        auto& manager = *prepared.file_manager_context.chunkManagerPtr;
        std::vector<int32_t> stable_ids(rows);
        for (int64_t r = 0; r < rows; ++r) {
            stable_ids[r] = static_cast<int32_t>(1 + (r % count));
        }
        const auto stats_path = directory_->Path() + "/cluster/17.parquet";
        auto stats_bytes = EncodeStatsParquet(stable_ids);
        manager.Write(stats_path, stats_bytes.data(), stats_bytes.size());
        prepared.request.vector_cluster_log_files = {stats_path};
        const auto stats = Publish(prepared);
        auto owner = Open(prepared, stats);
        auto* reader = dynamic_cast<const index::IVectorReader*>(owner.get());
        ASSERT_NE(reader, nullptr);
        constexpr int64_t query_row = 7;
        std::vector<T> queries(3 * dim);
        for (int q = 0; q < 3; ++q) {
            std::copy_n(
                values.data() + query_row * dim, dim, queries.data() + q * dim);
        }
        FieldMeta field_meta(FieldName("values"),
                             FieldId(100),
                             type,
                             dim,
                             metric,
                             field_nullable,
                             std::nullopt);
        SearchInfo search;
        search.topk_ = 1;
        search.field_id_ = FieldId(100);
        search.metric_type_ = metric;
        search.search_params_ = {{"metric_type", metric}, {"ef", 128}};
        SearchResult ordinary;
        query::SearchOnSealedIndex(field_meta,
                                   *reader,
                                   search,
                                   queries.data(),
                                   nullptr,
                                   3,
                                   {},
                                   ordinary);
        auto hints = std::make_shared<ClusterSearchHints>();
        hints->field_id = 100;
        hints->expected_rows = rows;
        hints->original_nq = 3;
        hints->active_indices = {0, 1};
        hints->queries = {knowhere::SearchHint{{1, 2, 3, 4}}, std::nullopt};
        search.cluster_search_hints = hints;
        const auto batches = "internal_cluster_leaf_batches_total";
        const auto decisions = "internal_cluster_leaf_queries_total";
        const auto mixed = LeafCounter(batches, "mixed");
        const auto partial_rows = LeafCounter(decisions, "mixed_fallback");
        SearchResult result;
        query::SearchOnSealedIndex(field_meta,
                                   *reader,
                                   search,
                                   queries.data(),
                                   nullptr,
                                   3,
                                   {},
                                   result);
        ASSERT_EQ(ordinary.seg_offsets_.size(), 3);
        ASSERT_EQ(ordinary.distances_.size(), 3);
        ASSERT_EQ(result.seg_offsets_.size(), 3);
        ASSERT_EQ(result.distances_.size(), 3);
        EXPECT_EQ(result.seg_offsets_[0], ordinary.seg_offsets_[0]);
        EXPECT_FLOAT_EQ(result.distances_[0], ordinary.distances_[0]);
        EXPECT_EQ(result.seg_offsets_[1], ordinary.seg_offsets_[1]);
        if (metric != "IP") {
            EXPECT_EQ(result.seg_offsets_[0], query_row);
        }
        EXPECT_EQ(LeafCounter(batches, "mixed"), mixed + 1);
        EXPECT_EQ(LeafCounter(decisions, "mixed_fallback"), partial_rows + 1);
        EXPECT_EQ(result.seg_offsets_[2], -1);
        const float want_sentinel = PositivelyRelated(metric)
                                        ? -std::numeric_limits<float>::max()
                                        : std::numeric_limits<float>::max();
        EXPECT_FLOAT_EQ(result.distances_[2], want_sentinel);

        // Verify heterogeneous per-query (topk, search_budget) on clustered HNSW:
        // q0 requests topk=1 (search_budget=32), q1 requests topk=2 (search_budget=64), q2 is pruned empty.
        SearchInfo hetero_search = search;
        hetero_search.topk_ = 3;
        auto hetero_hints = std::make_shared<ClusterSearchHints>();
        hetero_hints->field_id = 100;
        hetero_hints->expected_rows = rows;
        hetero_hints->original_nq = 3;
        hetero_hints->active_indices = {0, 1};
        hetero_hints->queries = {knowhere::SearchHint{{1, 2, 3, 4}, 1, 32},
                                 knowhere::SearchHint{{1, 2, 3, 4}, 2, 64}};
        hetero_search.cluster_search_hints = hetero_hints;
        SearchResult hetero_res;
        query::SearchOnSealedIndex(field_meta,
                                   *reader,
                                   hetero_search,
                                   queries.data(),
                                   nullptr,
                                   3,
                                   {},
                                   hetero_res);
        // Segment unity_topK_ shrinks from 3 to max(1, 2) = 2!
        EXPECT_EQ(hetero_res.unity_topK_, 2);
        ASSERT_EQ(hetero_res.seg_offsets_.size(), 6U);
        EXPECT_GE(hetero_res.seg_offsets_[0], 0);
        // Engines that enforce per-query SearchHint.topk natively pad q0 slot [1]
        // with (-1, want_sentinel); engines that execute batch-wide effective_topk=2
        // return a valid second neighbor.
        if (hetero_res.seg_offsets_[1] == -1) {
            EXPECT_FLOAT_EQ(hetero_res.distances_[1], want_sentinel);
        } else {
            EXPECT_GE(hetero_res.seg_offsets_[1], 0);
            EXPECT_LT(hetero_res.seg_offsets_[1], rows);
        }
        EXPECT_GE(hetero_res.seg_offsets_[2], 0);
        EXPECT_GE(hetero_res.seg_offsets_[3], 0);
        EXPECT_EQ(hetero_res.seg_offsets_[4], -1);
        EXPECT_EQ(hetero_res.seg_offsets_[5], -1);
    }
};

TEST_F(GlobalClusterPipelineTest, FP32L2) {
    Check<float, DataType::VECTOR_FLOAT>("L2");
}
TEST_F(GlobalClusterPipelineTest,
       NullableSchemaZeroNullNormalGroupUsesClusterHints) {
    Check<float, DataType::VECTOR_FLOAT>(
        "L2",
        knowhere::Version::GetMaximumVersion().VersionNumber(),
        /*field_nullable=*/true);
}
TEST_F(GlobalClusterPipelineTest, LegacyHnswBuildAndSearchRemainOrdinary) {
    Check<float, DataType::VECTOR_FLOAT>("L2", 8);
}
TEST_F(GlobalClusterPipelineTest, InnerProductUsesClusterHints) {
    Check<float, DataType::VECTOR_FLOAT>("IP");
}
TEST_F(GlobalClusterPipelineTest, FP32Cosine) {
    Check<float, DataType::VECTOR_FLOAT>("COSINE");
}
TEST_F(GlobalClusterPipelineTest, FP16L2) {
    Check<float16, DataType::VECTOR_FLOAT16>("L2");
}
TEST_F(GlobalClusterPipelineTest, BF16Cosine) {
    Check<bfloat16, DataType::VECTOR_BFLOAT16>("COSINE");
}

TEST_F(ClusterStatsBuildTest,
       ReadSingleParquetMCLVAndRejectMultiFileOrCorruptInput) {
    // 1. ANN index build (HNSW) reads MCLV and rejects corrupt sidecars.
    const auto max_version =
        knowhere::Version::GetMaximumVersion().VersionNumber();
    auto hnsw_prepared = Prepare(DataType::VECTOR_FLOAT,
                                 DataType::NONE,
                                 false,
                                 knowhere::IndexEnum::INDEX_HNSW,
                                 3,
                                 2,
                                 {{knowhere::meta::METRIC_TYPE, "L2"},
                                  {knowhere::indexparam::HNSW_M, 16},
                                  {knowhere::indexparam::EFCONSTRUCTION, 96}},
                                 3,
                                 max_version);
    auto& manager = *hnsw_prepared.file_manager_context.chunkManagerPtr;
    const auto a = directory_->Path() + "/stats/20.parquet";
    const auto b = directory_->Path() + "/stats/1.parquet";
    auto bytes_a = EncodeStatsParquet({901, 33, 901});
    auto bytes_b = EncodeStatsParquet({901});
    manager.Write(a, bytes_a.data(), bytes_a.size());
    manager.Write(b, bytes_b.data(), bytes_b.size());
    auto loaded = ReadClusterStats(manager, {a}, 3);
    EXPECT_EQ(loaded->cluster_ids, (std::vector<int32_t>{901, 33, 901}));
    // Multi-file MCLV is rejected under the v3 single-file contract.
    EXPECT_ANY_THROW(ReadClusterStats(manager, {a, b}, 4));
    EXPECT_ANY_THROW(ReadClusterStats(manager, {b}, 3));
    hnsw_prepared.request.vector_cluster_log_files = {a};
    auto vectors = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, false, 2);
    const float values[] = {1, 0, 0, 1, 2, 0};
    vectors->FillFieldData(values, 3);
    WriteInsert(hnsw_prepared, vectors);
    EXPECT_FALSE(Publish(hnsw_prepared).Files().empty());
    auto valid_bytes_a = bytes_a;
    bytes_a.back() ^= 1;
    manager.Write(a, bytes_a.data(), bytes_a.size());
    EXPECT_ANY_THROW(ReadClusterStats(manager, {a}, 3));
    EXPECT_ANY_THROW(Publish(hnsw_prepared));

    // 2. Exact KNN index build (FLAT) also receives ClusterData cleanly and ignores it during build.
    manager.Write(a, valid_bytes_a.data(), valid_bytes_a.size());
    auto flat_prepared =
        Prepare(DataType::VECTOR_FLOAT,
                DataType::NONE,
                false,
                knowhere::IndexEnum::INDEX_FAISS_IDMAP,
                3,
                2,
                {{knowhere::meta::METRIC_TYPE, "L2"}},
                3,
                knowhere::Version::GetMaximumVersion().VersionNumber());
    flat_prepared.request.vector_cluster_log_files = {a};
    WriteInsert(flat_prepared, vectors);
    EXPECT_FALSE(Publish(flat_prepared).Files().empty());
}

class ShortReadChunkManager final : public storage::ChunkManager {
 public:
    explicit ShortReadChunkManager(storage::ChunkManagerPtr inner)
        : inner_(std::move(inner)) {
    }
    bool
    Exist(const std::string& path) override {
        return inner_->Exist(path);
    }
    uint64_t
    Size(const std::string& path) override {
        return inner_->Size(path);
    }
    uint64_t
    Read(const std::string&, void*, uint64_t size) override {
        return size > 0 ? size - 1 : 0;
    }
    uint64_t
    Read(const std::string&, uint64_t, void*, uint64_t size) override {
        return size > 0 ? size - 1 : 0;
    }
    void
    Write(const std::string& path, void* data, uint64_t size) override {
        inner_->Write(path, data, size);
    }
    void
    Write(const std::string& path,
          uint64_t offset,
          void* data,
          uint64_t size) override {
        inner_->Write(path, offset, data, size);
    }
    std::vector<std::string>
    ListWithPrefix(const std::string& path) override {
        return inner_->ListWithPrefix(path);
    }
    void
    Remove(const std::string& path) override {
        inner_->Remove(path);
    }
    std::string
    GetName() const override {
        return inner_->GetName();
    }
    std::string
    GetRootPath() const override {
        return inner_->GetRootPath();
    }
    std::string
    GetBucketName() const override {
        return inner_->GetBucketName();
    }

 private:
    storage::ChunkManagerPtr inner_;
};

TEST_F(ClusterStatsBuildTest,
       RejectsSummaryHistogramMismatchTrailingIntGarbageAndShortRead) {
    const auto expect_broken = [](const std::vector<uint8_t>& bytes,
                                  size_t rows) {
        knowhere::ClusterData result;
        try {
            AppendClusterStats(bytes, rows, result);
            FAIL() << "expected DataFormatBroken";
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), DataFormatBroken);
        }
    };

    // Footer summary claims {1: 3} while physical column holds {2, 2, 2}.
    expect_broken(EncodeStatsParquetWithRawMeta(
                      {2, 2, 2}, "1", "9", "3", EncodeSummaryBase64({{1, 3}})),
                  3);

    // Footer summary swaps bucket counts ({1: 2, 2: 1} vs physical {1, 2, 2}).
    expect_broken(
        EncodeStatsParquetWithRawMeta(
            {1, 2, 2}, "1", "9", "3", EncodeSummaryBase64({{1, 2}, {2, 1}})),
        3);

    // Non-ascending cluster IDs in footer summary.
    expect_broken(
        EncodeStatsParquetWithRawMeta(
            {1, 2, 2}, "1", "9", "3", EncodeSummaryBase64({{2, 2}, {1, 1}})),
        3);

    // Malformed Base64 summary.
    expect_broken(
        EncodeStatsParquetWithRawMeta({1, 2}, "1", "9", "2", "not!valid!b64"),
        2);

    // Trailing non-digits in group_id / num_rows must not pass std::stoll.
    const auto valid_summary = EncodeSummaryBase64({{1, 2}});
    expect_broken(EncodeStatsParquetWithRawMeta(
                      {1, 1}, "1", "9trailing", "2", valid_summary),
                  2);
    expect_broken(EncodeStatsParquetWithRawMeta(
                      {1, 1}, "1", "9", "2trailing", valid_summary),
                  2);

    // Corrupting a Zstd-compressed data-page payload byte (after 4-byte PAR1 magic, well before footer)
    // must fail Parquet page decoding / summary verification with DataFormatBroken.
    auto crc_corrupt = EncodeStatsParquet({11, 22, 11, 33});
    ASSERT_GT(crc_corrupt.size(), 64U);
    crc_corrupt[24] ^= 0x5A;
    expect_broken(crc_corrupt, 4);

    // Short remote read must throw retryable FileReadFailed instead of DataFormatBroken.
    auto prepared =
        Prepare(DataType::VECTOR_FLOAT,
                DataType::NONE,
                false,
                knowhere::IndexEnum::INDEX_FAISS_IDMAP,
                2,
                2,
                {{knowhere::meta::METRIC_TYPE, "L2"}},
                3,
                knowhere::Version::GetMaximumVersion().VersionNumber());
    const auto path = directory_->Path() + "/stats/short_read.parquet";
    auto valid_bytes = EncodeStatsParquet({1, 2});
    prepared.file_manager_context.chunkManagerPtr->Write(
        path, valid_bytes.data(), valid_bytes.size());
    ShortReadChunkManager short_cm(
        prepared.file_manager_context.chunkManagerPtr);
    try {
        (void)ReadClusterStats(short_cm, {path}, 2);
        FAIL() << "expected FileReadFailed";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), FileReadFailed);
    }
}
}  // namespace
}  // namespace milvus::indexbuilder::test
