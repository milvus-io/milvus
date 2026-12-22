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

#include <boost/filesystem/operations.hpp>
#include <folly/FBVector.h>
#include <gtest/gtest.h>
#include <nlohmann/json_fwd.hpp>
#include <string.h>
#include <algorithm>
#include <array>
#include <cstdint>
#include <initializer_list>
#include <iostream>
#include <iterator>
#include <map>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "bitset/bitset.h"
#include "common/BitsetView.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/Tracer.h"
#include "common/VectorArray.h"
#include "common/TypeTraits.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "gtest/gtest.h"
#include "exec/operator/Utils.h"
#include "index/Index.h"
#include "index/IndexFactory.h"
#include "index/IndexInfo.h"
#include "index/IndexStats.h"
#include "index/Meta.h"
#include "index/VectorIndex.h"
#include "index/VectorIndexValidDataUtils.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/config.h"
#include "knowhere/dataset.h"
#include "knowhere/expected.h"
#include "knowhere/index/index_node.h"
#include "knowhere/object.h"
#include "knowhere/operands.h"
#include "knowhere/sparse_utils.h"
#include "knowhere/version.h"
#include "milvus-storage/filesystem/fs.h"
#include "nlohmann/json.hpp"
#include "pb/common.pb.h"
#include "pb/cgo_msg.pb.h"
#include "common/protobuf_utils_c.h"
#include "query/CachedSearchIterator.h"
#include "query/SearchBruteForce.h"
#include "query/SubSearchResult.h"
#include "query/helper.h"
#include "segcore/reduce/Reduce.h"
#include "storage/DiskFileManagerImpl.h"
#include "storage/FileManager.h"
#include "storage/InsertData.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/PayloadReader.h"
#include "storage/ThreadPools.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "test_utils/Constants.h"
#include "test_utils/DataGen.h"
#include "test_utils/indexbuilder_test_utils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::segcore;

namespace {
template <int DIM>
auto
generate_data(int N) {
    std::vector<float> raw_data;
    std::vector<uint64_t> timestamps;
    std::vector<int64_t> uids;
    std::default_random_engine er(42);
    std::uniform_real_distribution<> distribution(0.0, 1.0);
    std::default_random_engine ei(42);
    for (int i = 0; i < N; ++i) {
        uids.push_back(10 * N + i);
        timestamps.push_back(0);
        // append vec
        std::vector<float> vec(DIM);
        for (auto& x : vec) {
            x = distribution(er);
        }
        raw_data.insert(raw_data.end(), std::begin(vec), std::end(vec));
    }
    return std::make_tuple(raw_data, timestamps, uids);
}

std::vector<uint8_t>
MakeValidBitmap(int64_t num_rows, bool valid) {
    std::vector<uint8_t> valid_data((num_rows + 7) / 8, valid ? 0xFF : 0x00);
    if (valid && num_rows % 8 != 0) {
        valid_data.back() &= static_cast<uint8_t>((1 << (num_rows % 8)) - 1);
    }
    return valid_data;
}

std::string
WriteInsertBinlog(const milvus::FieldDataPtr& field_data,
                  const milvus::storage::FieldDataMeta& field_data_meta,
                  const milvus::storage::ChunkManagerPtr& chunk_manager,
                  int64_t log_id) {
    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);
    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);

    auto log_root =
        fmt::format("{}{}", TestRemotePath, field_data_meta.collection_id);
    boost::filesystem::remove_all(log_root);
    auto log_path = fmt::format("{}/{}/{}/{}/{}",
                                log_root,
                                field_data_meta.partition_id,
                                field_data_meta.segment_id,
                                field_data_meta.field_id,
                                log_id);
    chunk_manager->Write(
        log_path, serialized_bytes.data(), serialized_bytes.size());
    return log_path;
}

milvus::BinarySet
LegacyEmptyEmbListOffsets(int64_t dim) {
    constexpr uint64_t count = 1;
    constexpr size_t offset = 0;
    constexpr auto bytes = sizeof(dim) + sizeof(count) + sizeof(offset);
    std::shared_ptr<uint8_t[]> data(new uint8_t[bytes]);
    auto* ptr = data.get();
    std::memcpy(ptr, &dim, sizeof(dim));
    ptr += sizeof(dim);
    std::memcpy(ptr, &count, sizeof(count));
    ptr += sizeof(count);
    std::memcpy(ptr, &offset, sizeof(offset));
    milvus::BinarySet result;
    result.Append("empty_emb_list_offsets", data, bytes);
    return result;
}

void
ExpectEmptyEmbListOffsetCount(milvus::BinarySet binary_set, uint64_t expected) {
    milvus::Assemble(binary_set);
    const auto data = binary_set.GetByName("empty_emb_list_offsets");
    ASSERT_NE(data, nullptr);
    ASSERT_GE(data->size, sizeof(int64_t) + sizeof(uint64_t));
    uint64_t count = 0;
    std::memcpy(&count, data->data.get() + sizeof(int64_t), sizeof(count));
    EXPECT_EQ(count, expected);
    constexpr auto header = sizeof(int64_t) + sizeof(uint64_t);
    ASSERT_EQ(data->size, header + expected * sizeof(size_t));
    EXPECT_TRUE(std::all_of(data->data.get() + header,
                            data->data.get() + data->size,
                            [](uint8_t byte) { return byte == 0; }));
}

}  // namespace

SegcoreError
merge_into(int64_t queries,
           int64_t topk,
           float* distances,
           int64_t* uids,
           const float* new_distances,
           const int64_t* new_uids) {
    for (int64_t qn = 0; qn < queries; ++qn) {
        auto base = qn * topk;
        auto src2_dis = distances + base;
        auto src2_uids = uids + base;

        auto src1_dis = new_distances + base;
        auto src1_uids = new_uids + base;

        std::vector<float> buf_dis(topk);
        std::vector<int64_t> buf_uids(topk);

        auto it1 = 0;
        auto it2 = 0;

        for (auto buf = 0; buf < topk; ++buf) {
            if (src1_dis[it1] <= src2_dis[it2]) {
                buf_dis[buf] = src1_dis[it1];
                buf_uids[buf] = src1_uids[it1];
                ++it1;
            } else {
                buf_dis[buf] = src2_dis[it2];
                buf_uids[buf] = src2_uids[it2];
                ++it2;
            }
        }
        std::copy_n(buf_dis.data(), topk, src2_dis);
        std::copy_n(buf_uids.data(), topk, src2_uids);
    }
    return SegcoreError::success();
}

/*
TEST(Indexing, SmartBruteForce) {
    int64_t N = 1000;
    auto [raw_data, timestamps, uids] = generate_data<DIM>(N);

    constexpr int64_t queries = 3;
    auto total_count = queries * K;

    auto raw = (const float*)raw_data.data();
    EXPECT_NE(raw, nullptr);

    auto query_data = raw;

    std::vector<int64_t> final_uids(total_count, -1);
    std::vector<float> final_dis(total_count, std::numeric_limits<float>::max());

    for (int beg = 0; beg < N; beg += TestChunkSize) {
        std::vector<int64_t> buf_uids(total_count, -1);
        std::vector<float> buf_dis(total_count, std::numeric_limits<float>::max());
        faiss::float_maxheap_array_t buf = {queries, K, buf_uids.data(), buf_dis.data()};
        auto end = beg + TestChunkSize;
        if (end > N) {
            end = N;
        }
        auto nsize = end - beg;
        auto src_data = raw + beg * DIM;

        faiss::knn_L2sqr(query_data, src_data, DIM, queries, nsize, &buf, nullptr);
        for (auto& x : buf_uids) {
            x = uids[x + beg];
        }
        merge_into(queries, K, final_dis.data(), final_uids.data(), buf_dis.data(), buf_uids.data());
    }

    for (int qn = 0; qn < queries; ++qn) {
        for (int kn = 0; kn < K; ++kn) {
            auto index = qn * K + kn;
            std::cout << final_uids[index] << "->" << final_dis[index] << std::endl;
        }
        std::cout << std::endl;
    }
}
*/
TEST(Indexing, BinaryBruteForce) {
    int64_t N = 100000;
    int64_t num_queries = 10;
    int64_t topk = 5;
    int64_t round_decimal = 3;
    int64_t dim = 8192;
    Config search_params_ = {};
    auto metric_type = knowhere::metric::JACCARD;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugField(
        "vecbin", DataType::VECTOR_BINARY, dim, metric_type);
    schema->AddDebugField("age", DataType::INT64);
    auto dataset = DataGen(schema, N, 10);
    auto bin_vec = dataset.get_col<uint8_t>(vec_fid);
    auto query_data = 1024 * dim / 8 + bin_vec.data();
    query::dataset::SearchDataset search_dataset{
        metric_type,  //
        num_queries,  //
        topk,         //
        round_decimal,
        dim,        //
        query_data  //
    };

    SearchInfo search_info;
    auto index_info = std::map<std::string, std::string>{};
    search_info.topk_ = topk;
    search_info.round_decimal_ = round_decimal;
    search_info.metric_type_ = metric_type;
    auto base_dataset = query::dataset::RawDataset{
        int64_t(0), dim, N, (const void*)bin_vec.data()};
    auto sub_result = query::BruteForceSearch(search_dataset,
                                              base_dataset,
                                              search_info,
                                              index_info,
                                              nullptr,
                                              DataType::VECTOR_BINARY,
                                              DataType::NONE,
                                              nullptr);

    SearchResult sr;
    sr.total_nq_ = num_queries;
    sr.unity_topK_ = topk;
    sr.seg_offsets_ = std::move(sub_result.mutable_offsets());
    sr.distances_ = std::move(sub_result.mutable_distances());

    auto json = SearchResultToJson(sr);
    std::cout << json.dump(2);
#ifdef __linux__
    auto ref = nlohmann::json::parse(R"(
[
  [
    [ "1024->0.000000", "48942->0.642000", "18494->0.644000", "68225->0.644000", "93557->0.644000" ],
    [ "1025->0.000000", "73557->0.641000", "53086->0.643000", "9737->0.643000", "62855->0.644000" ],
    [ "1026->0.000000", "62904->0.644000", "46758->0.644000", "57969->0.645000", "98113->0.646000" ],
    [ "1027->0.000000", "92446->0.638000", "96034->0.640000", "92129->0.644000", "45887->0.644000" ],
    [ "1028->0.000000", "22992->0.643000", "73903->0.644000", "19969->0.645000", "65178->0.645000" ],
    [ "1029->0.000000", "19776->0.641000", "15166->0.642000", "85470->0.642000", "16730->0.643000" ],
    [ "1030->0.000000", "55939->0.640000", "84253->0.643000", "31958->0.644000", "11667->0.646000" ],
    [ "1031->0.000000", "89536->0.637000", "61622->0.638000", "9275->0.639000", "91403->0.640000" ],
    [ "1032->0.000000", "69504->0.642000", "23414->0.644000", "48770->0.645000", "23231->0.645000" ],
    [ "1033->0.000000", "33540->0.636000", "25310->0.640000", "18576->0.640000", "73729->0.642000" ]
  ]
]
)");
#else  // for mac
    auto ref = nlohmann::json::parse(R"(
[
  [
    [ "1024->0.000000", "59169->0.645000", "98548->0.646000", "3356->0.646000", "90373->0.647000" ],
    [ "1025->0.000000", "61245->0.638000", "95271->0.639000", "31087->0.639000", "31549->0.640000" ],
    [ "1026->0.000000", "65225->0.648000", "35750->0.648000", "14971->0.649000", "75385->0.649000" ],
    [ "1027->0.000000", "70158->0.640000", "27076->0.640000", "3407->0.641000", "59527->0.641000" ],
    [ "1028->0.000000", "45757->0.645000", "3356->0.645000", "77230->0.646000", "28690->0.647000" ],
    [ "1029->0.000000", "13291->0.642000", "24960->0.643000", "83770->0.643000", "88244->0.643000" ],
    [ "1030->0.000000", "96807->0.641000", "39920->0.643000", "62943->0.644000", "12603->0.644000" ],
    [ "1031->0.000000", "65769->0.648000", "60493->0.648000", "48738->0.648000", "4353->0.648000" ],
    [ "1032->0.000000", "57827->0.637000", "8213->0.638000", "22221->0.639000", "23328->0.640000" ],
    [ "1033->0.000000", "676->0.645000", "91430->0.646000", "85353->0.646000", "6014->0.646000" ]
  ]
]
)");
#endif
    auto json_str = json.dump(2);
    auto ref_str = ref.dump(2);
    ASSERT_EQ(json_str, ref_str);
}

TEST(Indexing, Naive) {
    constexpr int N = 10000;
    constexpr int TOPK = 10;

    auto [raw_data, timestamps, uids] = generate_data<DIM>(N);
    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.field_type = DataType::VECTOR_FLOAT;
    create_index_info.metric_type = knowhere::metric::L2;
    create_index_info.index_type = knowhere::IndexEnum::INDEX_FAISS_IVFPQ;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    auto index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, milvus::storage::FileManagerContext());

    auto build_conf = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::meta::DIM, std::to_string(DIM)},
        {knowhere::indexparam::NLIST, "100"},
        {knowhere::indexparam::M, "4"},
        {knowhere::indexparam::NBITS, "8"},
    };

    auto search_conf = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::indexparam::NPROBE, 4},
    };

    std::vector<knowhere::DataSetPtr> datasets;
    std::vector<std::vector<float>> ftrashs;
    auto raw = raw_data.data();
    for (int beg = 0; beg < N; beg += TestChunkSize) {
        auto end = beg + TestChunkSize;
        if (end > N) {
            end = N;
        }
        std::vector<float> ft(raw + DIM * beg, raw + DIM * end);

        auto ds = knowhere::GenDataSet(end - beg, DIM, ft.data());
        datasets.push_back(ds);
        ftrashs.push_back(std::move(ft));
    }

    for (auto& ds : datasets) {
        index->BuildWithDataset(ds, build_conf);
    }

    auto bitmap = BitsetType(N, false);
    // exclude the first
    for (int i = 0; i < N / 2; ++i) {
        bitmap.set(i);
    }

    BitsetView view = bitmap;
    auto query_ds = knowhere::GenDataSet(1, DIM, raw_data.data());

    milvus::SearchInfo searchInfo;
    searchInfo.topk_ = TOPK;
    searchInfo.metric_type_ = knowhere::metric::L2;
    searchInfo.search_params_ = search_conf;
    auto vec_index = dynamic_cast<index::VectorIndex*>(index.get());
    SearchResult result;
    vec_index->Query(query_ds, searchInfo, view, nullptr, result);

    for (int i = 0; i < TOPK; ++i) {
        ASSERT_FALSE(result.seg_offsets_[i] < N / 2);
    }
}

using Param = std::pair<knowhere::IndexType, knowhere::MetricType>;

class IndexTest : public ::testing::TestWithParam<Param> {
 protected:
    void
    SetUp() override {
        storage_config_ = get_default_local_storage_config();
        fs_ = milvus::storage::InitArrowFileSystem(storage_config_);

        auto param = GetParam();
        index_type = param.first;
        metric_type = param.second;

        // try to reduce the test time,
        // but the large dataset is needed for the case below.
        auto test_name = std::string(
            testing::UnitTest::GetInstance()->current_test_info()->name());
        if (test_name == "Mmap" &&
            index_type == knowhere::IndexEnum::INDEX_HNSW) {
            NB = 270000;
        }
        build_conf = generate_build_conf(index_type, metric_type);
        load_conf = generate_load_conf(index_type, metric_type, NB);
        search_conf = generate_search_conf(index_type, metric_type);
        range_search_conf = generate_range_search_conf(index_type, metric_type);

        if (index_type == knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX ||
            index_type == knowhere::IndexEnum::INDEX_SPARSE_WAND) {
            is_sparse = true;
            vec_field_data_type = milvus::DataType::VECTOR_SPARSE_U32_F32;
        } else if (IsBinaryVectorMetricType(metric_type)) {
            is_binary = true;
            vec_field_data_type = milvus::DataType::VECTOR_BINARY;
        } else {
            vec_field_data_type = milvus::DataType::VECTOR_FLOAT;
        }

        auto dataset =
            is_binary
                ? GenFieldData(NB, metric_type, vec_field_data_type, BINARY_DIM)
                : GenFieldData(NB, metric_type, vec_field_data_type);
        if (is_binary) {
            // binary vector
            xb_bin_data = dataset.get_col<uint8_t>(milvus::FieldId(100));
            xb_dataset =
                knowhere::GenDataSet(NB, BINARY_DIM, xb_bin_data.data());
            xq_dataset = knowhere::GenDataSet(
                NQ, BINARY_DIM, xb_bin_data.data() + BINARY_DIM * query_offset);
        } else if (is_sparse) {
            // sparse vector
            xb_sparse_data = dataset.get_col<
                knowhere::sparse::SparseRow<milvus::SparseValueType>>(
                milvus::FieldId(100));
            xb_dataset =
                knowhere::GenDataSet(NB, kTestSparseDim, xb_sparse_data.data());
            xb_dataset->SetIsSparse(true);
            xq_dataset = knowhere::GenDataSet(
                NQ, kTestSparseDim, xb_sparse_data.data() + query_offset);
            xq_dataset->SetIsSparse(true);
        } else {
            // float vector
            xb_data = dataset.get_col<float>(milvus::FieldId(100));
            xb_dataset = knowhere::GenDataSet(NB, DIM, xb_data.data());
            xq_dataset = knowhere::GenDataSet(
                NQ, DIM, xb_data.data() + DIM * query_offset);
        }
    }

    void
    TearDown() override {
    }

 protected:
    std::string index_type, metric_type;
    bool is_binary = false;
    bool is_sparse = false;
    milvus::Config build_conf;
    milvus::Config load_conf;
    milvus::Config search_conf;
    milvus::Config range_search_conf;
    milvus::DataType vec_field_data_type;
    knowhere::DataSetPtr xb_dataset;
    FixedVector<float> xb_data;
    FixedVector<uint8_t> xb_bin_data;
    FixedVector<knowhere::sparse::SparseRow<milvus::SparseValueType>>
        xb_sparse_data;
    knowhere::DataSetPtr xq_dataset;
    int64_t query_offset = 100;
    int64_t NB = 3000;  // will be updated to 27000 for mmap+hnsw
    StorageConfig storage_config_;
    milvus_storage::ArrowFileSystemPtr fs_;
};

static const auto kIndexTestValues = ::testing::Values(
    std::pair(knowhere::IndexEnum::INDEX_FAISS_IDMAP, knowhere::metric::L2),
    std::pair(knowhere::IndexEnum::INDEX_FAISS_IVFPQ, knowhere::metric::L2),
    std::pair(knowhere::IndexEnum::INDEX_FAISS_IVFFLAT, knowhere::metric::L2),
    std::pair(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8, knowhere::metric::L2),
    std::pair(knowhere::IndexEnum::INDEX_FAISS_BIN_IVFFLAT,
              knowhere::metric::JACCARD),
    std::pair(knowhere::IndexEnum::INDEX_FAISS_BIN_IDMAP,
              knowhere::metric::JACCARD),
    std::pair(knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX,
              knowhere::metric::IP),
    std::pair(knowhere::IndexEnum::INDEX_SPARSE_WAND, knowhere::metric::IP),
#ifdef BUILD_DISK_ANN
    std::pair(knowhere::IndexEnum::INDEX_DISKANN, knowhere::metric::L2),
#endif
    std::pair(knowhere::IndexEnum::INDEX_HNSW, knowhere::metric::L2));

INSTANTIATE_TEST_SUITE_P(IndexTypeParameters, IndexTest, kIndexTestValues);

TEST(Indexing, Iterator) {
    constexpr int N = 10240;
    constexpr int TOPK = 100;
    constexpr int dim = 4;

    auto [raw_data, timestamps, uids] = generate_data<dim>(N);
    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.field_type = DataType::VECTOR_FLOAT;
    create_index_info.metric_type = knowhere::metric::L2;
    create_index_info.index_type = knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    auto index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, milvus::storage::FileManagerContext());

    auto build_conf = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::meta::DIM, std::to_string(dim)},
        {knowhere::indexparam::NLIST, "128"},
    };

    auto search_conf = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::indexparam::NPROBE, 4},
    };

    index->BuildWithDataset(knowhere::GenDataSet(N, dim, raw_data.data()),
                            build_conf);

    auto bitmap = BitsetType(N, false);

    BitsetView view = bitmap;
    auto query_ds = knowhere::GenDataSet(1, dim, raw_data.data());

    milvus::SearchInfo searchInfo;
    searchInfo.topk_ = TOPK;
    searchInfo.metric_type_ = knowhere::metric::L2;
    searchInfo.search_params_ = search_conf;
    auto vec_index = dynamic_cast<index::VectorIndex*>(index.get());

    knowhere::expected<std::vector<knowhere::IndexNode::IteratorPtr>>
        kw_iterators = vec_index->VectorIterators(
            query_ds, searchInfo.search_params_, view);
    ASSERT_TRUE(kw_iterators.has_value());
    ASSERT_EQ(kw_iterators.value().size(), 1);
    auto iterator = kw_iterators.value()[0];
    ASSERT_TRUE(iterator->HasNext().value());
    while (iterator->HasNext().value()) {
        auto [off, dis] = iterator->Next().value();
        ASSERT_TRUE(off >= 0);
        ASSERT_TRUE(dis >= 0);
    }
}

TEST_P(IndexTest, BuildAndQuery) {
    auto dim = is_binary ? BINARY_DIM : DIM;
    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.index_type = index_type;
    create_index_info.metric_type = metric_type;
    create_index_info.field_type = vec_field_data_type;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    index::IndexBasePtr index;

    milvus::storage::FieldDataMeta field_data_meta{1, 2, 3, 100};
    milvus::storage::IndexMeta index_meta{3, 100, 1000, 1};
    auto chunk_manager = milvus::storage::CreateChunkManager(storage_config_);
    milvus::storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, chunk_manager, fs_);
    index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);

    ASSERT_NO_THROW(index->BuildWithDataset(xb_dataset, build_conf));
    milvus::index::IndexBasePtr new_index;
    milvus::index::VectorIndex* vec_index = nullptr;

    auto create_index_result = index->Upload();
    index.reset();

    new_index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    vec_index = dynamic_cast<milvus::index::VectorIndex*>(new_index.get());

    auto index_files = create_index_result->GetIndexFiles();
    auto memSize = create_index_result->GetMemSize();
    auto serializedSize = create_index_result->GetSerializedSize();
    ASSERT_GT(memSize, 0);
    ASSERT_GT(serializedSize, 0);
    load_conf = generate_load_conf(index_type, metric_type, 0);
    load_conf["index_files"] = index_files;
    load_conf[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    ASSERT_NO_THROW(vec_index->Load(milvus::tracer::TraceContext{}, load_conf));
    EXPECT_EQ(vec_index->Count(), NB);
    if (!is_sparse) {
        EXPECT_EQ(vec_index->GetDim(), dim);
    }

    milvus::SearchInfo search_info;
    search_info.topk_ = K;
    search_info.metric_type_ = metric_type;
    search_info.search_params_ = search_conf;
    SearchResult result;
    vec_index->Query(xq_dataset, search_info, nullptr, nullptr, result);
    EXPECT_EQ(result.total_nq_, NQ);
    EXPECT_EQ(result.unity_topK_, K);
    EXPECT_EQ(result.distances_.size(), NQ * K);
    EXPECT_EQ(result.seg_offsets_.size(), NQ * K);
    if (metric_type == knowhere::metric::L2) {
        // for L2 metric each vector is closest to itself
        for (int i = 0; i < NQ; i++) {
            EXPECT_EQ(result.seg_offsets_[i * K], query_offset + i);
        }
        // for other metrics we can't verify the correctness unless we perform
        // brute force search to get the ground truth.
    }
    if (!is_sparse) {
        // sparse doesn't support range search yet
        search_info.search_params_ = range_search_conf;
        vec_index->Query(xq_dataset, search_info, nullptr, nullptr, result);
    }
}

TEST_P(IndexTest, Mmap) {
#ifdef __APPLE__
    // faiss MmappedFileMappingOwner is not implemented on macOS:
    // knowhere/thirdparty/faiss/impl/mapped_io.cpp only has Linux/FreeBSD
    // and Windows branches; the #else falls through to FAISS_THROW_MSG.
    // Skip until faiss adds __APPLE__ support upstream.
    GTEST_SKIP() << "faiss mmap not implemented on macOS (mapped_io.cpp)";
#endif
    auto dim = is_binary ? BINARY_DIM : DIM;
    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.index_type = index_type;
    create_index_info.metric_type = metric_type;
    create_index_info.field_type = vec_field_data_type;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    index::IndexBasePtr index;

    milvus::storage::FieldDataMeta field_data_meta{1, 2, 3, 100};
    milvus::storage::IndexMeta index_meta{3, 100, 1000, 1};
    auto chunk_manager = milvus::storage::CreateChunkManager(storage_config_);
    milvus::storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, chunk_manager, fs_);
    index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);

    ASSERT_NO_THROW(index->BuildWithDataset(xb_dataset, build_conf));
    milvus::index::IndexBasePtr new_index;
    milvus::index::VectorIndex* vec_index = nullptr;

    auto create_index_result = index->Upload();
    index.reset();

    new_index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    if (!new_index->IsMmapSupported()) {
        return;
    }
    vec_index = dynamic_cast<milvus::index::VectorIndex*>(new_index.get());

    auto index_files = create_index_result->GetIndexFiles();
    auto memSize = create_index_result->GetMemSize();
    auto serializedSize = create_index_result->GetSerializedSize();
    ASSERT_GT(memSize, 0);
    ASSERT_GT(serializedSize, 0);
    load_conf = generate_load_conf(index_type, metric_type, 0);
    load_conf["index_files"] = index_files;
    load_conf["mmap_filepath"] =
        TestLocalPath + "mmap/test_index_mmap_" + index_type;
    load_conf[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    vec_index->Load(milvus::tracer::TraceContext{}, load_conf);
    EXPECT_EQ(vec_index->Count(), NB);
    EXPECT_EQ(vec_index->GetDim(), is_sparse ? kTestSparseDim : dim);

    milvus::SearchInfo search_info;
    search_info.topk_ = K;
    search_info.metric_type_ = metric_type;
    search_info.search_params_ = search_conf;
    SearchResult result;
    vec_index->Query(xq_dataset, search_info, nullptr, nullptr, result);
    EXPECT_EQ(result.total_nq_, NQ);
    EXPECT_EQ(result.unity_topK_, K);
    EXPECT_EQ(result.distances_.size(), NQ * K);
    EXPECT_EQ(result.seg_offsets_.size(), NQ * K);
    if (!is_binary) {
        EXPECT_EQ(result.seg_offsets_[0], query_offset);
    }
    search_info.search_params_ = range_search_conf;
    vec_index->Query(xq_dataset, search_info, nullptr, nullptr, result);
}

TEST_P(IndexTest, GetVector) {
    auto dim = is_binary ? BINARY_DIM : DIM;
    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.index_type = index_type;
    create_index_info.metric_type = metric_type;
    create_index_info.field_type = vec_field_data_type;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    index::IndexBasePtr index;

    milvus::storage::FieldDataMeta field_data_meta{1, 2, 3, 100};
    milvus::storage::IndexMeta index_meta{3, 100, 1000, 1};
    auto chunk_manager = milvus::storage::CreateChunkManager(storage_config_);
    milvus::storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, chunk_manager, fs_);
    index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);

    ASSERT_NO_THROW(index->BuildWithDataset(xb_dataset, build_conf));
    milvus::index::IndexBasePtr new_index;
    milvus::index::VectorIndex* vec_index = nullptr;

    auto create_index_result = index->Upload();
    index.reset();
    auto index_files = create_index_result->GetIndexFiles();
    auto memSize = create_index_result->GetMemSize();
    auto serializedSize = create_index_result->GetSerializedSize();
    ASSERT_GT(memSize, 0);
    ASSERT_GT(serializedSize, 0);
    new_index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    load_conf = generate_load_conf(index_type, metric_type, 0);
    load_conf["index_files"] = index_files;

    vec_index = dynamic_cast<milvus::index::VectorIndex*>(new_index.get());
    load_conf[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    vec_index->Load(milvus::tracer::TraceContext{}, load_conf);
    if (!is_sparse) {
        EXPECT_EQ(vec_index->GetDim(), dim);
    }
    EXPECT_EQ(vec_index->Count(), NB);

    if (!vec_index->HasRawData()) {
        return;
    }

    auto ids_ds = GenRandomIds(NB);
    if (is_binary) {
        auto results = vec_index->GetVector(ids_ds);
        EXPECT_EQ(results.size(), xb_bin_data.size());
        const auto data_bytes = dim / 8;
        for (size_t i = 0; i < NB; ++i) {
            auto id = ids_ds->GetIds()[i];
            for (size_t j = 0; j < data_bytes; ++j) {
                ASSERT_EQ(results[i * data_bytes + j],
                          xb_bin_data[id * data_bytes + j]);
            }
        }
    } else if (is_sparse) {
        auto sparse_rows = vec_index->GetSparseVector(ids_ds);
        for (size_t i = 0; i < NB; ++i) {
            auto id = ids_ds->GetIds()[i];
            auto& row = sparse_rows[i];
            ASSERT_EQ(row.size(), xb_sparse_data[id].size());
            for (size_t j = 0; j < row.size(); ++j) {
                ASSERT_EQ(row[j].id, xb_sparse_data[id][j].id);
                ASSERT_EQ(row[j].val, xb_sparse_data[id][j].val);
            }
        }
    } else {
        auto results = vec_index->GetVector(ids_ds);
        std::vector<float> result_vectors(results.size() / (sizeof(float)));
        memcpy(result_vectors.data(), results.data(), results.size());
        ASSERT_EQ(result_vectors.size(), xb_data.size());
        for (size_t i = 0; i < NB; ++i) {
            auto id = ids_ds->GetIds()[i];
            for (size_t j = 0; j < dim; ++j) {
                ASSERT_EQ(result_vectors[i * dim + j], xb_data[id * dim + j]);
            }
        }
    }
}

// This ut runs for sparse only. And will not use the default xb_sparse_dataset.
TEST_P(IndexTest, GetVector_EmptySparseVector) {
    if (index_type != knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX &&
        index_type != knowhere::IndexEnum::INDEX_SPARSE_WAND) {
        return;
    }
    NB = 3;

    std::vector<knowhere::sparse::SparseRow<milvus::SparseValueType>> vec;
    vec.reserve(NB);
    vec.emplace_back(2);
    vec[0].set_at(0, 1, 1.0);
    vec[0].set_at(1, 2, 2.0);
    // row1 is an explicit empty row
    vec.emplace_back(0);
    // row2 is an implicit empty row(provided dim has a value of 0)
    vec.emplace_back(1);
    vec[2].set_at(0, 1, 0);

    auto dataset = knowhere::GenDataSet(NB, 3, vec.data());

    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.index_type = index_type;
    create_index_info.metric_type = metric_type;
    create_index_info.field_type = vec_field_data_type;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    index::IndexBasePtr index;

    milvus::storage::FieldDataMeta field_data_meta{1, 2, 3, 100};
    milvus::storage::IndexMeta index_meta{3, 100, 1000, 1};
    auto chunk_manager = milvus::storage::CreateChunkManager(storage_config_);
    milvus::storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, chunk_manager, fs_);
    index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);

    // use custom dataset instead of xb_dataset
    ASSERT_NO_THROW(index->BuildWithDataset(dataset, build_conf));
    milvus::index::IndexBasePtr new_index;
    milvus::index::VectorIndex* vec_index = nullptr;

    auto create_index_result = index->Upload();
    index.reset();
    auto index_files = create_index_result->GetIndexFiles();
    auto memSize = create_index_result->GetMemSize();
    auto serializedSize = create_index_result->GetSerializedSize();
    ASSERT_GT(memSize, 0);
    ASSERT_GT(serializedSize, 0);
    new_index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    load_conf = generate_load_conf(index_type, metric_type, 0);
    load_conf["index_files"] = index_files;
    load_conf[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    vec_index = dynamic_cast<milvus::index::VectorIndex*>(new_index.get());
    vec_index->Load(milvus::tracer::TraceContext{}, load_conf);
    EXPECT_EQ(vec_index->Count(), NB);

    if (!vec_index->HasRawData()) {
        return;
    }

    auto ids_ds = GenRandomIds(NB);
    auto sparse_rows = vec_index->GetSparseVector(ids_ds);
    for (size_t i = 0; i < NB; ++i) {
        auto id = ids_ds->GetIds()[i];
        auto& row = sparse_rows[i];
        ASSERT_EQ(row.size(), vec[id].size());
        for (size_t j = 0; j < row.size(); ++j) {
            ASSERT_EQ(row[j].id, vec[id][j].id);
            ASSERT_EQ(row[j].val, vec[id][j].val);
        }
    }
}

TEST(Indexing, HnswEmbListEmptyNullableUsesLogicalIds) {
    constexpr int64_t dim = DIM;
    auto metric_type = knowhere::metric::MAX_SIM;

    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.index_type = knowhere::IndexEnum::INDEX_HNSW;
    create_index_info.metric_type = metric_type;
    create_index_info.field_type = DataType::VECTOR_ARRAY;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();

    auto storage_config = get_default_local_storage_config();
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);
    auto field_data_meta =
        milvus::segcore::gen_field_meta(500083,
                                        2,
                                        3,
                                        100,
                                        DataType::VECTOR_ARRAY,
                                        DataType::VECTOR_FLOAT,
                                        true);
    milvus::storage::IndexMeta index_meta{3, 100, 5485701, 1};
    index_meta.field_type = DataType::VECTOR_ARRAY;
    index_meta.dim = dim;
    milvus::storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, chunk_manager, fs);

    auto index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    auto vec_index = dynamic_cast<milvus::index::VectorIndex*>(index.get());
    ASSERT_NE(vec_index, nullptr);

    std::array<bool, 3> valid_data{{true, false, true}};
    auto dataset = knowhere::GenDataSet(0, dim, nullptr);
    dataset->SetIdMapData(knowhere::IdMapData::FromValidData(
        valid_data.data(), valid_data.size()));

    Config build_conf;
    build_conf[milvus::index::INDEX_TYPE] = knowhere::IndexEnum::INDEX_HNSW;
    build_conf[knowhere::meta::METRIC_TYPE] = metric_type;
    build_conf[knowhere::indexparam::M] = "16";
    build_conf[knowhere::indexparam::EF] = "10";
    build_conf[DIM_KEY] = dim;

    ASSERT_NO_THROW(index->BuildWithDataset(dataset, build_conf));
    EXPECT_TRUE(vec_index->HasValidData());
    EXPECT_EQ(vec_index->GetValidCount(), 2);
    EXPECT_EQ(vec_index->GetLogicalCount(), 3);
    EXPECT_EQ(vec_index->Count(), 0);

    std::vector<int64_t> logical_ids = {0, 2};
    auto ids_ds = GenIdsDataset(logical_ids.size(), logical_ids.data());
    auto [raw_data, emb_offsets] =
        vec_index->GetEmbListByIds(ids_ds, metric_type);
    EXPECT_TRUE(raw_data.empty());
    EXPECT_EQ(emb_offsets, std::vector<size_t>({0, 0, 0}));

    std::vector<int64_t> null_ids = {1};
    auto null_ids_ds = GenIdsDataset(null_ids.size(), null_ids.data());
    EXPECT_ANY_THROW(vec_index->GetEmbListByIds(null_ids_ds, metric_type));

    ExpectEmptyEmbListOffsetCount(index->Serialize({}), 3);
    for (bool legacy : {false, true}) {
        auto serialized = index->Serialize({});
        if (legacy) {
            serialized.binary_map_["empty_emb_list_offsets"] =
                LegacyEmptyEmbListOffsets(dim).GetByName(
                    "empty_emb_list_offsets");
        }
        storage::MemFileManagerImpl file_manager(file_manager_context);
        ASSERT_TRUE(file_manager.AddFile(serialized));
        std::vector<std::string> files;
        for (const auto& [path, _] : file_manager.GetRemotePathsToFileSize()) {
            files.push_back(path);
        }
        // Historic L2 indexes with a bitmap also describe empty parent lists.
        for (const auto& load_metric :
             std::array<MetricType, 2>{metric_type, knowhere::metric::L2}) {
            create_index_info.metric_type = load_metric;
            for (bool mmap : {false, true}) {
                SCOPED_TRACE(legacy);
                SCOPED_TRACE(load_metric);
                SCOPED_TRACE(mmap);
                const auto prefix = TestLocalPath + "empty_emb_list_mmap";
                Config load_conf{{"index_files", files}, {DIM_KEY, dim}};
                if (mmap) {
                    load_conf[index::MMAP_FILE_PATH] = prefix + "/index";
                    load_conf[index::EMB_LIST_META_PATH] = prefix + "/meta";
                }
                auto loaded = index::IndexFactory::GetInstance().CreateIndex(
                    create_index_info, file_manager_context);
                ASSERT_NO_THROW(
                    loaded->Load(tracer::TraceContext{}, load_conf));
                auto* loaded_vec =
                    dynamic_cast<index::VectorIndex*>(loaded.get());
                ASSERT_NE(loaded_vec, nullptr);
                EXPECT_EQ(loaded_vec->GetValidCount(), 2);
                EXPECT_EQ(loaded_vec->GetLogicalCount(), 3);
                EXPECT_EQ(loaded_vec->Count(), 0);
                const auto [data, offsets] =
                    loaded_vec->GetEmbListByIds(ids_ds, load_metric);
                EXPECT_TRUE(data.empty());
                EXPECT_EQ(offsets, std::vector<size_t>({0, 0, 0}));
                EXPECT_ANY_THROW(
                    loaded_vec->GetEmbListByIds(null_ids_ds, load_metric));
                ExpectEmptyEmbListOffsetCount(loaded->Serialize({}), 3);
            }
        }
    }
    create_index_info.metric_type = knowhere::metric::L2;
    auto no_bitmap = index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    ASSERT_NO_THROW(no_bitmap->Load(LegacyEmptyEmbListOffsets(dim), {}));
    ExpectEmptyEmbListOffsetCount(no_bitmap->Serialize({}), 1);
    create_index_info.metric_type = metric_type;
    boost::filesystem::remove_all(TestLocalPath + "empty_emb_list_mmap");

    // Exercise the prepared binlog build as well as the direct dataset build.
    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, true, dim);
    std::vector<milvus::VectorArray> values;
    values.emplace_back(nullptr, 0, dim, DataType::VECTOR_FLOAT);
    values.emplace_back(nullptr, 0, dim, DataType::VECTOR_FLOAT);
    const uint8_t bitmap = 0b101;
    field_data->FillFieldData(values.data(), &bitmap, valid_data.size(), 0);
    build_conf[INSERT_FILES_KEY] = std::vector<std::string>{
        WriteInsertBinlog(field_data, field_data_meta, chunk_manager, 0)};
    index = index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    ASSERT_NO_THROW(index->Build(build_conf));
    ExpectEmptyEmbListOffsetCount(index->Serialize({}), 3);
}

TEST(Indexing, HnswEmbListBuildAllNullNullableFromBinlog) {
    constexpr int64_t row_count = 8;
    constexpr int64_t dim = DIM;
    int64_t collection_id = 500081;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t field_id = 100;
    int64_t build_id = 1000;
    int64_t index_version = 1;
    auto metric_type = knowhere::metric::MAX_SIM;

    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, true, dim);
    auto valid_data = MakeValidBitmap(row_count, false);
    std::vector<milvus::VectorArray> vec_arrays;
    field_data->FillFieldData(
        vec_arrays.data(), valid_data.data(), row_count, 0);

    auto storage_config = get_default_local_storage_config();
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);
    auto field_data_meta =
        milvus::segcore::gen_field_meta(collection_id,
                                        partition_id,
                                        segment_id,
                                        field_id,
                                        DataType::VECTOR_ARRAY,
                                        DataType::VECTOR_FLOAT,
                                        true);
    auto log_path =
        WriteInsertBinlog(field_data, field_data_meta, chunk_manager, 0);

    milvus::storage::IndexMeta index_meta{
        segment_id, field_id, build_id, index_version};
    milvus::storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, chunk_manager, fs);

    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.index_type = knowhere::IndexEnum::INDEX_HNSW;
    create_index_info.metric_type = metric_type;
    create_index_info.field_type = DataType::VECTOR_ARRAY;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();

    auto index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);

    Config build_conf;
    build_conf[milvus::index::INDEX_TYPE] = knowhere::IndexEnum::INDEX_HNSW;
    build_conf[INSERT_FILES_KEY] = std::vector<std::string>{log_path};
    build_conf[knowhere::meta::METRIC_TYPE] = metric_type;
    build_conf[knowhere::indexparam::M] = "16";
    build_conf[knowhere::indexparam::EF] = "10";
    build_conf[DIM_KEY] = dim;

    ASSERT_NO_THROW(index->Build(build_conf));
    auto vec_index = dynamic_cast<milvus::index::VectorIndex*>(index.get());
    ASSERT_NE(vec_index, nullptr);
    EXPECT_TRUE(vec_index->HasValidData());
    EXPECT_EQ(vec_index->GetValidCount(), 0);
    EXPECT_EQ(vec_index->Count(), 0);
    EXPECT_TRUE(vec_index->HasRawData());
    EXPECT_FALSE(vec_index->IsIndexRefineEnabled());
    EXPECT_TRUE(
        vec_index->SupportsFilterStrategy(knowhere::FilterStrategy::Pre));
    EXPECT_FALSE(
        vec_index->SupportsFilterStrategy(knowhere::FilterStrategy::In));

    auto create_index_result = index->Upload();
    ASSERT_GT(create_index_result->GetSerializedSize(), 0);
    auto index_files = create_index_result->GetIndexFiles();
    index.reset();

    auto new_index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    auto loaded_vec_index =
        dynamic_cast<milvus::index::VectorIndex*>(new_index.get());
    ASSERT_NE(loaded_vec_index, nullptr);
    Config load_conf;
    load_conf["index_files"] = index_files;
    load_conf[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    load_conf[DIM_KEY] = std::to_string(dim);
    loaded_vec_index->Load(milvus::tracer::TraceContext{}, load_conf);
    EXPECT_TRUE(loaded_vec_index->HasValidData());
    EXPECT_EQ(loaded_vec_index->GetValidCount(), 0);
    EXPECT_EQ(loaded_vec_index->Count(), 0);
    EXPECT_TRUE(loaded_vec_index->HasRawData());
    EXPECT_FALSE(loaded_vec_index->IsIndexRefineEnabled());
    EXPECT_TRUE(loaded_vec_index->SupportsFilterStrategy(
        knowhere::FilterStrategy::Pre));
    EXPECT_FALSE(
        loaded_vec_index->SupportsFilterStrategy(knowhere::FilterStrategy::In));

    std::vector<float> iterator_queries(2 * dim, 0.1F);
    auto iterator_dataset =
        knowhere::GenDataSet(2, dim, iterator_queries.data());
    auto iterator_conf = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::indexparam::EF, 10},
    };
    auto iterators = loaded_vec_index->VectorIterators(
        iterator_dataset, iterator_conf, nullptr);
    ASSERT_TRUE(iterators.has_value()) << iterators.what();
    ASSERT_EQ(iterators.value().size(), 2);
    EXPECT_FALSE(iterators.value()[0]->HasNext().value());
    EXPECT_FALSE(iterators.value()[1]->HasNext().value());

    std::vector<float> emb_list_iterator_queries(3 * dim, 0.1F);
    auto emb_list_iterator_dataset =
        knowhere::GenDataSet(3, dim, emb_list_iterator_queries.data());
    std::vector<size_t> emb_list_iterator_offsets = {0, 2, 3, 3, 3};
    emb_list_iterator_dataset->Set(
        knowhere::meta::EMB_LIST_OFFSET,
        const_cast<const size_t*>(emb_list_iterator_offsets.data()));
    emb_list_iterator_dataset->Set(
        knowhere::meta::EMB_LIST_COUNT,
        static_cast<int64_t>(emb_list_iterator_offsets.size() - 1));
    emb_list_iterator_dataset->Set(knowhere::meta::NQ, int64_t{4});
    auto emb_list_iterators = loaded_vec_index->VectorIterators(
        emb_list_iterator_dataset, iterator_conf, nullptr);
    ASSERT_TRUE(emb_list_iterators.has_value()) << emb_list_iterators.what();
    ASSERT_EQ(emb_list_iterators.value().size(), 4);
    EXPECT_TRUE(
        std::all_of(emb_list_iterators.value().begin(),
                    emb_list_iterators.value().end(),
                    [](const auto& iter) { return !iter->HasNext().value(); }));

    milvus::SearchInfo iterator_search_info;
    iterator_search_info.topk_ = 3;
    iterator_search_info.metric_type_ = metric_type;
    iterator_search_info.search_params_ =
        milvus::Config{{knowhere::meta::METRIC_TYPE, metric_type}};
    iterator_search_info.iterative_filter_execution = true;
    SearchResult iterator_search_result;
    EXPECT_TRUE(
        milvus::exec::PrepareVectorIteratorsFromIndex(iterator_search_info,
                                                      4,
                                                      emb_list_iterator_dataset,
                                                      iterator_search_result,
                                                      nullptr,
                                                      *loaded_vec_index));
    EXPECT_EQ(iterator_search_result.total_nq_, 4);
    EXPECT_EQ(iterator_search_result.unity_topK_, iterator_search_info.topk_);

    iterator_search_info.iterative_filter_execution = false;
    iterator_search_info.iterator_v2_info_ =
        milvus::SearchIteratorV2Info{"", 2};
    std::vector<float> cached_iterator_queries(3 * dim, 0.1F);
    auto cached_iterator_dataset =
        knowhere::GenDataSet(3, dim, cached_iterator_queries.data());
    std::vector<size_t> cached_iterator_offsets = {0, 3};
    cached_iterator_dataset->Set(
        knowhere::meta::EMB_LIST_OFFSET,
        const_cast<const size_t*>(cached_iterator_offsets.data()));
    cached_iterator_dataset->Set(
        knowhere::meta::EMB_LIST_COUNT,
        static_cast<int64_t>(cached_iterator_offsets.size() - 1));
    cached_iterator_dataset->Set(knowhere::meta::NQ, int64_t{1});
    milvus::query::CachedSearchIterator cached_iter(*loaded_vec_index,
                                                    cached_iterator_dataset,
                                                    iterator_search_info,
                                                    nullptr);
    SearchResult cached_result;
    ASSERT_NO_THROW(cached_iter.NextBatch(iterator_search_info, cached_result));
    EXPECT_EQ(cached_result.total_nq_, 1);
    EXPECT_EQ(cached_result.unity_topK_, 2);
    EXPECT_EQ(cached_result.seg_offsets_.size(), 2);
    EXPECT_TRUE(std::all_of(
        cached_result.seg_offsets_.begin(),
        cached_result.seg_offsets_.end(),
        [](int64_t offset) { return offset == INVALID_SEG_OFFSET; }));

    std::vector<float> query(dim, 0.1F);
    auto xq_dataset = knowhere::GenDataSet(1, dim, query.data());
    std::vector<size_t> query_offsets = {0, 1};
    xq_dataset->Set(knowhere::meta::EMB_LIST_OFFSET,
                    const_cast<const size_t*>(query_offsets.data()));
    xq_dataset->Set(knowhere::meta::EMB_LIST_COUNT,
                    static_cast<int64_t>(query_offsets.size() - 1));
    xq_dataset->Set(knowhere::meta::NQ, int64_t{1});
    milvus::SearchInfo search_info;
    search_info.topk_ = 3;
    search_info.metric_type_ = metric_type;
    search_info.search_params_ =
        milvus::Config{{knowhere::meta::METRIC_TYPE, metric_type}};
    SearchResult result;
    loaded_vec_index->Query(xq_dataset, search_info, nullptr, nullptr, result);
    EXPECT_EQ(result.total_nq_, 1);
    EXPECT_EQ(result.seg_offsets_.size(), 3);
    EXPECT_TRUE(std::all_of(
        result.seg_offsets_.begin(),
        result.seg_offsets_.end(),
        [](int64_t offset) { return offset == INVALID_SEG_OFFSET; }));
}

TEST(Indexing, HnswEmbListBuildAllValidEmptyListsFromBinlog) {
    constexpr int64_t row_count = 8;
    constexpr int64_t dim = DIM;
    int64_t collection_id = 500082;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t field_id = 100;
    int64_t build_id = 1000;
    int64_t index_version = 1;
    auto metric_type = knowhere::metric::MAX_SIM;

    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, false, dim);
    std::vector<milvus::VectorArray> vec_arrays;
    vec_arrays.reserve(row_count);
    for (int64_t i = 0; i < row_count; ++i) {
        vec_arrays.emplace_back(nullptr, 0, dim, DataType::VECTOR_FLOAT);
    }
    field_data->FillFieldData(vec_arrays.data(), vec_arrays.size());

    auto storage_config = get_default_local_storage_config();
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);
    auto field_data_meta =
        milvus::segcore::gen_field_meta(collection_id,
                                        partition_id,
                                        segment_id,
                                        field_id,
                                        DataType::VECTOR_ARRAY,
                                        DataType::VECTOR_FLOAT,
                                        false);
    auto log_path =
        WriteInsertBinlog(field_data, field_data_meta, chunk_manager, 0);

    milvus::storage::IndexMeta index_meta{
        segment_id, field_id, build_id, index_version};
    milvus::storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, chunk_manager, fs);

    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.index_type = knowhere::IndexEnum::INDEX_HNSW;
    create_index_info.metric_type = metric_type;
    create_index_info.field_type = DataType::VECTOR_ARRAY;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();

    auto index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);

    Config build_conf;
    build_conf[milvus::index::INDEX_TYPE] = knowhere::IndexEnum::INDEX_HNSW;
    build_conf[INSERT_FILES_KEY] = std::vector<std::string>{log_path};
    build_conf[knowhere::meta::METRIC_TYPE] = metric_type;
    build_conf[knowhere::indexparam::M] = "16";
    build_conf[knowhere::indexparam::EF] = "10";
    build_conf[DIM_KEY] = dim;

    ASSERT_NO_THROW(index->Build(build_conf));
    auto vec_index = dynamic_cast<milvus::index::VectorIndex*>(index.get());
    ASSERT_NE(vec_index, nullptr);
    EXPECT_FALSE(vec_index->HasValidData());
    EXPECT_TRUE(vec_index->HasRawData());
    EXPECT_EQ(vec_index->Count(), 0);

    auto create_index_result = index->Upload();
    ASSERT_GT(create_index_result->GetSerializedSize(), 0);
    auto index_files = create_index_result->GetIndexFiles();
    index.reset();

    auto new_index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    auto loaded_vec_index =
        dynamic_cast<milvus::index::VectorIndex*>(new_index.get());
    ASSERT_NE(loaded_vec_index, nullptr);
    Config load_conf;
    load_conf["index_files"] = index_files;
    load_conf[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    load_conf[DIM_KEY] = dim;
    loaded_vec_index->Load(milvus::tracer::TraceContext{}, load_conf);
    EXPECT_FALSE(loaded_vec_index->HasValidData());
    EXPECT_TRUE(loaded_vec_index->HasRawData());
    EXPECT_EQ(loaded_vec_index->Count(), 0);

    std::vector<float> iterator_queries(2 * dim, 0.1F);
    auto iterator_dataset =
        knowhere::GenDataSet(2, dim, iterator_queries.data());
    auto iterator_conf = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::indexparam::EF, 10},
    };
    auto iterators = loaded_vec_index->VectorIterators(
        iterator_dataset, iterator_conf, nullptr);
    ASSERT_TRUE(iterators.has_value()) << iterators.what();
    ASSERT_EQ(iterators.value().size(), 2);
    EXPECT_FALSE(iterators.value()[0]->HasNext().value());
    EXPECT_FALSE(iterators.value()[1]->HasNext().value());

    std::vector<int64_t> ids = {0, 3, 7};
    auto ids_ds = GenIdsDataset(ids.size(), ids.data());
    auto [raw_data, offsets] =
        loaded_vec_index->GetEmbListByIds(ids_ds, metric_type);
    EXPECT_TRUE(raw_data.empty());
    EXPECT_EQ(offsets, std::vector<size_t>({0, 0, 0, 0}));

    std::vector<float> emb_list_iterator_queries(3 * dim, 0.1F);
    auto emb_list_iterator_dataset =
        knowhere::GenDataSet(3, dim, emb_list_iterator_queries.data());
    std::vector<size_t> emb_list_iterator_offsets = {0, 2, 3, 3, 3};
    emb_list_iterator_dataset->Set(
        knowhere::meta::EMB_LIST_OFFSET,
        const_cast<const size_t*>(emb_list_iterator_offsets.data()));
    emb_list_iterator_dataset->Set(
        knowhere::meta::EMB_LIST_COUNT,
        static_cast<int64_t>(emb_list_iterator_offsets.size() - 1));
    emb_list_iterator_dataset->Set(knowhere::meta::NQ, int64_t{4});
    auto emb_list_iterator_conf = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, metric_type},
        {knowhere::indexparam::EF, 10},
    };
    auto emb_list_iterators = loaded_vec_index->VectorIterators(
        emb_list_iterator_dataset, emb_list_iterator_conf, nullptr);
    ASSERT_TRUE(emb_list_iterators.has_value()) << emb_list_iterators.what();
    ASSERT_EQ(emb_list_iterators.value().size(), 4);
    EXPECT_TRUE(
        std::all_of(emb_list_iterators.value().begin(),
                    emb_list_iterators.value().end(),
                    [](const auto& iter) { return !iter->HasNext().value(); }));

    std::vector<float> query(dim, 0.1F);
    auto xq_dataset = knowhere::GenDataSet(1, dim, query.data());
    std::vector<size_t> query_offsets = {0, 1};
    xq_dataset->Set(knowhere::meta::EMB_LIST_OFFSET,
                    const_cast<const size_t*>(query_offsets.data()));
    xq_dataset->Set(knowhere::meta::EMB_LIST_COUNT,
                    static_cast<int64_t>(query_offsets.size() - 1));
    xq_dataset->Set(knowhere::meta::NQ, int64_t{1});
    milvus::SearchInfo search_info;
    search_info.topk_ = 3;
    search_info.metric_type_ = metric_type;
    search_info.search_params_ =
        milvus::Config{{knowhere::meta::METRIC_TYPE, metric_type}};
    SearchResult result;
    loaded_vec_index->Query(xq_dataset, search_info, nullptr, nullptr, result);
    EXPECT_EQ(result.total_nq_, 1);
    EXPECT_EQ(result.seg_offsets_.size(), 3);
    EXPECT_TRUE(std::all_of(
        result.seg_offsets_.begin(),
        result.seg_offsets_.end(),
        [](int64_t offset) { return offset == INVALID_SEG_OFFSET; }));

    std::vector<float> trailing_empty_queries(3 * dim, 0.1F);
    auto trailing_query_dataset =
        knowhere::GenDataSet(3, dim, trailing_empty_queries.data());
    std::vector<size_t> trailing_query_offsets = {0, 2, 3, 3, 3};
    trailing_query_dataset->Set(
        knowhere::meta::EMB_LIST_OFFSET,
        const_cast<const size_t*>(trailing_query_offsets.data()));
    trailing_query_dataset->Set(
        knowhere::meta::EMB_LIST_COUNT,
        static_cast<int64_t>(trailing_query_offsets.size() - 1));
    trailing_query_dataset->Set(knowhere::meta::NQ, int64_t{4});
    SearchResult trailing_result;
    loaded_vec_index->Query(
        trailing_query_dataset, search_info, nullptr, nullptr, trailing_result);
    EXPECT_EQ(trailing_result.total_nq_, 4);
    EXPECT_EQ(trailing_result.seg_offsets_.size(), 4 * search_info.topk_);
    EXPECT_TRUE(std::all_of(
        trailing_result.seg_offsets_.begin(),
        trailing_result.seg_offsets_.end(),
        [](int64_t offset) { return offset == INVALID_SEG_OFFSET; }));
}

#ifdef BUILD_DISK_ANN
TEST(Indexing, SearchDiskAnnWithInvalidParam) {
    int64_t NB = 1000;
    IndexType index_type = knowhere::IndexEnum::INDEX_DISKANN;
    MetricType metric_type = knowhere::metric::L2;
    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.index_type = index_type;
    create_index_info.metric_type = metric_type;
    create_index_info.field_type = milvus::DataType::VECTOR_FLOAT;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();

    int64_t collection_id = 1;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t field_id = 100;
    int64_t build_id = 1000;
    int64_t index_version = 1;

    StorageConfig storage_config = get_default_local_storage_config();
    milvus::storage::FieldDataMeta field_data_meta{
        collection_id, partition_id, segment_id, field_id};
    milvus::storage::IndexMeta index_meta{
        segment_id, field_id, build_id, index_version};
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = storage::InitArrowFileSystem(storage_config);
    milvus::storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, chunk_manager, fs);
    auto index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);

    auto build_conf = Config{
        {knowhere::meta::METRIC_TYPE, metric_type},
        {knowhere::meta::DIM, std::to_string(DIM)},
        {milvus::index::DISK_ANN_MAX_DEGREE, std::to_string(24)},
        {milvus::index::DISK_ANN_SEARCH_LIST_SIZE, std::to_string(56)},
        {milvus::index::DISK_ANN_PQ_CODE_BUDGET, std::to_string(0.001)},
        {milvus::index::DISK_ANN_BUILD_DRAM_BUDGET, std::to_string(2)},
        {milvus::index::DISK_ANN_BUILD_THREAD_NUM, std::to_string(2)},
    };

    // build disk ann index
    auto dataset = GenFieldData(NB, metric_type);
    FixedVector<float> xb_data =
        dataset.get_col<float>(milvus::FieldId(field_id));
    knowhere::DataSetPtr xb_dataset =
        knowhere::GenDataSet(NB, DIM, xb_data.data());
    ASSERT_NO_THROW(index->BuildWithDataset(xb_dataset, build_conf));

    // serialize and load disk index, disk index can only be search after loading for now
    auto create_index_result = index->Upload();
    auto memSize = create_index_result->GetMemSize();
    auto serializedSize = create_index_result->GetSerializedSize();
    ASSERT_GT(memSize, 0);
    ASSERT_GT(serializedSize, 0);
    auto index_files = create_index_result->GetIndexFiles();
    index.reset();

    auto new_index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    auto vec_index = dynamic_cast<milvus::index::VectorIndex*>(new_index.get());
    auto load_conf = generate_load_conf(index_type, metric_type, NB);
    load_conf["index_files"] = index_files;
    load_conf[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    vec_index->Load(milvus::tracer::TraceContext{}, load_conf);
    EXPECT_EQ(vec_index->Count(), NB);

    // search disk index with search_list == limit
    int query_offset = 100;
    knowhere::DataSetPtr xq_dataset =
        knowhere::GenDataSet(NQ, DIM, xb_data.data() + DIM * query_offset);

    milvus::SearchInfo search_info;
    search_info.topk_ = K;
    search_info.metric_type_ = metric_type;
    search_info.search_params_ = milvus::Config{
        {knowhere::meta::METRIC_TYPE, metric_type},
        {milvus::index::DISK_ANN_QUERY_LIST, K - 1},
    };
    SearchResult result;
    EXPECT_THROW(
        vec_index->Query(xq_dataset, search_info, nullptr, nullptr, result),
        std::runtime_error);
}

TEST(Indexing, SearchDiskAnnWithFloat16) {
    int64_t NB = 1000;
    int64_t NQ = 2;
    int64_t K = 4;
    IndexType index_type = knowhere::IndexEnum::INDEX_DISKANN;
    MetricType metric_type = knowhere::metric::L2;
    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.index_type = index_type;
    create_index_info.metric_type = metric_type;
    create_index_info.field_type = milvus::DataType::VECTOR_FLOAT16;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();

    int64_t collection_id = 1;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t field_id = 100;
    int64_t build_id = 1000;
    int64_t index_version = 1;

    StorageConfig storage_config = get_default_local_storage_config();
    milvus::storage::FieldDataMeta field_data_meta{
        collection_id, partition_id, segment_id, field_id};
    milvus::storage::IndexMeta index_meta{
        segment_id, field_id, build_id, index_version};
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = storage::InitArrowFileSystem(storage_config);
    milvus::storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, chunk_manager, fs);
    auto index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);

    auto build_conf = Config{
        {knowhere::meta::METRIC_TYPE, metric_type},
        {knowhere::meta::DIM, std::to_string(DIM)},
        {milvus::index::DISK_ANN_MAX_DEGREE, std::to_string(24)},
        {milvus::index::DISK_ANN_SEARCH_LIST_SIZE, std::to_string(56)},
        {milvus::index::DISK_ANN_PQ_CODE_BUDGET, std::to_string(0.001)},
        {milvus::index::DISK_ANN_BUILD_DRAM_BUDGET, std::to_string(2)},
        {milvus::index::DISK_ANN_BUILD_THREAD_NUM, std::to_string(2)},
    };

    // build disk ann index
    auto dataset =
        GenFieldData(NB, metric_type, milvus::DataType::VECTOR_FLOAT16);
    FixedVector<float16> xb_data =
        dataset.get_col<float16>(milvus::FieldId(field_id));
    knowhere::DataSetPtr xb_dataset =
        knowhere::GenDataSet(NB, DIM, xb_data.data());
    ASSERT_NO_THROW(index->BuildWithDataset(xb_dataset, build_conf));

    // serialize and load disk index, disk index can only be search after loading for now
    auto create_index_result = index->Upload();
    auto memSize = create_index_result->GetMemSize();
    auto serializedSize = create_index_result->GetSerializedSize();
    ASSERT_GT(memSize, 0);
    ASSERT_GT(serializedSize, 0);
    auto index_files = create_index_result->GetIndexFiles();
    index.reset();

    auto new_index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    auto vec_index = dynamic_cast<milvus::index::VectorIndex*>(new_index.get());
    auto load_conf = generate_load_conf<float16>(index_type, metric_type, NB);
    load_conf["index_files"] = index_files;
    load_conf[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    vec_index->Load(milvus::tracer::TraceContext{}, load_conf);
    EXPECT_EQ(vec_index->Count(), NB);

    // search disk index with search_list == limit
    int query_offset = 100;
    knowhere::DataSetPtr xq_dataset =
        knowhere::GenDataSet(NQ, DIM, xb_data.data() + DIM * query_offset);

    milvus::SearchInfo search_info;
    search_info.topk_ = K;
    search_info.metric_type_ = metric_type;
    search_info.search_params_ = milvus::Config{
        {knowhere::meta::METRIC_TYPE, metric_type},
        {milvus::index::DISK_ANN_QUERY_LIST, K * 2},
    };
    SearchResult result;
    EXPECT_NO_THROW(
        vec_index->Query(xq_dataset, search_info, nullptr, nullptr, result));
}

TEST(Indexing, SearchDiskAnnWithBFloat16) {
    int64_t NB = 1000;
    int64_t NQ = 2;
    int64_t K = 4;
    IndexType index_type = knowhere::IndexEnum::INDEX_DISKANN;
    MetricType metric_type = knowhere::metric::L2;
    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.index_type = index_type;
    create_index_info.metric_type = metric_type;
    create_index_info.field_type = milvus::DataType::VECTOR_BFLOAT16;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();

    int64_t collection_id = 1;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t field_id = 100;
    int64_t build_id = 1000;
    int64_t index_version = 1;

    StorageConfig storage_config = get_default_local_storage_config();
    milvus::storage::FieldDataMeta field_data_meta{
        collection_id, partition_id, segment_id, field_id};
    milvus::storage::IndexMeta index_meta{
        segment_id, field_id, build_id, index_version};
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);
    milvus::storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, chunk_manager, fs);
    auto index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);

    auto build_conf = Config{
        {knowhere::meta::METRIC_TYPE, metric_type},
        {knowhere::meta::DIM, std::to_string(DIM)},
        {milvus::index::DISK_ANN_MAX_DEGREE, std::to_string(24)},
        {milvus::index::DISK_ANN_SEARCH_LIST_SIZE, std::to_string(56)},
        {milvus::index::DISK_ANN_PQ_CODE_BUDGET, std::to_string(0.001)},
        {milvus::index::DISK_ANN_BUILD_DRAM_BUDGET, std::to_string(2)},
        {milvus::index::DISK_ANN_BUILD_THREAD_NUM, std::to_string(2)},
    };

    // build disk ann index
    auto dataset =
        GenFieldData(NB, metric_type, milvus::DataType::VECTOR_BFLOAT16);
    FixedVector<bfloat16> xb_data =
        dataset.get_col<bfloat16>(milvus::FieldId(field_id));
    knowhere::DataSetPtr xb_dataset =
        knowhere::GenDataSet(NB, DIM, xb_data.data());
    ASSERT_NO_THROW(index->BuildWithDataset(xb_dataset, build_conf));

    // serialize and load disk index, disk index can only be search after loading for now
    auto create_index_result = index->Upload();
    auto memSize = create_index_result->GetMemSize();
    auto serializedSize = create_index_result->GetSerializedSize();
    ASSERT_GT(memSize, 0);
    ASSERT_GT(serializedSize, 0);
    auto index_files = create_index_result->GetIndexFiles();
    index.reset();

    auto new_index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    auto vec_index = dynamic_cast<milvus::index::VectorIndex*>(new_index.get());
    auto load_conf = generate_load_conf<bfloat16>(index_type, metric_type, NB);
    load_conf["index_files"] = index_files;
    load_conf[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    vec_index->Load(milvus::tracer::TraceContext{}, load_conf);
    EXPECT_EQ(vec_index->Count(), NB);

    // search disk index with search_list == limit
    int query_offset = 100;
    knowhere::DataSetPtr xq_dataset =
        knowhere::GenDataSet(NQ, DIM, xb_data.data() + DIM * query_offset);

    milvus::SearchInfo search_info;
    search_info.topk_ = K;
    search_info.metric_type_ = metric_type;
    search_info.search_params_ = milvus::Config{
        {knowhere::meta::METRIC_TYPE, metric_type},
        {milvus::index::DISK_ANN_QUERY_LIST, K * 2},
    };
    SearchResult result;
    EXPECT_NO_THROW(
        vec_index->Query(xq_dataset, search_info, nullptr, nullptr, result));
}

TEST(Indexing, DiskAnnEmbListBuildWithDataset) {
    // Test BuildWithDataset path for VECTOR_ARRAY (embedding list) with DiskANN.
    // Each emb_list has a different number of vectors to exercise the offset logic.
    int64_t num_emb_lists = 100;
    int64_t K = 4;
    IndexType index_type = knowhere::IndexEnum::INDEX_DISKANN;
    MetricType metric_type = knowhere::metric::MAX_SIM_L2;

    // Variable-length emb_lists with trailing empty lists.
    std::vector<size_t> offsets;
    offsets.push_back(0);
    for (int64_t i = 0; i < num_emb_lists; ++i) {
        size_t len = i >= num_emb_lists - 2 ? 0 : (i % 5) + 1;
        offsets.push_back(offsets.back() + len);
    }
    int64_t total_vectors = static_cast<int64_t>(offsets.back());

    // Generate random float vectors
    std::mt19937 rng(42);
    std::uniform_real_distribution<float> dist(-1.0f, 1.0f);
    std::vector<float> xb_data(total_vectors * DIM);
    for (auto& v : xb_data) {
        v = dist(rng);
    }

    // Create dataset with EMB_LIST_OFFSET
    knowhere::DataSetPtr xb_dataset =
        knowhere::GenDataSet(total_vectors, DIM, xb_data.data());
    xb_dataset->Set(knowhere::meta::EMB_LIST_OFFSET,
                    const_cast<const size_t*>(offsets.data()));
    xb_dataset->Set(knowhere::meta::EMB_LIST_COUNT, num_emb_lists);
    xb_dataset->Set(knowhere::meta::NQ, num_emb_lists);

    // Setup file manager context
    int64_t collection_id = 1;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t field_id = 100;
    // Test shards share the remote files root, so uploads need unique IDs.
    int64_t build_id = 5304601;
    int64_t index_version = 1;

    StorageConfig storage_config = get_default_local_storage_config();
    milvus::storage::FieldDataMeta field_data_meta{
        collection_id, partition_id, segment_id, field_id};
    field_data_meta.field_schema.set_data_type(
        static_cast<proto::schema::DataType>(milvus::DataType::VECTOR_ARRAY));
    field_data_meta.field_schema.set_element_type(
        static_cast<proto::schema::DataType>(milvus::DataType::VECTOR_FLOAT));
    milvus::storage::IndexMeta index_meta{
        segment_id, field_id, build_id, index_version};
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);
    milvus::storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, chunk_manager, fs);

    // Create index with elem_type = VECTOR_FLOAT (embedding list mode)
    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.index_type = index_type;
    create_index_info.metric_type = metric_type;
    create_index_info.field_type = milvus::DataType::VECTOR_ARRAY;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    auto index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);

    auto build_conf = Config{
        {knowhere::meta::METRIC_TYPE, metric_type},
        {knowhere::meta::DIM, std::to_string(DIM)},
        {milvus::index::DISK_ANN_MAX_DEGREE, std::to_string(24)},
        {milvus::index::DISK_ANN_SEARCH_LIST_SIZE, std::to_string(56)},
        {milvus::index::DISK_ANN_PQ_CODE_BUDGET, std::to_string(0.001)},
        {milvus::index::DISK_ANN_BUILD_DRAM_BUDGET, std::to_string(2)},
        {milvus::index::DISK_ANN_BUILD_THREAD_NUM, std::to_string(2)},
    };

    // Build
    ASSERT_NO_THROW(index->BuildWithDataset(xb_dataset, build_conf));

    // Upload -> Load
    auto create_index_result = index->Upload();
    ASSERT_GT(create_index_result->GetMemSize(), 0);
    ASSERT_GT(create_index_result->GetSerializedSize(), 0);
    auto index_files = create_index_result->GetIndexFiles();
    index.reset();

    auto new_index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    auto vec_index = dynamic_cast<milvus::index::VectorIndex*>(new_index.get());
    auto load_conf = generate_load_conf(index_type, metric_type, total_vectors);
    load_conf["index_files"] = index_files;
    load_conf[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    vec_index->Load(milvus::tracer::TraceContext{}, load_conf);
    EXPECT_EQ(vec_index->Count(), total_vectors);

    std::vector<int64_t> empty_ids = {num_emb_lists - 2, num_emb_lists - 1};
    auto empty_ids_ds = GenIdsDataset(empty_ids.size(), empty_ids.data());
    auto [empty_raw_data, empty_offsets] =
        vec_index->GetEmbListByIds(empty_ids_ds, metric_type);
    EXPECT_TRUE(empty_raw_data.empty());
    EXPECT_EQ(empty_offsets, std::vector<size_t>({0, 0, 0}));

    // Search: use 2 query emb_lists (3 vectors + 2 vectors)
    int64_t NQ_vecs = 5;
    std::vector<float> query_data(NQ_vecs * DIM);
    for (auto& v : query_data) {
        v = dist(rng);
    }
    knowhere::DataSetPtr xq_dataset =
        knowhere::GenDataSet(NQ_vecs, DIM, query_data.data());
    std::vector<size_t> query_offsets = {0, 3, 5};
    xq_dataset->Set(knowhere::meta::EMB_LIST_OFFSET,
                    const_cast<const size_t*>(query_offsets.data()));
    xq_dataset->Set(knowhere::meta::EMB_LIST_COUNT,
                    static_cast<int64_t>(query_offsets.size() - 1));
    xq_dataset->Set(knowhere::meta::NQ, int64_t{2});

    milvus::SearchInfo search_info;
    search_info.topk_ = K;
    search_info.metric_type_ = metric_type;
    search_info.search_params_ = milvus::Config{
        {knowhere::meta::METRIC_TYPE, metric_type},
        {milvus::index::DISK_ANN_QUERY_LIST, K * 2},
    };
    SearchResult result;
    EXPECT_NO_THROW(
        vec_index->Query(xq_dataset, search_info, nullptr, nullptr, result));
    // 2 query emb_lists
    EXPECT_EQ(result.total_nq_, 2);
    EXPECT_EQ(result.distances_.size(), 2 * K);

    // Cleanup local index data
    vec_index->CleanLocalData();
    new_index.reset();

    // Metadata-only direct builds must persist one offset per valid parent.
    std::array<bool, 3> valid_data{{true, false, true}};
    auto empty_dataset = knowhere::GenDataSet(0, DIM, nullptr);
    empty_dataset->SetIdMapData(knowhere::IdMapData::FromValidData(
        valid_data.data(), valid_data.size()));
    auto empty_index = index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    ASSERT_NO_THROW(empty_index->BuildWithDataset(empty_dataset, build_conf));
    auto empty_files = empty_index->Upload()->GetIndexFiles();
    empty_index.reset();
    storage::DiskFileManagerImpl file_manager(file_manager_context);
    file_manager.CacheIndexToDisk(empty_files,
                                  milvus::proto::common::LoadPriority::HIGH);
    auto local_manager =
        storage::LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    const auto marker_path =
        file_manager.GetLocalIndexObjectPrefix() + "/empty_emb_list_offsets";
    const auto bytes = local_manager->Size(marker_path);
    std::shared_ptr<uint8_t[]> marker_bytes(new uint8_t[bytes]);
    local_manager->Read(marker_path, marker_bytes.get(), bytes);
    BinarySet disk_marker;
    disk_marker.Append("empty_emb_list_offsets", marker_bytes, bytes);
    ExpectEmptyEmbListOffsetCount(std::move(disk_marker), 3);

    for (bool legacy : {false, true}) {
        if (legacy) {
            const auto marker = LegacyEmptyEmbListOffsets(DIM).GetByName(
                "empty_emb_list_offsets");
            local_manager->CreateFile(marker_path);
            local_manager->Write(
                marker_path, 0, marker->data.get(), marker->size);
            file_manager.AddFileOrThrow(marker_path);
        }
        for (const auto& load_metric :
             std::array<MetricType, 2>{metric_type, knowhere::metric::L2}) {
            create_index_info.metric_type = load_metric;
            auto loaded = index::IndexFactory::GetInstance().CreateIndex(
                create_index_info, file_manager_context);
            auto empty_load = generate_load_conf(index_type, load_metric, 0);
            empty_load["index_files"] = empty_files;
            empty_load[DIM_KEY] = DIM;
            ASSERT_NO_THROW(loaded->Load(tracer::TraceContext{}, empty_load));
            auto* loaded_vec = dynamic_cast<index::VectorIndex*>(loaded.get());
            ASSERT_NE(loaded_vec, nullptr);
            EXPECT_EQ(loaded_vec->GetValidCount(), 2);
            EXPECT_EQ(loaded_vec->GetLogicalCount(), 3);
            EXPECT_EQ(loaded_vec->Count(), 0);
            std::vector<int64_t> valid_ids{0, 2};
            auto ids = GenIdsDataset(valid_ids.size(), valid_ids.data());
            const auto [data, loaded_offsets] =
                loaded_vec->GetEmbListByIds(ids, load_metric);
            EXPECT_TRUE(data.empty());
            EXPECT_EQ(loaded_offsets, std::vector<size_t>({0, 0, 0}));
            int64_t null_id = 1;
            EXPECT_ANY_THROW(loaded_vec->GetEmbListByIds(
                GenIdsDataset(1, &null_id), load_metric));
        }
    }
    // A modern L2 zero-element marker without a bitmap stays empty.
    empty_files.erase(std::remove_if(empty_files.begin(),
                                     empty_files.end(),
                                     index::IsValidDataDiskFileSlice),
                      empty_files.end());
    auto no_bitmap = index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    auto empty_load = generate_load_conf(index_type, knowhere::metric::L2, 0);
    empty_load["index_files"] = empty_files;
    empty_load[DIM_KEY] = DIM;
    ASSERT_NO_THROW(no_bitmap->Load(tracer::TraceContext{}, empty_load));
    auto* no_bitmap_vec = dynamic_cast<index::VectorIndex*>(no_bitmap.get());
    ASSERT_NE(no_bitmap_vec, nullptr);
    EXPECT_FALSE(no_bitmap_vec->HasValidData());
    EXPECT_EQ(no_bitmap_vec->Count(), 0);
}

TEST(Indexing, DiskAnnEmbListBuildFromBinlog) {
    // Test Build path (from binlog) for VECTOR_ARRAY with DiskANN.
    int64_t num_emb_lists = 100;
    int64_t K = 4;
    int64_t dim = DIM;
    IndexType index_type = knowhere::IndexEnum::INDEX_DISKANN;
    MetricType metric_type = knowhere::metric::MAX_SIM_L2;

    int64_t collection_id = 1;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t field_id = 100;
    // Keep uploads separate from the concurrent BuildWithDataset test.
    int64_t build_id = 5304602;
    int64_t index_version = 1;

    // Generate VECTOR_ARRAY field data with variable-length emb_lists
    std::mt19937 rng(42);
    std::uniform_real_distribution<float> dist(-1.0f, 1.0f);

    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, false, dim);

    std::vector<milvus::VectorArray> vec_arrays;
    int64_t total_vectors = 0;
    for (int64_t i = 0; i < num_emb_lists; ++i) {
        int num_vecs = static_cast<int>((i % 5) + 1);  // 1..5 vectors
        std::vector<float> vecs(num_vecs * dim);
        for (auto& v : vecs) {
            v = dist(rng);
        }
        vec_arrays.emplace_back(
            vecs.data(), num_vecs, dim, DataType::VECTOR_FLOAT);
        total_vectors += num_vecs;
    }
    field_data->FillFieldData(vec_arrays.data(), vec_arrays.size());

    // Serialize to binlog
    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    auto field_data_meta =
        milvus::segcore::gen_field_meta(collection_id,
                                        partition_id,
                                        segment_id,
                                        field_id,
                                        DataType::VECTOR_ARRAY,
                                        DataType::VECTOR_FLOAT,
                                        false);
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);

    // Write binlog to storage
    StorageConfig storage_config = get_default_local_storage_config();
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);

    std::string log_root = fmt::format("{}{}", TestRemotePath, collection_id);
    boost::filesystem::remove_all(log_root);
    std::string log_dir = fmt::format(
        "{}/{}/{}/{}", log_root, partition_id, segment_id, field_id);
    std::string log_path = log_dir + "/0";
    chunk_manager->Write(
        log_path, serialized_bytes.data(), serialized_bytes.size());

    // Create index via Build path
    milvus::storage::IndexMeta index_meta{segment_id,
                                          field_id,
                                          build_id,
                                          index_version,
                                          "test",
                                          "vec_field",
                                          DataType::VECTOR_FLOAT,
                                          dim};
    milvus::storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, chunk_manager, fs);

    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.index_type = index_type;
    create_index_info.metric_type = metric_type;
    create_index_info.field_type = milvus::DataType::VECTOR_ARRAY;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    auto index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);

    Config build_conf;
    build_conf[knowhere::meta::METRIC_TYPE] = metric_type;
    build_conf[knowhere::meta::DIM] = std::to_string(dim);
    build_conf[milvus::index::DISK_ANN_MAX_DEGREE] = std::to_string(24);
    build_conf[milvus::index::DISK_ANN_SEARCH_LIST_SIZE] = std::to_string(56);
    build_conf[milvus::index::DISK_ANN_PQ_CODE_BUDGET] = std::to_string(0.001);
    build_conf[milvus::index::DISK_ANN_BUILD_DRAM_BUDGET] = std::to_string(2);
    build_conf[milvus::index::DISK_ANN_BUILD_THREAD_NUM] = std::to_string(2);
    build_conf[INSERT_FILES_KEY] = std::vector<std::string>{log_path};

    auto* prepared_index =
        dynamic_cast<milvus::index::VectorIndex*>(index.get());
    ASSERT_NE(prepared_index, nullptr);
    ASSERT_NO_THROW(prepared_index->Prepare(build_conf));
    EXPECT_TRUE(prepared_index->TryReserveBuild(build_conf));
    EXPECT_TRUE(prepared_index->TryReserveBuild(build_conf));
    ASSERT_NO_THROW(index->Build(build_conf));

    // Upload -> Load
    auto create_index_result = index->Upload();
    ASSERT_GT(create_index_result->GetMemSize(), 0);
    ASSERT_GT(create_index_result->GetSerializedSize(), 0);
    auto index_files = create_index_result->GetIndexFiles();
    index.reset();

    auto new_index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    auto vec_index = dynamic_cast<milvus::index::VectorIndex*>(new_index.get());
    auto load_conf = generate_load_conf(index_type, metric_type, total_vectors);
    load_conf["index_files"] = index_files;
    load_conf[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    vec_index->Load(milvus::tracer::TraceContext{}, load_conf);
    EXPECT_EQ(vec_index->Count(), total_vectors);

    // Search: 2 query emb_lists (3 vectors + 2 vectors)
    int64_t NQ_vecs = 5;
    std::vector<float> query_data(NQ_vecs * dim);
    for (auto& v : query_data) {
        v = dist(rng);
    }
    knowhere::DataSetPtr xq_dataset =
        knowhere::GenDataSet(NQ_vecs, dim, query_data.data());
    std::vector<size_t> query_offsets = {0, 3, 5};
    xq_dataset->Set(knowhere::meta::EMB_LIST_OFFSET,
                    const_cast<const size_t*>(query_offsets.data()));
    xq_dataset->Set(knowhere::meta::EMB_LIST_COUNT,
                    static_cast<int64_t>(query_offsets.size() - 1));

    milvus::SearchInfo search_info;
    search_info.topk_ = K;
    search_info.metric_type_ = metric_type;
    search_info.search_params_ = milvus::Config{
        {knowhere::meta::METRIC_TYPE, metric_type},
        {milvus::index::DISK_ANN_QUERY_LIST, K * 2},
    };
    SearchResult result;
    EXPECT_NO_THROW(
        vec_index->Query(xq_dataset, search_info, nullptr, nullptr, result));
    EXPECT_EQ(result.total_nq_, 2);
    EXPECT_EQ(result.distances_.size(), 2 * K);

    // Cleanup: local index data + binlog
    vec_index->CleanLocalData();
    boost::filesystem::remove_all(log_root);
}

namespace {

void
RunNullableElementLevelDiskSearch(bool more_rows_than_vectors,
                                  bool mmap_id_map) {
    constexpr int64_t row_count = 2000;
    constexpr int64_t dim = 4;
    const int64_t collection_id =
        5486100 + more_rows_than_vectors + 2 * mmap_id_map;
    constexpr int64_t partition_id = 2;
    constexpr int64_t segment_id = 3;
    constexpr int64_t field_id = 100;
    const auto index_type = knowhere::IndexEnum::INDEX_DISKANN;
    const auto metric_type = knowhere::metric::COSINE;
    auto validity = MakeValidBitmap(row_count, false);
    std::vector<milvus::VectorArray> lists;
    std::vector<float> values;
    std::default_random_engine rng(42);
    std::normal_distribution<float> dist(0.0F, 1.0F);
    for (int64_t row = 0; row < row_count; ++row) {
        if (row % 5 == 1) {
            continue;
        }
        validity[row / 8] |= static_cast<uint8_t>(1U << (row % 8));
        const int64_t count = more_rows_than_vectors
                                  ? (row % 5 == 0 ? 1 : 0)
                                  : (row % 5 == 3 ? 0 : row % 4 + 1);
        std::vector<float> list(count * dim);
        for (auto& value : list) {
            value = dist(rng);
        }
        lists.emplace_back(list.data(), count, dim, DataType::VECTOR_FLOAT);
        values.insert(values.end(), list.begin(), list.end());
    }
    const auto element_count = static_cast<int64_t>(values.size() / dim);
    ASSERT_EQ(more_rows_than_vectors, row_count > element_count);
    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, true, dim);
    field_data->FillFieldData(lists.data(), validity.data(), row_count, 0);
    auto storage_config = get_default_local_storage_config();
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = storage::InitArrowFileSystem(storage_config);
    auto field_data_meta =
        milvus::segcore::gen_field_meta(collection_id,
                                        partition_id,
                                        segment_id,
                                        field_id,
                                        DataType::VECTOR_ARRAY,
                                        DataType::VECTOR_FLOAT,
                                        true);
    const auto log_path =
        WriteInsertBinlog(field_data, field_data_meta, chunk_manager, 0);
    storage::IndexMeta index_meta{segment_id,
                                  field_id,
                                  collection_id,
                                  1,
                                  "test",
                                  "vec_field",
                                  DataType::VECTOR_FLOAT,
                                  dim};
    storage::FileManagerContext context(
        field_data_meta, index_meta, chunk_manager, fs);
    const milvus::index::CreateIndexInfo info{
        .field_type = DataType::VECTOR_ARRAY,
        .index_type = index_type,
        .metric_type = metric_type,
        .index_engine_version =
            knowhere::Version::GetCurrentVersion().VersionNumber(),
        .dim = dim,
    };
    auto index =
        milvus::index::IndexFactory::GetInstance().CreateIndex(info, context);
    Config build_conf{
        {knowhere::meta::METRIC_TYPE, metric_type},
        {knowhere::meta::DIM, std::to_string(dim)},
        {milvus::index::DISK_ANN_MAX_DEGREE, "24"},
        {milvus::index::DISK_ANN_SEARCH_LIST_SIZE, "56"},
        {milvus::index::DISK_ANN_PQ_CODE_BUDGET, "0.001"},
        {milvus::index::DISK_ANN_BUILD_DRAM_BUDGET, "2"},
        {milvus::index::DISK_ANN_BUILD_THREAD_NUM, "2"},
        {INSERT_FILES_KEY, std::vector<std::string>{log_path}},
    };
    // EN3 builds ordinary-metric VECTOR_ARRAY indexes without offsets or row
    // validity. Publish the legacy per-row validity separately, through the
    // same framed IndexData upload path as the engine files.
    ASSERT_NO_THROW(index->Build(build_conf));
    auto files = index->Upload()->GetIndexFiles();
    storage::DiskFileManagerImpl sidecar_manager(context);
    auto local =
        storage::LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    const auto validity_path = sidecar_manager.GetLocalIndexObjectPrefix() +
                               "/" + milvus::index::VALID_DATA_KEY;
    std::vector<uint8_t> row_validity(sizeof(uint64_t) + validity.size());
    const uint64_t wire_count = row_count;
    std::memcpy(row_validity.data(), &wire_count, sizeof(wire_count));
    std::memcpy(row_validity.data() + sizeof(wire_count),
                validity.data(),
                validity.size());
    local->CreateDir(sidecar_manager.GetLocalIndexObjectPrefix());
    local->CreateFile(validity_path);
    local->Write(validity_path, row_validity.data(), row_validity.size());
    ASSERT_TRUE(sidecar_manager.AddFile(validity_path));
    std::vector<std::string> validity_files;
    for (const auto& [path, size] :
         sidecar_manager.GetRemotePathsToFileSize()) {
        files.push_back(path);
        validity_files.push_back(path);
    }
    local->Remove(validity_path);
    sidecar_manager.CacheIndexToDisk(validity_files,
                                     proto::common::LoadPriority::HIGH);
    ASSERT_EQ(local->Size(validity_path), row_validity.size());
    std::vector<uint8_t> persisted(row_validity.size());
    local->Read(validity_path, persisted.data(), persisted.size());
    EXPECT_EQ(persisted, row_validity);
    index.reset();

    auto loaded =
        milvus::index::IndexFactory::GetInstance().CreateIndex(info, context);
    auto* vec_index = dynamic_cast<milvus::index::VectorIndex*>(loaded.get());
    ASSERT_NE(vec_index, nullptr);
    auto load_conf = generate_load_conf(index_type, metric_type, row_count);
    load_conf["index_files"] = files;
    load_conf[knowhere::meta::DIM] = dim;
    load_conf[milvus::LOAD_PRIORITY] = proto::common::LoadPriority::HIGH;
    load_conf[milvus::index::ENABLE_MMAP_I2O_MAP] = mmap_id_map;
    load_conf[milvus::index::ENABLE_MMAP_O2I_MAP] = mmap_id_map;
    ASSERT_NO_THROW(vec_index->Load(tracer::TraceContext{}, load_conf));
    EXPECT_EQ(vec_index->Count(), element_count);
    EXPECT_EQ(vec_index->GetValidCount(), element_count);
    EXPECT_EQ(vec_index->GetLogicalCount(), element_count);

    SearchInfo search_info;
    search_info.topk_ = 1;
    search_info.metric_type_ = metric_type;
    search_info.search_params_ = {{milvus::index::DISK_ANN_QUERY_LIST, 128}};
    TargetBitmap filtered(element_count, false);
    SearchResult unfiltered_result;
    vec_index->Query(knowhere::GenDataSet(1, dim, values.data()),
                     search_info,
                     BitsetView(filtered),
                     nullptr,
                     unfiltered_result);
    ASSERT_EQ(unfiltered_result.seg_offsets_.size(), 1);
    EXPECT_GE(unfiltered_result.seg_offsets_[0], 0);
    EXPECT_LT(unfiltered_result.seg_offsets_[0], element_count);
    filtered.set();
    const auto allowed = element_count - 1;
    filtered.reset(allowed);
    SearchResult result;
    vec_index->Query(
        knowhere::GenDataSet(1, dim, values.data() + allowed * dim),
        search_info,
        BitsetView(filtered),
        nullptr,
        result);
    ASSERT_EQ(result.seg_offsets_.size(), 1);
    EXPECT_EQ(result.seg_offsets_[0], allowed);
    vec_index->CleanLocalData();
    boost::filesystem::remove_all(
        fmt::format("{}{}", TestRemotePath, collection_id));
}

// Element-nullable VECTOR_ARRAY validity addresses logical elements; loading
// must preserve it instead of replacing it with all-valid physical ids.
void
RunElementNullableDiskSearch(bool mmap_id_map) {
    constexpr int64_t parents = 2000;
    constexpr int64_t dim = 4;
    const int64_t collection_id = 5492200 + mmap_id_map;
    std::vector<bool> element_valid;
    for (int64_t row = 0; row < parents; ++row) {
        if (row % 5 == 1) {
            continue;  // Null parents take no logical element ids.
        }
        for (int64_t j = 0; j < row % 4 + 1; ++j) {
            element_valid.push_back(element_valid.size() % 7 != 3);
        }
    }
    const int64_t logical = element_valid.size();
    auto valid = std::make_unique<bool[]>(logical);
    std::vector<int64_t> logical_ids;
    auto bitmap = MakeValidBitmap(logical, false);
    for (int64_t id = 0; id < logical; ++id) {
        valid[id] = element_valid[id];
        if (valid[id]) {
            logical_ids.push_back(id);
            bitmap[id / 8] |= static_cast<uint8_t>(1U << (id % 8));
        }
    }
    const int64_t physical = logical_ids.size();
    ASSERT_LT(physical, logical);
    std::default_random_engine rng(42);
    std::normal_distribution<float> dist(0.0F, 1.0F);
    std::vector<float> values(physical * dim);
    for (auto& value : values) {
        value = dist(rng);
    }
    auto storage_config = get_default_local_storage_config();
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = storage::InitArrowFileSystem(storage_config);
    auto field_meta = gen_field_meta(collection_id,
                                     2,
                                     3,
                                     100,
                                     DataType::VECTOR_ARRAY,
                                     DataType::VECTOR_FLOAT,
                                     true);
    field_meta.field_schema.set_element_nullable(true);
    storage::IndexMeta index_meta{3,
                                  100,
                                  collection_id,
                                  1,
                                  "test",
                                  "vec_field",
                                  DataType::VECTOR_FLOAT,
                                  dim};
    storage::FileManagerContext context(
        field_meta, index_meta, chunk_manager, fs);
    const auto index_type = knowhere::IndexEnum::INDEX_DISKANN;
    const auto metric_type = knowhere::metric::COSINE;
    const milvus::index::CreateIndexInfo info{
        .field_type = DataType::VECTOR_ARRAY,
        .index_type = index_type,
        .metric_type = metric_type,
        .index_engine_version =
            knowhere::Version::GetCurrentVersion().VersionNumber(),
        .dim = dim,
    };
    auto index =
        milvus::index::IndexFactory::GetInstance().CreateIndex(info, context);
    auto dataset = knowhere::GenDataSet(physical, dim, values.data());
    dataset->SetIdMapData(
        knowhere::IdMapData::FromValidData(valid.get(), logical));
    Config build_conf{
        {knowhere::meta::METRIC_TYPE, metric_type},
        {knowhere::meta::DIM, dim},
        {milvus::index::DISK_ANN_MAX_DEGREE, "24"},
        {milvus::index::DISK_ANN_SEARCH_LIST_SIZE, "56"},
        {milvus::index::DISK_ANN_PQ_CODE_BUDGET, "0.001"},
        {milvus::index::DISK_ANN_BUILD_DRAM_BUDGET, "2"},
        {milvus::index::DISK_ANN_BUILD_THREAD_NUM, "2"},
    };
    ASSERT_NO_THROW(index->BuildWithDataset(dataset, build_conf));
    const auto files = index->Upload()->GetIndexFiles();
    index.reset();

    // Read the uploaded framed entry back, not just the build input bitmap.
    storage::DiskFileManagerImpl sidecar_manager(context);
    const auto validity_files =
        milvus::index::FilterValidDataDiskFileSlices(files);
    ASSERT_FALSE(validity_files.empty());
    sidecar_manager.CacheIndexToDisk(validity_files,
                                     proto::common::LoadPriority::HIGH);
    auto local =
        storage::LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    const auto validity_path = sidecar_manager.GetLocalIndexObjectPrefix() +
                               "/" + milvus::index::VALID_DATA_KEY;
    std::vector<uint8_t> expected(sizeof(uint64_t) + bitmap.size());
    const uint64_t wire_count = logical;
    std::memcpy(expected.data(), &wire_count, sizeof(wire_count));
    std::memcpy(
        expected.data() + sizeof(wire_count), bitmap.data(), bitmap.size());
    ASSERT_EQ(local->Size(validity_path), expected.size());
    std::vector<uint8_t> persisted(expected.size());
    local->Read(validity_path, persisted.data(), persisted.size());
    EXPECT_EQ(persisted, expected);

    auto loaded =
        milvus::index::IndexFactory::GetInstance().CreateIndex(info, context);
    auto* vec_index = dynamic_cast<milvus::index::VectorIndex*>(loaded.get());
    ASSERT_NE(vec_index, nullptr);
    auto load_conf = generate_load_conf(index_type, metric_type, parents);
    load_conf["index_files"] = files;
    load_conf[knowhere::meta::DIM] = dim;
    load_conf[milvus::LOAD_PRIORITY] = proto::common::LoadPriority::HIGH;
    load_conf[milvus::index::ELEMENT_NULLABLE] = true;
    load_conf[milvus::index::ENABLE_MMAP_I2O_MAP] = mmap_id_map;
    load_conf[milvus::index::ENABLE_MMAP_O2I_MAP] = mmap_id_map;
    ASSERT_NO_THROW(vec_index->Load(tracer::TraceContext{}, load_conf));
    EXPECT_EQ(vec_index->Count(), physical);
    EXPECT_TRUE(vec_index->HasValidData());
    EXPECT_EQ(vec_index->GetValidCount(), physical);
    EXPECT_EQ(vec_index->GetLogicalCount(), logical);
    for (int64_t id = 0; id < logical; ++id) {
        EXPECT_EQ(vec_index->IsRowValid(id), element_valid[id]) << id;
    }
    SearchInfo search_info;
    search_info.topk_ = 1;
    search_info.metric_type_ = metric_type;
    search_info.search_params_ = {{milvus::index::DISK_ANN_QUERY_LIST, 128}};
    const auto last = physical - 1;
    SearchResult result;
    vec_index->Query(knowhere::GenDataSet(1, dim, values.data() + last * dim),
                     search_info,
                     BitsetView{},
                     nullptr,
                     result);
    ASSERT_EQ(result.seg_offsets_.size(), 1);
    EXPECT_EQ(result.seg_offsets_[0], logical_ids[last]);
    TargetBitmap filtered(logical, true);
    const auto allowed = logical_ids[last - 1];
    filtered.reset(allowed);
    SearchResult filtered_result;
    vec_index->Query(
        knowhere::GenDataSet(1, dim, values.data() + (last - 1) * dim),
        search_info,
        BitsetView(filtered),
        nullptr,
        filtered_result);
    ASSERT_EQ(filtered_result.seg_offsets_.size(), 1);
    EXPECT_EQ(filtered_result.seg_offsets_[0], allowed);
    vec_index->CleanLocalData();
    boost::filesystem::remove_all(
        fmt::format("{}{}", TestRemotePath, collection_id));
}

}  // namespace

TEST(Indexing, DiskAnnElementNullableElementLevelKeepsElementValidity) {
    RunElementNullableDiskSearch(false);
    RunElementNullableDiskSearch(true);
}

TEST(Indexing, DiskAnnNullableElementLevelLoadsRowValidity) {
    RunNullableElementLevelDiskSearch(false, false);
    RunNullableElementLevelDiskSearch(true, false);
}

TEST(Indexing, DiskAnnMmapNullableElementLevelLoadsRowValidity) {
    RunNullableElementLevelDiskSearch(false, true);
    RunNullableElementLevelDiskSearch(true, true);
}

TEST(Indexing, DiskAnnEmbListBuildAllNullNullableFromBinlog) {
    constexpr int64_t row_count = 8;
    constexpr int64_t dim = DIM;
    int64_t collection_id = 500083;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t field_id = 100;
    int64_t build_id = 1000;
    int64_t index_version = 1;
    IndexType index_type = knowhere::IndexEnum::INDEX_DISKANN;
    MetricType metric_type = knowhere::metric::MAX_SIM_L2;

    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, true, dim);
    auto valid_data = MakeValidBitmap(row_count, false);
    std::vector<milvus::VectorArray> vec_arrays;
    field_data->FillFieldData(
        vec_arrays.data(), valid_data.data(), row_count, 0);

    StorageConfig storage_config = get_default_local_storage_config();
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);
    auto field_data_meta =
        milvus::segcore::gen_field_meta(collection_id,
                                        partition_id,
                                        segment_id,
                                        field_id,
                                        DataType::VECTOR_ARRAY,
                                        DataType::VECTOR_FLOAT,
                                        true);
    auto log_path =
        WriteInsertBinlog(field_data, field_data_meta, chunk_manager, 0);

    milvus::storage::IndexMeta index_meta{segment_id,
                                          field_id,
                                          build_id,
                                          index_version,
                                          "test",
                                          "vec_field",
                                          DataType::VECTOR_FLOAT,
                                          dim};
    milvus::storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, chunk_manager, fs);

    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.index_type = index_type;
    create_index_info.metric_type = metric_type;
    create_index_info.field_type = milvus::DataType::VECTOR_ARRAY;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    auto index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);

    Config build_conf;
    build_conf[knowhere::meta::METRIC_TYPE] = metric_type;
    build_conf[knowhere::meta::DIM] = std::to_string(dim);
    build_conf[milvus::index::DISK_ANN_MAX_DEGREE] = std::to_string(24);
    build_conf[milvus::index::DISK_ANN_SEARCH_LIST_SIZE] = std::to_string(56);
    build_conf[milvus::index::DISK_ANN_PQ_CODE_BUDGET] = std::to_string(0.001);
    build_conf[milvus::index::DISK_ANN_BUILD_DRAM_BUDGET] = std::to_string(2);
    build_conf[milvus::index::DISK_ANN_BUILD_THREAD_NUM] = std::to_string(2);
    build_conf[INSERT_FILES_KEY] = std::vector<std::string>{log_path};

    ASSERT_NO_THROW(index->Build(build_conf));
    auto vec_index = dynamic_cast<milvus::index::VectorIndex*>(index.get());
    ASSERT_NE(vec_index, nullptr);
    EXPECT_TRUE(vec_index->HasValidData());
    EXPECT_EQ(vec_index->GetValidCount(), 0);
    EXPECT_EQ(vec_index->Count(), 0);
    EXPECT_TRUE(vec_index->HasRawData());
    EXPECT_FALSE(vec_index->IsIndexRefineEnabled());
    EXPECT_TRUE(
        vec_index->SupportsFilterStrategy(knowhere::FilterStrategy::Pre));
    EXPECT_FALSE(
        vec_index->SupportsFilterStrategy(knowhere::FilterStrategy::In));

    auto create_index_result = index->Upload();
    ASSERT_GT(create_index_result->GetSerializedSize(), 0);
    const auto expected_metadata_size = sizeof(uint64_t) + (row_count + 7) / 8 +
                                        sizeof(int64_t) + sizeof(uint64_t) +
                                        sizeof(size_t);
    EXPECT_EQ(create_index_result->GetMemSize(), expected_metadata_size);
    auto index_files = create_index_result->GetIndexFiles();
    index.reset();

    auto new_index = milvus::index::IndexFactory::GetInstance().CreateIndex(
        create_index_info, file_manager_context);
    auto loaded_vec_index =
        dynamic_cast<milvus::index::VectorIndex*>(new_index.get());
    ASSERT_NE(loaded_vec_index, nullptr);
    auto load_conf = generate_load_conf(index_type, metric_type, 0);
    load_conf["index_files"] = index_files;
    load_conf[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    load_conf[DIM_KEY] = dim;
    ASSERT_NO_THROW(
        loaded_vec_index->Load(milvus::tracer::TraceContext{}, load_conf));
    EXPECT_TRUE(loaded_vec_index->HasValidData());
    EXPECT_EQ(loaded_vec_index->GetValidCount(), 0);
    EXPECT_EQ(loaded_vec_index->Count(), 0);
    EXPECT_TRUE(loaded_vec_index->HasRawData());
    EXPECT_FALSE(loaded_vec_index->IsIndexRefineEnabled());
    EXPECT_TRUE(loaded_vec_index->SupportsFilterStrategy(
        knowhere::FilterStrategy::Pre));
    EXPECT_FALSE(
        loaded_vec_index->SupportsFilterStrategy(knowhere::FilterStrategy::In));

    std::vector<float> iterator_queries(2 * dim, 0.1F);
    auto iterator_dataset =
        knowhere::GenDataSet(2, dim, iterator_queries.data());
    std::vector<size_t> iterator_offsets = {0, 1, 2};
    iterator_dataset->Set(knowhere::meta::EMB_LIST_OFFSET,
                          const_cast<const size_t*>(iterator_offsets.data()));
    iterator_dataset->Set(knowhere::meta::EMB_LIST_COUNT,
                          static_cast<int64_t>(iterator_offsets.size() - 1));
    iterator_dataset->Set(knowhere::meta::NQ, int64_t{2});
    auto iterator_conf = knowhere::Json{
        {knowhere::meta::METRIC_TYPE, metric_type},
        {knowhere::indexparam::EF, 10},
    };
    auto iterators = loaded_vec_index->VectorIterators(
        iterator_dataset, iterator_conf, nullptr);
    ASSERT_TRUE(iterators.has_value()) << iterators.what();
    ASSERT_EQ(iterators.value().size(), 2);
    EXPECT_FALSE(iterators.value()[0]->HasNext().value());
    EXPECT_FALSE(iterators.value()[1]->HasNext().value());

    milvus::SearchInfo search_info;
    search_info.topk_ = 3;
    search_info.metric_type_ = metric_type;
    search_info.search_params_ =
        milvus::Config{{knowhere::meta::METRIC_TYPE, metric_type}};
    SearchResult result;
    loaded_vec_index->Query(
        iterator_dataset, search_info, nullptr, nullptr, result);
    EXPECT_EQ(result.total_nq_, 2);
    EXPECT_EQ(result.seg_offsets_.size(), 2 * search_info.topk_);
    EXPECT_TRUE(std::all_of(
        result.seg_offsets_.begin(),
        result.seg_offsets_.end(),
        [](int64_t offset) { return offset == INVALID_SEG_OFFSET; }));

    loaded_vec_index->CleanLocalData();
}

#endif

TEST(Indexing, IndexStats) {
    using milvus::index::IndexStats;
    using milvus::index::SerializedIndexFileInfo;
    auto sized_map =
        std::map<std::string, int64_t>{{"file1", 100}, {"file2", 200}};
    auto result = IndexStats::NewFromSizeMap(16, sized_map);
    result->AppendSerializedIndexFileInfo(
        SerializedIndexFileInfo{"file3", 300});
    auto files = result->GetIndexFiles();
    ASSERT_EQ(files.size(), 3);
    ASSERT_EQ(files[0], "file1");
    ASSERT_EQ(files[1], "file2");
    ASSERT_EQ(files[2], "file3");
    ASSERT_EQ(result->GetMemSize(), 16);
    ASSERT_EQ(result->GetSerializedSize(), 600);
}

namespace {

// Expose ApplyRefinedOrderForOneNQ for direct unit testing.
class TestableReduceHelper : public milvus::segcore::ReduceHelper {
 public:
    using milvus::segcore::ReduceHelper::ApplyRefinedOrderForOneNQ;
    using milvus::segcore::ReduceHelper::ReduceHelper;
};

// Sort indices descending by new_distances, matching RefineOneSegment.
std::vector<size_t>
SortIndicesByNewDistances(const std::vector<float>& new_distances) {
    std::vector<size_t> indices(new_distances.size());
    std::iota(indices.begin(), indices.end(), 0);
    std::sort(indices.begin(), indices.end(), [&](size_t a, size_t b) {
        return new_distances[a] > new_distances[b];
    });
    return indices;
}

// Drive ApplyRefinedOrderForOneNQ on a synthetic single-NQ SearchResult
// and assert distances_/seg_offsets_/element_indices_ end up sorted
// descending by the refined distances.
void
RunApplyRefinedOrderCheck(const std::vector<float>& coarse_distances,
                          const std::vector<int64_t>& initial_offsets,
                          const std::vector<float>& new_distances,
                          bool element_level = false) {
    ASSERT_EQ(coarse_distances.size(), initial_offsets.size());
    ASSERT_EQ(coarse_distances.size(), new_distances.size());

    milvus::SearchResult sr;
    sr.total_nq_ = 1;
    sr.unity_topK_ = static_cast<int64_t>(coarse_distances.size());
    sr.total_data_cnt_ = 0;
    sr.segment_ = nullptr;
    sr.distances_ = coarse_distances;
    sr.seg_offsets_ = initial_offsets;
    sr.element_level_ = element_level;
    std::vector<int32_t> initial_elem_indices;
    if (element_level) {
        initial_elem_indices.resize(coarse_distances.size());
        for (size_t i = 0; i < initial_elem_indices.size(); ++i) {
            initial_elem_indices[i] = static_cast<int32_t>(100 + i);
        }
        sr.element_indices_ = initial_elem_indices;
    }

    std::vector<milvus::SearchResult*> srs = {&sr};
    int64_t slice_nq = 1;
    int64_t slice_topk = sr.unity_topK_;
    TestableReduceHelper helper(srs,
                                /*plan=*/nullptr,
                                /*placeholder_group=*/nullptr,
                                &slice_nq,
                                &slice_topk,
                                /*slice_num=*/1,
                                /*trace_ctx=*/nullptr);

    auto indices = SortIndicesByNewDistances(new_distances);
    std::vector<float> expected_distances(new_distances.size());
    std::vector<int64_t> expected_offsets(initial_offsets.size());
    std::vector<int32_t> expected_elem_indices(initial_offsets.size());
    for (size_t i = 0; i < indices.size(); ++i) {
        expected_distances[i] = new_distances[indices[i]];
        expected_offsets[i] = initial_offsets[indices[i]];
        if (element_level) {
            expected_elem_indices[i] = initial_elem_indices[indices[i]];
        }
    }

    helper.ApplyRefinedOrderForOneNQ(&sr, 0, indices, new_distances);

    EXPECT_EQ(sr.distances_, expected_distances);
    EXPECT_EQ(sr.seg_offsets_, expected_offsets);
    if (element_level) {
        EXPECT_EQ(sr.element_indices_, expected_elem_indices);
    }
}

}  // namespace

// Regression: when coarse order and refined order already agree for every
// position, indices[i] == i for all i. Previous implementation skipped
// these slots, leaving coarse distances untouched.
TEST(ReduceApplyRefinedOrder, AllFixedPointsGetRefinedDistances) {
    RunApplyRefinedOrderCheck(/*coarse_distances=*/{0.9f, 0.5f, 0.1f},
                              /*initial_offsets=*/{10, 20, 30},
                              /*new_distances=*/{1.0f, 0.6f, 0.2f});
}

// Regression: the in-place cycle marks processed slots with
// indices[curr] = curr. The outer loop must not treat those as real
// fixed points and overwrite the value just written by the cycle.
TEST(ReduceApplyRefinedOrder, TwoElementSwap) {
    RunApplyRefinedOrderCheck(/*coarse_distances=*/{0.1f, 0.9f},
                              /*initial_offsets=*/{100, 200},
                              /*new_distances=*/{0.2f, 1.0f});
}

TEST(ReduceApplyRefinedOrder, ThreeElementRotation) {
    // new_distances sorts to indices = [1, 2, 0] — a single 3-cycle.
    RunApplyRefinedOrderCheck(/*coarse_distances=*/{0.5f, 0.9f, 0.3f},
                              /*initial_offsets=*/{1, 2, 3},
                              /*new_distances=*/{0.3f, 1.0f, 0.7f});
}

// 2-cycle plus a real fixed point in the middle.
TEST(ReduceApplyRefinedOrder, ReverseOrderOddLength) {
    RunApplyRefinedOrderCheck(/*coarse_distances=*/{0.1f, 0.5f, 0.9f},
                              /*initial_offsets=*/{10, 20, 30},
                              /*new_distances=*/{0.2f, 0.6f, 1.0f});
}

// Fixed point at position 0 plus a {1,2} swap — original bug left
// distances[0] as the coarse value.
TEST(ReduceApplyRefinedOrder, FixedPointMixedWithCycle) {
    // indices end up as [0, 2, 1].
    RunApplyRefinedOrderCheck(/*coarse_distances=*/{0.9f, 0.5f, 0.1f},
                              /*initial_offsets=*/{10, 20, 30},
                              /*new_distances=*/{1.0f, 0.2f, 0.6f});
}

TEST(ReduceApplyRefinedOrder, ElementLevelFollowsPermutation) {
    RunApplyRefinedOrderCheck(/*coarse_distances=*/{0.5f, 0.9f, 0.3f},
                              /*initial_offsets=*/{1, 2, 3},
                              /*new_distances=*/{0.3f, 1.0f, 0.7f},
                              /*element_level=*/true);
}

// Two disjoint cycles of different lengths in one call.
TEST(ReduceApplyRefinedOrder, MultipleDisjointCycles) {
    // indices = [3, 0, 4, 1, 2]: cycles (0 -> 3 -> 1 -> 0) and (2 -> 4 -> 2).
    RunApplyRefinedOrderCheck(
        /*coarse_distances=*/{0.9f, 0.7f, 0.5f, 0.3f, 0.1f},
        /*initial_offsets=*/{11, 22, 33, 44, 55},
        /*new_distances=*/{0.8f, 0.4f, 0.2f, 1.0f, 0.6f});
}

TEST(Indexing, IndexStatsEncryptionProjection) {
    for (const auto state : {std::optional<bool>{},
                             std::optional<bool>{false},
                             std::optional<bool>{true}}) {
        auto stats = index::IndexStats::New(16, {{"packed.v3", 32}}, state);
        milvus::ProtoLayout layout;
        stats->SerializeAt(&layout);
        const auto* wire = reinterpret_cast<const ::ProtoLayout*>(&layout);
        proto::cgo::IndexStats decoded;
        ASSERT_TRUE(decoded.ParseFromArray(wire->blob, wire->size));
        const auto expected =
            !state.has_value()
                ? proto::index::INDEX_ENCRYPTION_UNKNOWN
                : (*state ? proto::index::INDEX_ENCRYPTION_ENCRYPTED
                          : proto::index::INDEX_ENCRYPTION_PLAIN);
        EXPECT_EQ(decoded.encryption_state(), expected);
        ASSERT_EQ(decoded.serialized_index_infos_size(), 1);
        EXPECT_EQ(decoded.serialized_index_infos(0).file_name(), "packed.v3");
        EXPECT_EQ(decoded.mem_size(), 16);
    }
}
