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
#include <cstdint>
#include <future>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "futures/future_c.h"
#include "index/Meta.h"
#include "knowhere/comp/index_param.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
#include "query/Plan.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/search_segment_iterator_c.h"
#include "segcore/test_utils/ConsumerIndexTestUtils.h"
#include "test_utils/DataGen.h"
#include "test_utils/c_api_test_utils.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/storage_test_utils.h"

namespace milvus::segcore {
namespace {

CStatus
AwaitFuture(CFuture* future, void** out_ptr) {
    std::promise<void> ready;
    auto done = ready.get_future();
    future_register_ready_callback(
        future,
        [](CLockedGoMutex* state) {
            reinterpret_cast<std::promise<void>*>(state)->set_value();
        },
        reinterpret_cast<CLockedGoMutex*>(&ready));
    done.wait();
    CStatus status = future_leak_and_get(future, out_ptr);
    future_destroy(future);
    return status;
}

std::pair<SchemaPtr, std::unique_ptr<SegmentSealed>>
BuildIndexedHnswSegment(int64_t n,
                        int dim,
                        const std::vector<float>& vectors,
                        const std::vector<int64_t>& int64_vals,
                        const std::vector<int64_t>& pks,
                        bool load_index = true,
                        const std::string& metric = knowhere::metric::L2) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto tag_fid = schema->AddDebugField("tag", DataType::INT64);
    auto vec_fid = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, dim, metric);
    schema->set_primary_field_id(pk_fid);

    auto raw = DataGen(schema, n, 42);
    for (auto& fd : *raw.raw_->mutable_fields_data()) {
        if (fd.field_id() == pk_fid.get()) {
            auto* data = fd.mutable_scalars()->mutable_long_data();
            for (int64_t i = 0; i < n; ++i) {
                data->set_data(static_cast<int>(i), pks[i]);
            }
        } else if (fd.field_id() == tag_fid.get()) {
            auto* data = fd.mutable_scalars()->mutable_long_data();
            for (int64_t i = 0; i < n; ++i) {
                data->set_data(static_cast<int>(i), int64_vals[i]);
            }
        } else if (fd.field_id() == vec_fid.get()) {
            auto* data = fd.mutable_vectors()->mutable_float_vector();
            for (size_t i = 0; i < vectors.size(); ++i) {
                data->set_data(static_cast<int>(i), vectors[i]);
            }
        }
    }

    auto segment = CreateSealedWithFieldDataLoaded(schema, raw);
    if (load_index) {
        auto indexing = GenVecIndexing(
            n, dim, vectors.data(), knowhere::IndexEnum::INDEX_HNSW);
        LoadIndexInfo load_info{};
        load_info.field_id = vec_fid.get();
        SetTestIndexMetadata(
            load_info, *indexing, milvus::index::families::kVectorMem);
        load_info.index_params = GenIndexParams(indexing.get());
        load_info.index_params["metric_type"] = metric;
        load_info.index = CreateTestIndex("test_hnsw", std::move(indexing));
        segment->LoadIndex(load_info);
    }
    return {schema, std::move(segment)};
}

std::vector<float>
MakeDeterministicVectors(int64_t n, int dim, float base_offset = 0.0f) {
    std::vector<float> vecs(static_cast<size_t>(n) * dim, 0.0f);
    for (int64_t i = 0; i < n; ++i) {
        vecs[static_cast<size_t>(i) * dim] = base_offset + static_cast<float>(i);
    }
    return vecs;
}

TEST(SearchSegmentIteratorTest, FilteredMultiPullSurvivesPlanDeletion) {
    const int64_t n = 60;
    const int dim = 8;
    const int64_t topk = 12;
    const int64_t batch_size = 4;

    std::vector<int64_t> pks(n);
    std::vector<int64_t> tags(n);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = 1000 + i;
        tags[i] = i % 2;  // Keep even rows only.
    }
    auto vecs = MakeDeterministicVectors(n, dim);
    auto [schema, segment] = BuildIndexedHnswSegment(n, dim, vecs, tags, pks);

    ScopedSchemaHandle handle(*schema);
    auto plan_bytes = handle.ParseSearch(
        "tag == 0", "vec", topk, knowhere::metric::L2, "{\"ef\": 64}");
    auto plan = query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    plan->target_entries_.push_back(schema->get_field_id(FieldName("tag")));

    std::vector<float> query_vec(dim, 0.0f);
    auto ph_raw = CreatePlaceholderGroupFromBlob(1, dim, query_vec.data());
    auto ph =
        query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

    CTraceContext trace{};
    void* raw_iter = nullptr;
    auto open_status = AwaitFuture(
        AsyncOpenSearchSegmentIterator(trace,
                                       segment.get(),
                                       plan.get(),
                                       ph.get(),
                                       MAX_TIMESTAMP,
                                       0,
                                       0,
                                       0,
                                       false,
                                       topk,
                                       batch_size,
                                       5.0),
        &raw_iter);
    ASSERT_EQ(open_status.error_code, Success) << open_status.error_msg;
    ASSERT_NE(raw_iter, nullptr);

    // Destroy plan and placeholder group before any pull to verify ownership.
    ph.reset();
    plan.reset();

    std::vector<int64_t> got_pks;
    std::vector<float> got_scores;
    std::vector<int64_t> got_tags;
    int chunks = 0;
    int64_t all_search_count_sum = 0;

    while (true) {
        void* raw_chunk = nullptr;
        auto next_status = AwaitFuture(
            AsyncNextSearchSegmentIterator(trace, raw_iter, 0), &raw_chunk);
        ASSERT_EQ(next_status.error_code, Success) << next_status.error_msg;
        auto* chunk = static_cast<CSearchSegmentIteratorChunk*>(raw_chunk);
        ASSERT_NE(chunk, nullptr);
        if (chunk->eof) {
            DeleteSearchSegmentIteratorChunk(chunk);
            break;
        }
        ++chunks;
        if (chunks == 1) {
            EXPECT_TRUE(chunk->is_first_chunk);
            EXPECT_EQ(chunk->total_data_cnt, n);
        } else {
            EXPECT_FALSE(chunk->is_first_chunk);
            EXPECT_EQ(chunk->total_data_cnt, 0);
        }

        milvus::proto::schema::SearchResultData data;
        ASSERT_TRUE(data.ParseFromArray(chunk->proto.proto_blob,
                                        static_cast<int>(chunk->proto.proto_size)));
        ASSERT_EQ(data.num_queries(), 1);
        ASSERT_EQ(data.top_k(), topk);
        ASSERT_EQ(data.topks_size(), 1);
        const int count = static_cast<int>(data.topks(0));
        EXPECT_LE(count, batch_size);
        all_search_count_sum += data.all_search_count();
        ASSERT_EQ(data.ids().int_id().data_size(), count);
        ASSERT_EQ(data.scores_size(), count);
        ASSERT_EQ(data.fields_data_size(), 1);
        const auto& tag_field = data.fields_data(0).scalars().long_data();
        ASSERT_EQ(tag_field.data_size(), count);
        for (int i = 0; i < count; ++i) {
            got_pks.push_back(data.ids().int_id().data(i));
            got_scores.push_back(data.scores(i));
            got_tags.push_back(tag_field.data(i));
        }
        DeleteSearchSegmentIteratorChunk(chunk);
    }

    DeleteSearchSegmentIterator(raw_iter);

    EXPECT_EQ(chunks, 3);
    EXPECT_EQ(all_search_count_sum, n);
    ASSERT_EQ(got_pks.size(), static_cast<size_t>(topk));

    std::unordered_set<int64_t> seen;
    for (size_t i = 0; i < got_pks.size(); ++i) {
        EXPECT_TRUE(seen.insert(got_pks[i]).second) << "duplicate pk";
        EXPECT_EQ(got_tags[i], 0) << "filter violated";
        EXPECT_EQ((got_pks[i] - 1000) % 2, 0);
        if (i > 0) {
            EXPECT_TRUE(got_scores[i - 1] > got_scores[i] ||
                        (got_scores[i - 1] == got_scores[i] &&
                         got_pks[i - 1] < got_pks[i]))
                << "ordering broken at index " << i;
        }
    }
}

TEST(SearchSegmentIteratorTest, EarlyStopPullsOnlyInitialBudget) {
    const int64_t n = 80;
    const int dim = 8;
    const int64_t topk = 40;
    const int64_t batch_size = 5;

    std::vector<int64_t> pks(n);
    std::vector<int64_t> tags(n, 0);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = i + 1;
    }
    auto vecs = MakeDeterministicVectors(n, dim);
    auto [schema, segment] = BuildIndexedHnswSegment(n, dim, vecs, tags, pks);

    ScopedSchemaHandle handle(*schema);
    auto plan_bytes = handle.ParseSearch(
        "", "vec", topk, knowhere::metric::L2, "{\"ef\": 64}");
    auto plan = query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    std::vector<float> query_vec(dim, 0.0f);
    auto ph_raw = CreatePlaceholderGroupFromBlob(1, dim, query_vec.data());
    auto ph =
        query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

    CTraceContext trace{};
    void* raw_iter = nullptr;
    auto open_status = AwaitFuture(
        AsyncOpenSearchSegmentIterator(trace,
                                       segment.get(),
                                       plan.get(),
                                       ph.get(),
                                       MAX_TIMESTAMP,
                                       0,
                                       0,
                                       0,
                                       false,
                                       topk,
                                       batch_size,
                                       5.0),
        &raw_iter);
    ASSERT_EQ(open_status.error_code, Success) << open_status.error_msg;

    void* raw_chunk = nullptr;
    auto next_status = AwaitFuture(
        AsyncNextSearchSegmentIterator(trace, raw_iter, 0), &raw_chunk);
    ASSERT_EQ(next_status.error_code, Success) << next_status.error_msg;
    auto* chunk = static_cast<CSearchSegmentIteratorChunk*>(raw_chunk);
    ASSERT_FALSE(chunk->eof);
    // Pull 1 runs vector_search(k = batch_size) only.
    EXPECT_EQ(chunk->pulled_count, batch_size);
    DeleteSearchSegmentIteratorChunk(chunk);
    DeleteSearchSegmentIterator(raw_iter);
}

TEST(SearchSegmentIteratorTest, EqualDistanceTiesOrderedByPkAcrossChunks) {
    const int64_t n = 20;
    const int dim = 8;
    const int64_t topk = 10;
    const int64_t batch_size = 3;

    // 10 rows share identical vector (distance 0), inserted with descending PKs.
    std::vector<float> vecs(static_cast<size_t>(n) * dim, 0.0f);
    std::vector<int64_t> pks(n);
    std::vector<int64_t> tags(n, 0);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = 100 - i;
        if (i >= 10) {
            vecs[static_cast<size_t>(i) * dim] = static_cast<float>(i);
        }
    }
    auto [schema, segment] = BuildIndexedHnswSegment(n, dim, vecs, tags, pks);

    ScopedSchemaHandle handle(*schema);
    auto plan_bytes = handle.ParseSearch(
        "", "vec", topk, knowhere::metric::L2, "{\"ef\": 64}");
    auto plan = query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());

    std::vector<float> query_vec(dim, 0.0f);
    auto ph_raw = CreatePlaceholderGroupFromBlob(1, dim, query_vec.data());
    auto ph =
        query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

    CTraceContext trace{};
    void* raw_iter = nullptr;
    auto open_status = AwaitFuture(
        AsyncOpenSearchSegmentIterator(trace,
                                       segment.get(),
                                       plan.get(),
                                       ph.get(),
                                       MAX_TIMESTAMP,
                                       0,
                                       0,
                                       0,
                                       false,
                                       topk,
                                       batch_size,
                                       5.0),
        &raw_iter);
    ASSERT_EQ(open_status.error_code, Success) << open_status.error_msg;

    std::unordered_set<int64_t> seen_pks;
    int64_t total_hits = 0;
    while (true) {
        void* raw_chunk = nullptr;
        ASSERT_EQ(
            AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 0),
                        &raw_chunk)
                .error_code,
            Success);
        auto* chunk = static_cast<CSearchSegmentIteratorChunk*>(raw_chunk);
        if (chunk->eof) {
            DeleteSearchSegmentIteratorChunk(chunk);
            break;
        }
        milvus::proto::schema::SearchResultData data;
        ASSERT_TRUE(data.ParseFromArray(chunk->proto.proto_blob,
                                        static_cast<int>(chunk->proto.proto_size)));
        for (int i = 0; i < data.ids().int_id().data_size(); ++i) {
            EXPECT_FLOAT_EQ(data.scores(i), 0.0f);
            const int64_t pk = data.ids().int_id().data(i);
            EXPECT_TRUE(seen_pks.insert(pk).second) << "duplicate pk " << pk;
            if (i > 0) {
                EXPECT_LT(data.ids().int_id().data(i - 1), pk)
                    << "per-chunk equal-score ties must be ordered by PK ASC";
            }
            ++total_hits;
        }
        DeleteSearchSegmentIteratorChunk(chunk);
    }
    DeleteSearchSegmentIterator(raw_iter);

    ASSERT_EQ(total_hits, topk);
    for (int64_t i = 0; i < topk; ++i) {
        EXPECT_EQ(seen_pks.count(91 + i), 1u) << "missing tied pk " << (91 + i);
    }
}

TEST(SearchSegmentIteratorTest, AllFilteredEmitsOneEmptyMetadataChunk) {
    const int64_t n = 16;
    const int dim = 8;
    std::vector<int64_t> pks(n);
    std::vector<int64_t> tags(n, 1);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = i;
    }
    auto vecs = MakeDeterministicVectors(n, dim);
    auto [schema, segment] = BuildIndexedHnswSegment(n, dim, vecs, tags, pks);

    ScopedSchemaHandle handle(*schema);
    auto plan_bytes = handle.ParseSearch(
        "tag == 999", "vec", 5, knowhere::metric::L2, "{\"ef\": 32}");
    auto plan = query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    plan->target_entries_.push_back(schema->get_field_id(FieldName("tag")));

    std::vector<float> query_vec(dim, 0.0f);
    auto ph_raw = CreatePlaceholderGroupFromBlob(1, dim, query_vec.data());
    auto ph =
        query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

    CTraceContext trace{};
    void* raw_iter = nullptr;
    ASSERT_EQ(AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                         segment.get(),
                                                         plan.get(),
                                                         ph.get(),
                                                         MAX_TIMESTAMP,
                                                         0,
                                                         0,
                                                         0,
                                                         false,
                                                         5,
                                                         2,
                                                         5.0),
                          &raw_iter)
                  .error_code,
              Success);

    void* first_raw = nullptr;
    ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 0),
                          &first_raw)
                  .error_code,
              Success);
    auto* first = static_cast<CSearchSegmentIteratorChunk*>(first_raw);
    EXPECT_FALSE(first->eof);
    EXPECT_TRUE(first->is_first_chunk);
    milvus::proto::schema::SearchResultData data;
    ASSERT_TRUE(data.ParseFromArray(first->proto.proto_blob,
                                    static_cast<int>(first->proto.proto_size)));
    EXPECT_EQ(data.topks_size(), 1);
    EXPECT_EQ(data.topks(0), 0);
    EXPECT_EQ(data.all_search_count(), n);
    EXPECT_EQ(data.fields_data_size(), 1);
    DeleteSearchSegmentIteratorChunk(first);

    void* second_raw = nullptr;
    ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 0),
                          &second_raw)
                  .error_code,
              Success);
    auto* second = static_cast<CSearchSegmentIteratorChunk*>(second_raw);
    EXPECT_TRUE(second->eof);
    DeleteSearchSegmentIteratorChunk(second);
    DeleteSearchSegmentIterator(raw_iter);
}

TEST(SearchSegmentIteratorTest, UnindexedSucceedsAndRangeReturnsUnsupported) {
    const int64_t n = 16;
    const int dim = 8;
    std::vector<int64_t> pks(n);
    std::vector<int64_t> tags(n, 0);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = i;
    }
    auto vecs = MakeDeterministicVectors(n, dim);

    // 1. Unindexed sealed segment now succeeds via brute-force vector_search.
    auto [schema, unindexed] =
        BuildIndexedHnswSegment(n, dim, vecs, tags, pks, false);
    ScopedSchemaHandle handle(*schema);
    auto plan_bytes =
        handle.ParseSearch("", "vec", 5, knowhere::metric::L2, "{\"ef\": 16}");
    auto plan = query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    std::vector<float> q1(dim, 0.0f);
    auto ph1_raw = CreatePlaceholderGroupFromBlob(1, dim, q1.data());
    auto ph1 =
        query::ParsePlaceholderGroup(plan.get(), ph1_raw.SerializeAsString());

    CTraceContext trace{};
    void* raw_iter = nullptr;
    auto st = AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                         unindexed.get(),
                                                         plan.get(),
                                                         ph1.get(),
                                                         MAX_TIMESTAMP,
                                                         0,
                                                         0,
                                                         0,
                                                         false,
                                                         5,
                                                         2,
                                                         5.0),
                          &raw_iter);
    ASSERT_EQ(st.error_code, Success) << st.error_msg;
    ASSERT_NE(raw_iter, nullptr);

    std::vector<int64_t> got_pks;
    while (true) {
        void* raw_chunk = nullptr;
        ASSERT_EQ(
            AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 0),
                        &raw_chunk)
                .error_code,
            Success);
        auto* chunk = static_cast<CSearchSegmentIteratorChunk*>(raw_chunk);
        if (chunk->eof) {
            DeleteSearchSegmentIteratorChunk(chunk);
            break;
        }
        milvus::proto::schema::SearchResultData data;
        ASSERT_TRUE(data.ParseFromArray(chunk->proto.proto_blob,
                                        static_cast<int>(chunk->proto.proto_size)));
        for (int i = 0; i < data.ids().int_id().data_size(); ++i) {
            got_pks.push_back(data.ids().int_id().data(i));
        }
        DeleteSearchSegmentIteratorChunk(chunk);
    }
    DeleteSearchSegmentIterator(raw_iter);
    EXPECT_EQ(got_pks, (std::vector<int64_t>{0, 1, 2, 3, 4}));

    // 2. Unindexed segment with range search -> Unsupported (clean Batch fallback).
    auto range_plan_bytes = handle.ParseSearch(
        "", "vec", 5, knowhere::metric::L2, "{\"ef\": 16, \"radius\": 10.0}");
    auto range_plan = query::CreateSearchPlanByExpr(
        schema, range_plan_bytes.data(), range_plan_bytes.size());
    auto ph2 = query::ParsePlaceholderGroup(
        range_plan.get(), ph1_raw.SerializeAsString());
    raw_iter = nullptr;
    auto st2 = AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                          unindexed.get(),
                                                          range_plan.get(),
                                                          ph2.get(),
                                                          MAX_TIMESTAMP,
                                                          0,
                                                          0,
                                                          0,
                                                          false,
                                                          5,
                                                          2,
                                                          5.0),
                           &raw_iter);
    EXPECT_EQ(st2.error_code, Unsupported);
    EXPECT_EQ(raw_iter, nullptr);
    free(const_cast<char*>(st2.error_msg));
}

TEST(SearchSegmentIteratorTest, ProgressiveScaleFactorAndEfBump) {
    const int64_t n = 80;
    const int dim = 8;
    const int64_t plan_topk = 5;
    const int64_t full_topk = 18;
    const int64_t batch_size = 5;

    std::vector<int64_t> pks(n);
    std::vector<int64_t> tags(n, 0);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = 100 + i;
    }
    auto vecs = MakeDeterministicVectors(n, dim);
    auto [schema, segment] = BuildIndexedHnswSegment(n, dim, vecs, tags, pks);

    // Deliberately set initial ef=8 < full_topk=18 so follow-up pulls must bump ef.
    ScopedSchemaHandle handle(*schema);
    auto plan_bytes = handle.ParseSearch(
        "", "vec", plan_topk, knowhere::metric::L2, "{\"ef\": 8}");
    auto plan = query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    std::vector<float> query_vec(dim, 0.0f);
    auto ph_raw = CreatePlaceholderGroupFromBlob(1, dim, query_vec.data());
    auto ph =
        query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

    auto run_with_scale = [&](double scale_factor) {
        CTraceContext trace{};
        void* raw_iter = nullptr;
        auto st = AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                             segment.get(),
                                                             plan.get(),
                                                             ph.get(),
                                                             MAX_TIMESTAMP,
                                                             0,
                                                             0,
                                                             0,
                                                             false,
                                                             full_topk,
                                                             batch_size,
                                                             scale_factor),
                              &raw_iter);
        EXPECT_EQ(st.error_code, Success) << st.error_msg;
        std::vector<int64_t> pulls;
        std::unordered_set<int64_t> seen;
        while (true) {
            void* raw_chunk = nullptr;
            EXPECT_EQ(
                AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 0),
                            &raw_chunk)
                    .error_code,
                Success);
            auto* chunk = static_cast<CSearchSegmentIteratorChunk*>(raw_chunk);
            if (chunk->eof) {
                DeleteSearchSegmentIteratorChunk(chunk);
                break;
            }
            pulls.push_back(chunk->pulled_count);
            milvus::proto::schema::SearchResultData data;
            EXPECT_TRUE(
                data.ParseFromArray(chunk->proto.proto_blob,
                                    static_cast<int>(chunk->proto.proto_size)));
            EXPECT_EQ(data.top_k(), full_topk);
            for (int i = 0; i < data.ids().int_id().data_size(); ++i) {
                EXPECT_TRUE(seen.insert(data.ids().int_id().data(i)).second);
            }
            DeleteSearchSegmentIteratorChunk(chunk);
        }
        DeleteSearchSegmentIterator(raw_iter);
        EXPECT_EQ(static_cast<int64_t>(seen.size()), full_topk);
        return pulls;
    };

    // Without output fields, already-computed pending hits are emitted in full
    // without extra cached CGO round-trips:
    // scale_factor = 2.0: 5 -> 10 -> 18.
    EXPECT_EQ(run_with_scale(2.0), (std::vector<int64_t>{5, 10, 18}));
    // scale_factor = 1.0: 2-step collapse 5 -> 18.
    EXPECT_EQ(run_with_scale(1.0), (std::vector<int64_t>{5, 18}));

    // With an output field, lazy FillTargetEntry keeps chunks bounded by batch_size.
    plan->target_entries_.push_back(schema->get_field_id(FieldName("tag")));
    EXPECT_EQ(run_with_scale(2.0), (std::vector<int64_t>{5, 10, 18, 0}));
    EXPECT_EQ(run_with_scale(1.0), (std::vector<int64_t>{5, 18, 0, 0}));
}

TEST(SearchSegmentIteratorTest, MultiQueryBatchedPullAndSkip) {
    const int64_t n = 60;
    const int dim = 8;
    const int64_t nq = 3;
    const int64_t full_topk = 10;
    const int64_t batch_size = 4;

    std::vector<int64_t> pks(n);
    std::vector<int64_t> tags(n);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = 1000 + i;
        tags[i] = i % 2;  // Keep even rows only.
    }
    auto vecs = MakeDeterministicVectors(n, dim);
    auto [schema, segment] = BuildIndexedHnswSegment(n, dim, vecs, tags, pks);

    ScopedSchemaHandle handle(*schema);
    auto plan_bytes = handle.ParseSearch(
        "tag == 0", "vec", full_topk, knowhere::metric::L2, "{\"ef\": 64}");
    auto plan = query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    plan->target_entries_.push_back(schema->get_field_id(FieldName("tag")));

    // 3 distinct query vectors targeting start, middle, and end of the segment.
    std::vector<float> qvecs(static_cast<size_t>(nq) * dim, 0.0f);
    qvecs[0 * dim] = 0.0f;
    qvecs[1 * dim] = 30.0f;
    qvecs[2 * dim] = 58.0f;
    auto ph_raw = CreatePlaceholderGroupFromBlob(nq, dim, qvecs.data());
    auto ph =
        query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

    CTraceContext trace{};

    // Sub-case A: full drain across all 3 queries without skipping.
    {
        void* raw_iter = nullptr;
        auto st = AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                             segment.get(),
                                                             plan.get(),
                                                             ph.get(),
                                                             MAX_TIMESTAMP,
                                                             0,
                                                             0,
                                                             0,
                                                             false,
                                                             full_topk,
                                                             batch_size,
                                                             5.0),
                              &raw_iter);
        ASSERT_EQ(st.error_code, Success) << st.error_msg;

        std::vector<std::vector<int64_t>> got_pks(nq);
        std::vector<std::vector<float>> got_scores(nq);
        std::vector<int64_t> pulls;
        int64_t all_search_count_sum = 0;
        int chunk_idx = 0;
        while (true) {
            void* raw_chunk = nullptr;
            ASSERT_EQ(
                AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 0),
                            &raw_chunk)
                    .error_code,
                Success);
            auto* chunk = static_cast<CSearchSegmentIteratorChunk*>(raw_chunk);
            if (chunk->eof) {
                DeleteSearchSegmentIteratorChunk(chunk);
                break;
            }
            EXPECT_EQ(chunk->is_first_chunk, chunk_idx == 0);
            pulls.push_back(chunk->pulled_count);
            milvus::proto::schema::SearchResultData data;
            ASSERT_TRUE(
                data.ParseFromArray(chunk->proto.proto_blob,
                                    static_cast<int>(chunk->proto.proto_size)));
            ASSERT_EQ(data.num_queries(), nq);
            ASSERT_EQ(data.top_k(), full_topk);
            ASSERT_EQ(data.topks_size(), nq);
            all_search_count_sum += data.all_search_count();
            int pos = 0;
            for (int64_t q = 0; q < nq; ++q) {
                for (int64_t j = 0; j < data.topks(q); ++j) {
                    got_pks[q].push_back(data.ids().int_id().data(pos));
                    got_scores[q].push_back(data.scores(pos));
                    EXPECT_EQ(
                        data.fields_data(0).scalars().long_data().data(pos), 0);
                    ++pos;
                }
            }
            DeleteSearchSegmentIteratorChunk(chunk);
            ++chunk_idx;
        }
        DeleteSearchSegmentIterator(raw_iter);

        // Pull 1 batches all 3 queries (3*4=12); then each query expands once
        // (10) and serves remaining cached hits (0).
        EXPECT_EQ(pulls, (std::vector<int64_t>{12, 10, 0, 0, 10, 0, 0, 10, 0}));
        EXPECT_EQ(all_search_count_sum, n);
        for (int64_t q = 0; q < nq; ++q) {
            ASSERT_EQ(got_pks[q].size(), static_cast<size_t>(full_topk));
            std::unordered_set<int64_t> uniq(got_pks[q].begin(),
                                             got_pks[q].end());
            EXPECT_EQ(uniq.size(), static_cast<size_t>(full_topk));
            for (size_t i = 1; i < got_scores[q].size(); ++i) {
                EXPECT_GE(got_scores[q][i - 1], got_scores[q][i]);
            }
        }
        EXPECT_EQ(got_pks[0][0], 1000);
        EXPECT_EQ(got_pks[1][0], 1030);
        EXPECT_EQ(got_pks[2][0], 1058);
    }

    // Sub-case B: skip q0 and q1 via min_query_index without triggering Pull 2,
    // then expand skewed q2 to full_topk.
    {
        void* raw_iter = nullptr;
        auto st = AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                             segment.get(),
                                                             plan.get(),
                                                             ph.get(),
                                                             MAX_TIMESTAMP,
                                                             0,
                                                             0,
                                                             0,
                                                             false,
                                                             full_topk,
                                                             batch_size,
                                                             5.0),
                              &raw_iter);
        ASSERT_EQ(st.error_code, Success) << st.error_msg;

        auto pull_next = [&](int64_t min_q) {
            void* raw_chunk = nullptr;
            EXPECT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(
                                      trace, raw_iter, min_q),
                                  &raw_chunk)
                          .error_code,
                      Success);
            return static_cast<CSearchSegmentIteratorChunk*>(raw_chunk);
        };

        // Chunk 1 (min_q=0): batched Pull 1 (12 hits), emits 4 for q0.
        auto* c1 = pull_next(0);
        EXPECT_FALSE(c1->eof);
        EXPECT_EQ(c1->pulled_count, 12);
        milvus::proto::schema::SearchResultData d1;
        ASSERT_TRUE(d1.ParseFromArray(c1->proto.proto_blob,
                                      static_cast<int>(c1->proto.proto_size)));
        EXPECT_EQ(d1.topks(0), 4);
        EXPECT_EQ(d1.topks(1), 0);
        EXPECT_EQ(d1.topks(2), 0);
        DeleteSearchSegmentIteratorChunk(c1);

        // Chunk 2 (min_q=1): skips q0 Pull 2 completely, serves cached q1.
        auto* c2 = pull_next(1);
        EXPECT_FALSE(c2->eof);
        EXPECT_EQ(c2->pulled_count, 0);
        milvus::proto::schema::SearchResultData d2;
        ASSERT_TRUE(d2.ParseFromArray(c2->proto.proto_blob,
                                      static_cast<int>(c2->proto.proto_size)));
        EXPECT_EQ(d2.topks(0), 0);
        EXPECT_EQ(d2.topks(1), 4);
        EXPECT_EQ(d2.topks(2), 0);
        DeleteSearchSegmentIteratorChunk(c2);

        // Chunk 3 (min_q=2): skips q1 Pull 2 completely, serves cached q2.
        auto* c3 = pull_next(2);
        EXPECT_FALSE(c3->eof);
        EXPECT_EQ(c3->pulled_count, 0);
        milvus::proto::schema::SearchResultData d3;
        ASSERT_TRUE(d3.ParseFromArray(c3->proto.proto_blob,
                                      static_cast<int>(c3->proto.proto_size)));
        EXPECT_EQ(d3.topks(0), 0);
        EXPECT_EQ(d3.topks(1), 0);
        EXPECT_EQ(d3.topks(2), 4);
        DeleteSearchSegmentIteratorChunk(c3);

        // Chunk 4 (min_q=2): q2 expands via Pull 2 (10), emits 4 more hits.
        auto* c4 = pull_next(2);
        EXPECT_FALSE(c4->eof);
        EXPECT_EQ(c4->pulled_count, 10);
        milvus::proto::schema::SearchResultData d4;
        ASSERT_TRUE(d4.ParseFromArray(c4->proto.proto_blob,
                                      static_cast<int>(c4->proto.proto_size)));
        EXPECT_EQ(d4.topks(2), 4);
        DeleteSearchSegmentIteratorChunk(c4);

        // Chunk 5 (min_q=2): remaining 2 cached hits for q2.
        auto* c5 = pull_next(2);
        EXPECT_FALSE(c5->eof);
        EXPECT_EQ(c5->pulled_count, 0);
        milvus::proto::schema::SearchResultData d5;
        ASSERT_TRUE(d5.ParseFromArray(c5->proto.proto_blob,
                                      static_cast<int>(c5->proto.proto_size)));
        EXPECT_EQ(d5.topks(2), 2);
        DeleteSearchSegmentIteratorChunk(c5);

        // Chunk 6: EOF.
        auto* c6 = pull_next(2);
        EXPECT_TRUE(c6->eof);
        DeleteSearchSegmentIteratorChunk(c6);
        DeleteSearchSegmentIterator(raw_iter);
    }
}

TEST(SearchSegmentIteratorTest, MultiQueryAllFilteredEmitsEmptyMetadataChunk) {
    const int64_t n = 16;
    const int dim = 8;
    const int64_t nq = 3;
    std::vector<int64_t> pks(n);
    std::vector<int64_t> tags(n, 1);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = i;
    }
    auto vecs = MakeDeterministicVectors(n, dim);
    auto [schema, segment] = BuildIndexedHnswSegment(n, dim, vecs, tags, pks);

    ScopedSchemaHandle handle(*schema);
    auto plan_bytes = handle.ParseSearch(
        "tag == 999", "vec", 5, knowhere::metric::L2, "{\"ef\": 32}");
    auto plan = query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    std::vector<float> qvecs(static_cast<size_t>(nq) * dim, 0.0f);
    auto ph_raw = CreatePlaceholderGroupFromBlob(nq, dim, qvecs.data());
    auto ph =
        query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

    CTraceContext trace{};
    void* raw_iter = nullptr;
    ASSERT_EQ(AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                         segment.get(),
                                                         plan.get(),
                                                         ph.get(),
                                                         MAX_TIMESTAMP,
                                                         0,
                                                         0,
                                                         0,
                                                         false,
                                                         5,
                                                         2,
                                                         5.0),
                          &raw_iter)
                  .error_code,
              Success);

    void* first_raw = nullptr;
    ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 0),
                          &first_raw)
                  .error_code,
              Success);
    auto* first = static_cast<CSearchSegmentIteratorChunk*>(first_raw);
    EXPECT_FALSE(first->eof);
    EXPECT_TRUE(first->is_first_chunk);
    milvus::proto::schema::SearchResultData data;
    ASSERT_TRUE(data.ParseFromArray(first->proto.proto_blob,
                                    static_cast<int>(first->proto.proto_size)));
    EXPECT_EQ(data.num_queries(), nq);
    ASSERT_EQ(data.topks_size(), nq);
    for (int64_t q = 0; q < nq; ++q) {
        EXPECT_EQ(data.topks(q), 0);
    }
    EXPECT_EQ(data.all_search_count(), n);
    DeleteSearchSegmentIteratorChunk(first);

    void* second_raw = nullptr;
    ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 0),
                          &second_raw)
                  .error_code,
              Success);
    auto* second = static_cast<CSearchSegmentIteratorChunk*>(second_raw);
    EXPECT_TRUE(second->eof);
    DeleteSearchSegmentIteratorChunk(second);
    DeleteSearchSegmentIterator(raw_iter);
}

TEST(SearchSegmentIteratorTest, GroupByNonStrictAndStrictSingleHit) {
    const int64_t n = 48;
    const int dim = 8;
    std::vector<int64_t> pks(n);
    std::vector<int64_t> groups(n);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = 1000 + i;
        // Cluster consecutive closest vectors into groups of 3 so non-strict
        // group_size=2 exercises per-group capping (2 hits for groups 0..2,
        // then stops on the first hit of group 3 -> 7 hits total).
        groups[i] = i / 3;
    }
    auto vecs = MakeDeterministicVectors(n, dim);
    auto [schema, segment] = BuildIndexedHnswSegment(n, dim, vecs, groups, pks);

    const auto tag_fid = schema->get_field_id(FieldName("tag"));
    const auto vec_fid = schema->get_field_id(FieldName("vec"));

    auto make_gb_plan = [&](int64_t topk,
                            int64_t group_size,
                            bool strict_group_size,
                            bool with_output_field) {
        milvus::proto::plan::PlanNode plan_node;
        auto* anns = plan_node.mutable_vector_anns();
        anns->set_vector_type(milvus::proto::plan::VectorType::FloatVector);
        anns->set_placeholder_tag("$0");
        anns->set_field_id(vec_fid.get());
        auto* qi = anns->mutable_query_info();
        qi->set_topk(topk);
        qi->set_metric_type(knowhere::metric::L2);
        qi->set_search_params("{\"ef\": 64}");
        qi->set_round_decimal(-1);
        qi->set_group_by_field_id(tag_fid.get());
        qi->set_group_size(group_size);
        qi->set_strict_group_size(strict_group_size);
        if (with_output_field) {
            plan_node.add_output_field_ids(tag_fid.get());
        }
        std::string serialized;
        EXPECT_TRUE(plan_node.SerializeToString(&serialized));
        return query::CreateSearchPlanByExpr(
            schema, serialized.data(), serialized.size());
    };

    std::vector<float> qvec(dim, 0.0f);
    auto ph_raw = CreatePlaceholderGroupFromBlob(1, dim, qvec.data());

    // 1) Non-strict group_size = 2, topk = 4, batch_size = 3, with output field.
    //    Compare directly against Batch Search on the same segment & plan.
    {
        auto plan = make_gb_plan(4, 2, false, true);
        auto ph =
            query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());
        auto batch_res = segment->Search(plan.get(), ph.get(), MAX_TIMESTAMP);
        std::vector<int64_t> batch_offsets;
        for (auto off : batch_res->seg_offsets_) {
            if (off >= 0 && off != INVALID_SEG_OFFSET) {
                batch_offsets.push_back(off);
            }
        }
        ASSERT_EQ(batch_offsets.size(), 7u);

        CTraceContext trace{};
        void* raw_iter = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                             segment.get(),
                                                             plan.get(),
                                                             ph.get(),
                                                             MAX_TIMESTAMP,
                                                             0,
                                                             0,
                                                             0,
                                                             false,
                                                             4,
                                                             3,
                                                             5.0),
                              &raw_iter)
                      .error_code,
                  Success);

        std::vector<int64_t> got_pks;
        std::vector<int64_t> got_groups;
        std::vector<int64_t> got_field_vals;
        int chunks = 0;
        while (true) {
            void* c_raw = nullptr;
            ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(
                                      trace, raw_iter, 0),
                                  &c_raw)
                          .error_code,
                      Success);
            auto* c = static_cast<CSearchSegmentIteratorChunk*>(c_raw);
            if (c->eof) {
                DeleteSearchSegmentIteratorChunk(c);
                break;
            }
            ++chunks;
            milvus::proto::schema::SearchResultData data;
            ASSERT_TRUE(data.ParseFromArray(
                c->proto.proto_blob, static_cast<int>(c->proto.proto_size)));
            EXPECT_EQ(data.num_queries(), 1);
            ASSERT_EQ(data.group_by_field_values_size(), 1);
            ASSERT_EQ(data.fields_data_size(), 1);
            const auto& ids = data.ids().int_id().data();
            const auto& gb =
                data.group_by_field_values(0).scalars().long_data().data();
            const auto& fd = data.fields_data(0).scalars().long_data().data();
            ASSERT_EQ(ids.size(), gb.size());
            ASSERT_EQ(ids.size(), fd.size());
            EXPECT_LE(ids.size(), 3);
            for (int i = 0; i < ids.size(); ++i) {
                got_pks.push_back(ids.Get(i));
                got_groups.push_back(gb.Get(i));
                got_field_vals.push_back(fd.Get(i));
            }
            DeleteSearchSegmentIteratorChunk(c);
        }
        DeleteSearchSegmentIterator(raw_iter);

        EXPECT_GE(chunks, 3);
        EXPECT_EQ(got_pks.size(), batch_offsets.size());
        EXPECT_EQ(got_groups, got_field_vals);
        std::unordered_map<int64_t, int> group_counts;
        for (auto g : got_groups) {
            group_counts[g]++;
        }
        EXPECT_EQ(group_counts.size(), 4u);
        for (const auto& [g, cnt] : group_counts) {
            EXPECT_LE(cnt, 2);
        }
    }

    // 2) strict_group_size = true with group_size = 1 is supported.
    {
        auto plan = make_gb_plan(5, 1, true, false);
        auto ph =
            query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());
        CTraceContext trace{};
        void* raw_iter = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                             segment.get(),
                                                             plan.get(),
                                                             ph.get(),
                                                             MAX_TIMESTAMP,
                                                             0,
                                                             0,
                                                             0,
                                                             false,
                                                             5,
                                                             2,
                                                             5.0),
                              &raw_iter)
                      .error_code,
                  Success);

        std::unordered_set<int64_t> groups_seen;
        while (true) {
            void* c_raw = nullptr;
            ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(
                                      trace, raw_iter, 0),
                                  &c_raw)
                          .error_code,
                      Success);
            auto* c = static_cast<CSearchSegmentIteratorChunk*>(c_raw);
            if (c->eof) {
                DeleteSearchSegmentIteratorChunk(c);
                break;
            }
            milvus::proto::schema::SearchResultData data;
            ASSERT_TRUE(data.ParseFromArray(
                c->proto.proto_blob, static_cast<int>(c->proto.proto_size)));
            const auto& gb =
                data.group_by_field_values(0).scalars().long_data().data();
            for (int i = 0; i < gb.size(); ++i) {
                EXPECT_TRUE(groups_seen.insert(gb.Get(i)).second);
            }
            DeleteSearchSegmentIteratorChunk(c);
        }
        DeleteSearchSegmentIterator(raw_iter);
        EXPECT_EQ(groups_seen.size(), 5u);
    }

    // 3) strict_group_size = true with group_size = 2 returns Unsupported.
    {
        auto plan = make_gb_plan(4, 2, true, false);
        auto ph =
            query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());
        CTraceContext trace{};
        void* raw_iter = nullptr;
        auto status = AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                                 segment.get(),
                                                                 plan.get(),
                                                                 ph.get(),
                                                                 MAX_TIMESTAMP,
                                                                 0,
                                                                 0,
                                                                 0,
                                                                 false,
                                                                 4,
                                                                 2,
                                                                 5.0),
                                  &raw_iter);
        EXPECT_EQ(status.error_code, Unsupported);
        EXPECT_EQ(raw_iter, nullptr);
    }
}

TEST(SearchSegmentIteratorTest, GroupByUnindexedReturnsUnsupported) {
    const int64_t n = 16;
    const int dim = 8;
    std::vector<int64_t> pks(n);
    std::vector<int64_t> groups(n);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = i;
        groups[i] = i % 4;
    }
    auto vecs = MakeDeterministicVectors(n, dim);
    auto [schema, segment] =
        BuildIndexedHnswSegment(n, dim, vecs, groups, pks, /*load_index=*/false);

    const auto tag_fid = schema->get_field_id(FieldName("tag"));
    const auto vec_fid = schema->get_field_id(FieldName("vec"));
    milvus::proto::plan::PlanNode plan_node;
    auto* anns = plan_node.mutable_vector_anns();
    anns->set_vector_type(milvus::proto::plan::VectorType::FloatVector);
    anns->set_placeholder_tag("$0");
    anns->set_field_id(vec_fid.get());
    auto* qi = anns->mutable_query_info();
    qi->set_topk(3);
    qi->set_metric_type(knowhere::metric::L2);
    qi->set_search_params("{\"ef\": 32}");
    qi->set_round_decimal(-1);
    qi->set_group_by_field_id(tag_fid.get());
    qi->set_group_size(1);
    std::string serialized;
    ASSERT_TRUE(plan_node.SerializeToString(&serialized));
    auto plan = query::CreateSearchPlanByExpr(
        schema, serialized.data(), serialized.size());

    std::vector<float> qvec(dim, 0.0f);
    auto ph_raw = CreatePlaceholderGroupFromBlob(1, dim, qvec.data());
    auto ph =
        query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

    CTraceContext trace{};
    void* raw_iter = nullptr;
    auto status = AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                             segment.get(),
                                                             plan.get(),
                                                             ph.get(),
                                                             MAX_TIMESTAMP,
                                                             0,
                                                             0,
                                                             0,
                                                             false,
                                                             3,
                                                             2,
                                                             5.0),
                              &raw_iter);
    EXPECT_EQ(status.error_code, Unsupported);
    EXPECT_EQ(raw_iter, nullptr);
}

TEST(SearchSegmentIteratorTest, RangeSearchWideTightAnnulusAndMultiQuery) {
    const int64_t n = 48;
    const int dim = 8;
    std::vector<int64_t> pks(n);
    std::vector<int64_t> tags(n);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = 2000 + i;
        tags[i] = 500 + i;
    }
    // Vector i sits at [i, 0, ...], so L2 squared distance to origin is i*i.
    auto vecs = MakeDeterministicVectors(n, dim);
    auto [schema, segment] = BuildIndexedHnswSegment(n, dim, vecs, tags, pks);
    const auto tag_fid = schema->get_field_id(FieldName("tag"));

    ScopedSchemaHandle handle(*schema);
    std::vector<float> qvec(dim, 0.0f);
    auto ph_raw = CreatePlaceholderGroupFromBlob(1, dim, qvec.data());

    auto run_range = [&](const std::string& params_json,
                         int64_t topk,
                         int64_t batch_size,
                         bool with_output_field,
                         int* out_chunks,
                         int64_t* out_pulled) {
        auto plan_bytes = handle.ParseSearch(
            "", "vec", topk, knowhere::metric::L2, params_json);
        auto plan = query::CreateSearchPlanByExpr(
            schema, plan_bytes.data(), plan_bytes.size());
        if (with_output_field) {
            plan->target_entries_.push_back(tag_fid);
        }
        auto ph =
            query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());
        CTraceContext trace{};
        void* raw_iter = nullptr;
        auto st = AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                             segment.get(),
                                                             plan.get(),
                                                             ph.get(),
                                                             MAX_TIMESTAMP,
                                                             0,
                                                             0,
                                                             0,
                                                             false,
                                                             topk,
                                                             batch_size,
                                                             5.0),
                              &raw_iter);
        EXPECT_EQ(st.error_code, Success);
        std::vector<int64_t> got_pks;
        int chunks = 0;
        int64_t pulled = 0;
        while (true) {
            void* c_raw = nullptr;
            EXPECT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(
                                      trace, raw_iter, 0),
                                  &c_raw)
                          .error_code,
                      Success);
            auto* c = static_cast<CSearchSegmentIteratorChunk*>(c_raw);
            pulled += c->pulled_count;
            if (c->eof) {
                DeleteSearchSegmentIteratorChunk(c);
                break;
            }
            ++chunks;
            milvus::proto::schema::SearchResultData data;
            EXPECT_TRUE(data.ParseFromArray(
                c->proto.proto_blob, static_cast<int>(c->proto.proto_size)));
            const auto& ids = data.ids().int_id().data();
            EXPECT_LE(ids.size(), batch_size);
            if (with_output_field && ids.size() > 0) {
                EXPECT_EQ(data.fields_data_size(), 1);
                const auto& fd =
                    data.fields_data(0).scalars().long_data().data();
                EXPECT_EQ(fd.size(), ids.size());
                for (int i = 0; i < ids.size(); ++i) {
                    EXPECT_EQ(fd.Get(i), 500 + (ids.Get(i) - 2000));
                }
            }
            for (int i = 0; i < ids.size(); ++i) {
                got_pks.push_back(ids.Get(i));
            }
            DeleteSearchSegmentIteratorChunk(c);
        }
        DeleteSearchSegmentIterator(raw_iter);
        if (out_chunks != nullptr) {
            *out_chunks = chunks;
        }
        if (out_pulled != nullptr) {
            *out_pulled = pulled;
        }
        return got_pks;
    };

    // 1) Wide radius (radius=1000 -> 32 rows in range), topk=6, batch_size=2:
    //    must stop early at 6 hits across 3 chunks with output fields.
    {
        int chunks = 0;
        int64_t pulled = 0;
        auto got = run_range("{\"ef\": 64, \"radius\": 1000.0}",
                             6,
                             2,
                             true,
                             &chunks,
                             &pulled);
        EXPECT_EQ(chunks, 3);
        EXPECT_EQ(got, (std::vector<int64_t>{2000, 2001, 2002, 2003, 2004, 2005}));
        EXPECT_LE(pulled, 10);
    }

    // 2) Tight radius (radius=10.0 -> i=0,1,2,3 with dist=0,1,4,9 < 10):
    //    both unordered (default) and ordered (page_retain_order=true) match.
    for (const std::string& params : {
             std::string("{\"ef\": 64, \"radius\": 10.0}"),
             std::string(
                 "{\"ef\": 64, \"radius\": 10.0, \"page_retain_order\": true}"),
         }) {
        auto got = run_range(params, 10, 2, false, nullptr, nullptr);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, (std::vector<int64_t>{2000, 2001, 2002, 2003}));
    }

    // 3) Annulus (range_filter=4.0 inclusive, radius=30.0 exclusive ->
    //    i=2,3,4,5 with dist=4,9,16,25).
    {
        auto got = run_range(
            "{\"ef\": 64, \"range_filter\": 4.0, \"radius\": 30.0}",
            10,
            2,
            false,
            nullptr,
            nullptr);
        std::sort(got.begin(), got.end());
        EXPECT_EQ(got, (std::vector<int64_t>{2002, 2003, 2004, 2005}));
    }

    // 4) Empty range (radius=0.0 for L2 -> no dist < 0.0) emits empty metadata
    //    chunk then EOF.
    {
        int chunks = 0;
        auto got = run_range("{\"ef\": 64, \"radius\": 0.0}",
                             5,
                             2,
                             false,
                             &chunks,
                             nullptr);
        EXPECT_EQ(chunks, 1);
        EXPECT_TRUE(got.empty());
    }

    // 5) Multi-query (nq=3) + SkipToQuery(2) skips q1 cleanly.
    {
        auto plan_bytes = handle.ParseSearch(
            "", "vec", 4, knowhere::metric::L2, "{\"ef\": 64, \"radius\": 100.0}");
        auto plan = query::CreateSearchPlanByExpr(
            schema, plan_bytes.data(), plan_bytes.size());
        std::vector<float> qvecs(3 * dim, 0.0f);
        qvecs[0] = 0.0f;
        qvecs[dim] = 10.0f;
        qvecs[2 * dim] = 20.0f;
        auto multi_ph_raw = CreatePlaceholderGroupFromBlob(3, dim, qvecs.data());
        auto multi_ph = query::ParsePlaceholderGroup(
            plan.get(), multi_ph_raw.SerializeAsString());

        CTraceContext trace{};
        void* raw_iter = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                             segment.get(),
                                                             plan.get(),
                                                             multi_ph.get(),
                                                             MAX_TIMESTAMP,
                                                             0,
                                                             0,
                                                             0,
                                                             false,
                                                             4,
                                                             2,
                                                             5.0),
                              &raw_iter)
                      .error_code,
                  Success);

        // Pull q0 chunk 1 (2 hits), then skip straight to q2.
        void* c1_raw = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 0),
                              &c1_raw)
                      .error_code,
                  Success);
        auto* c1 = static_cast<CSearchSegmentIteratorChunk*>(c1_raw);
        milvus::proto::schema::SearchResultData d1;
        ASSERT_TRUE(d1.ParseFromArray(c1->proto.proto_blob,
                                      static_cast<int>(c1->proto.proto_size)));
        EXPECT_EQ(d1.topks(0), 2);
        EXPECT_EQ(d1.topks(1), 0);
        EXPECT_EQ(d1.topks(2), 0);
        DeleteSearchSegmentIteratorChunk(c1);

        void* c2_raw = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 2),
                              &c2_raw)
                      .error_code,
                  Success);
        auto* c2 = static_cast<CSearchSegmentIteratorChunk*>(c2_raw);
        milvus::proto::schema::SearchResultData d2;
        ASSERT_TRUE(d2.ParseFromArray(c2->proto.proto_blob,
                                      static_cast<int>(c2->proto.proto_size)));
        EXPECT_EQ(d2.topks(0), 0);
        EXPECT_EQ(d2.topks(1), 0);
        EXPECT_EQ(d2.topks(2), 2);
        EXPECT_EQ(d2.ids().int_id().data(0), 2020);
        DeleteSearchSegmentIteratorChunk(c2);

        DeleteSearchSegmentIterator(raw_iter);
    }
}

TEST(SearchSegmentIteratorTest,
     IterativeFilterSelectiveEmptyNullableAndMultiQuery) {
    const int64_t n = 48;
    const int dim = 8;
    std::vector<int64_t> pks(n);
    std::vector<int64_t> tags(n);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = 3000 + i;
        tags[i] = i;
    }
    auto vecs = MakeDeterministicVectors(n, dim);
    auto [schema, segment] = BuildIndexedHnswSegment(n, dim, vecs, tags, pks);
    const auto tag_fid = schema->get_field_id(FieldName("tag"));

    ScopedSchemaHandle handle(*schema);
    std::vector<float> qvec(dim, 0.0f);
    auto ph_raw = CreatePlaceholderGroupFromBlob(1, dim, qvec.data());

    // 1) Selective iterative filter with output fields: compare directly
    //    against Batch segment->Search on the same plan & segment.
    {
        auto plan_bytes = handle.ParseSearch(
            "tag >= 10 && tag % 3 == 0",
            "vec",
            6,
            knowhere::metric::L2,
            "{\"ef\": 64, \"hints\": \"iterative_filter\"}");
        auto plan = query::CreateSearchPlanByExpr(
            schema, plan_bytes.data(), plan_bytes.size());
        ASSERT_TRUE(plan->plan_node_->search_info_.iterative_filter_execution);
        plan->target_entries_.push_back(tag_fid);
        auto ph =
            query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

        auto batch_res = segment->Search(plan.get(), ph.get(), MAX_TIMESTAMP);
        std::vector<int64_t> batch_pks;
        for (auto off : batch_res->seg_offsets_) {
            if (off >= 0 && off != INVALID_SEG_OFFSET) {
                batch_pks.push_back(3000 + off);
            }
        }
        // Matching rows from origin: 12, 15, 18, 21, 24, 27.
        ASSERT_EQ(batch_pks,
                  (std::vector<int64_t>{3012, 3015, 3018, 3021, 3024, 3027}));

        CTraceContext trace{};
        void* raw_iter = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                             segment.get(),
                                                             plan.get(),
                                                             ph.get(),
                                                             MAX_TIMESTAMP,
                                                             0,
                                                             0,
                                                             0,
                                                             false,
                                                             6,
                                                             2,
                                                             5.0),
                              &raw_iter)
                      .error_code,
                  Success);

        std::vector<int64_t> got_pks;
        int chunks = 0;
        int64_t pulled = 0;
        while (true) {
            void* c_raw = nullptr;
            ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(
                                      trace, raw_iter, 0),
                                  &c_raw)
                          .error_code,
                      Success);
            auto* c = static_cast<CSearchSegmentIteratorChunk*>(c_raw);
            pulled += c->pulled_count;
            if (c->eof) {
                DeleteSearchSegmentIteratorChunk(c);
                break;
            }
            ++chunks;
            milvus::proto::schema::SearchResultData data;
            ASSERT_TRUE(data.ParseFromArray(
                c->proto.proto_blob, static_cast<int>(c->proto.proto_size)));
            const auto& ids = data.ids().int_id().data();
            EXPECT_EQ(ids.size(), 2);
            ASSERT_EQ(data.fields_data_size(), 1);
            const auto& fd = data.fields_data(0).scalars().long_data().data();
            ASSERT_EQ(fd.size(), ids.size());
            for (int i = 0; i < ids.size(); ++i) {
                EXPECT_EQ(fd.Get(i), ids.Get(i) - 3000);
                got_pks.push_back(ids.Get(i));
            }
            DeleteSearchSegmentIteratorChunk(c);
        }
        DeleteSearchSegmentIterator(raw_iter);
        EXPECT_EQ(chunks, 3);
        std::sort(got_pks.begin(), got_pks.end());
        EXPECT_EQ(got_pks, batch_pks);
        EXPECT_LT(pulled, n);
    }

    // 2) Unsatisfiable iterative filter emits 1 empty metadata chunk then EOF.
    {
        auto plan_bytes = handle.ParseSearch(
            "tag > 10000",
            "vec",
            5,
            knowhere::metric::L2,
            "{\"ef\": 64, \"hints\": \"iterative_filter\"}");
        auto plan = query::CreateSearchPlanByExpr(
            schema, plan_bytes.data(), plan_bytes.size());
        auto ph =
            query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

        CTraceContext trace{};
        void* raw_iter = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                             segment.get(),
                                                             plan.get(),
                                                             ph.get(),
                                                             MAX_TIMESTAMP,
                                                             0,
                                                             0,
                                                             0,
                                                             false,
                                                             5,
                                                             2,
                                                             5.0),
                              &raw_iter)
                      .error_code,
                  Success);

        void* c1_raw = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 0),
                              &c1_raw)
                      .error_code,
                  Success);
        auto* c1 = static_cast<CSearchSegmentIteratorChunk*>(c1_raw);
        EXPECT_FALSE(c1->eof);
        EXPECT_TRUE(c1->is_first_chunk);
        milvus::proto::schema::SearchResultData d1;
        ASSERT_TRUE(d1.ParseFromArray(c1->proto.proto_blob,
                                      static_cast<int>(c1->proto.proto_size)));
        EXPECT_EQ(d1.ids().int_id().data_size(), 0);
        DeleteSearchSegmentIteratorChunk(c1);

        void* c2_raw = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 0),
                              &c2_raw)
                      .error_code,
                  Success);
        auto* c2 = static_cast<CSearchSegmentIteratorChunk*>(c2_raw);
        EXPECT_TRUE(c2->eof);
        DeleteSearchSegmentIteratorChunk(c2);
        DeleteSearchSegmentIterator(raw_iter);
    }

    // 3) Multi-query (nq=3) + SkipToQuery(2) skips q1 cleanly.
    {
        auto plan_bytes = handle.ParseSearch(
            "tag % 2 == 0",
            "vec",
            4,
            knowhere::metric::L2,
            "{\"ef\": 64}",
            -1,
            "iterative_filter");
        auto plan = query::CreateSearchPlanByExpr(
            schema, plan_bytes.data(), plan_bytes.size());
        ASSERT_TRUE(plan->plan_node_->search_info_.iterative_filter_execution);
        std::vector<float> qvecs(3 * dim, 0.0f);
        qvecs[0] = 0.0f;
        qvecs[dim] = 10.0f;
        qvecs[2 * dim] = 20.0f;
        auto multi_ph_raw = CreatePlaceholderGroupFromBlob(3, dim, qvecs.data());
        auto multi_ph = query::ParsePlaceholderGroup(
            plan.get(), multi_ph_raw.SerializeAsString());

        CTraceContext trace{};
        void* raw_iter = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                             segment.get(),
                                                             plan.get(),
                                                             multi_ph.get(),
                                                             MAX_TIMESTAMP,
                                                             0,
                                                             0,
                                                             0,
                                                             false,
                                                             4,
                                                             2,
                                                             5.0),
                              &raw_iter)
                      .error_code,
                  Success);

        void* c1_raw = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 0),
                              &c1_raw)
                      .error_code,
                  Success);
        auto* c1 = static_cast<CSearchSegmentIteratorChunk*>(c1_raw);
        milvus::proto::schema::SearchResultData d1;
        ASSERT_TRUE(d1.ParseFromArray(c1->proto.proto_blob,
                                      static_cast<int>(c1->proto.proto_size)));
        EXPECT_EQ(d1.topks(0), 2);
        EXPECT_EQ(d1.topks(1), 0);
        EXPECT_EQ(d1.topks(2), 0);
        for (int i = 0; i < d1.ids().int_id().data_size(); ++i) {
            EXPECT_EQ((d1.ids().int_id().data(i) - 3000) % 2, 0);
        }
        DeleteSearchSegmentIteratorChunk(c1);

        void* c2_raw = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 2),
                              &c2_raw)
                      .error_code,
                  Success);
        auto* c2 = static_cast<CSearchSegmentIteratorChunk*>(c2_raw);
        milvus::proto::schema::SearchResultData d2;
        ASSERT_TRUE(d2.ParseFromArray(c2->proto.proto_blob,
                                      static_cast<int>(c2->proto.proto_size)));
        EXPECT_EQ(d2.topks(0), 0);
        EXPECT_EQ(d2.topks(1), 0);
        EXPECT_EQ(d2.topks(2), 2);
        EXPECT_EQ(d2.ids().int_id().data(0), 3020);
        DeleteSearchSegmentIteratorChunk(c2);
        DeleteSearchSegmentIterator(raw_iter);
    }

    // 4) Unindexed segment with iterative filter returns Unsupported.
    {
        auto [unidx_schema, unidx_seg] = BuildIndexedHnswSegment(
            16, dim, MakeDeterministicVectors(16, dim),
            std::vector<int64_t>(16, 1),
            std::vector<int64_t>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
            /*load_index=*/false);
        ScopedSchemaHandle unidx_handle(*unidx_schema);
        auto plan_bytes = unidx_handle.ParseSearch(
            "tag == 1",
            "vec",
            4,
            knowhere::metric::L2,
            "{\"ef\": 16, \"hints\": \"iterative_filter\"}");
        auto plan = query::CreateSearchPlanByExpr(
            unidx_schema, plan_bytes.data(), plan_bytes.size());
        auto ph =
            query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

        CTraceContext trace{};
        void* raw_iter = nullptr;
        auto st = AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                             unidx_seg.get(),
                                                             plan.get(),
                                                             ph.get(),
                                                             MAX_TIMESTAMP,
                                                             0,
                                                             0,
                                                             0,
                                                             false,
                                                             4,
                                                             2,
                                                             5.0),
                              &raw_iter);
        EXPECT_EQ(st.error_code, Unsupported);
        EXPECT_EQ(raw_iter, nullptr);
    }

    // 5) Nullable scalar column rejects NULL/UNKNOWN rows identically to Batch.
    {
        auto null_schema = std::make_shared<Schema>();
        auto pk_fid = null_schema->AddDebugField("pk", DataType::INT64);
        auto opt_fid =
            null_schema->AddDebugField("opt_tag", DataType::INT64, true);
        auto vec_fid = null_schema->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
        null_schema->set_primary_field_id(pk_fid);

        const int64_t m = 24;
        auto m_vecs = MakeDeterministicVectors(m, dim);
        auto raw = DataGen(null_schema, m, 7);
        for (auto& fd : *raw.raw_->mutable_fields_data()) {
            if (fd.field_id() == pk_fid.get()) {
                auto* d = fd.mutable_scalars()->mutable_long_data();
                for (int64_t i = 0; i < m; ++i) {
                    d->set_data(static_cast<int>(i), 4000 + i);
                }
            } else if (fd.field_id() == opt_fid.get()) {
                auto* d = fd.mutable_scalars()->mutable_long_data();
                auto* valid = milvus::MutableFieldDataRowValidData(&fd);
                valid->Clear();
                for (int64_t i = 0; i < m; ++i) {
                    // Even rows are NULL even though underlying int value is 100!
                    d->set_data(static_cast<int>(i), 100);
                    valid->Add((i % 2) == 1);
                }
                milvus::SyncFieldDataRowValidData(&fd);
            } else if (fd.field_id() == vec_fid.get()) {
                auto* d = fd.mutable_vectors()->mutable_float_vector();
                for (size_t i = 0; i < m_vecs.size(); ++i) {
                    d->set_data(static_cast<int>(i), m_vecs[i]);
                }
            }
        }
        auto null_seg = CreateSealedWithFieldDataLoaded(null_schema, raw);
        auto indexing = GenVecIndexing(
            m, dim, m_vecs.data(), knowhere::IndexEnum::INDEX_HNSW);
        LoadIndexInfo load_info{};
        load_info.field_id = vec_fid.get();
        SetTestIndexMetadata(
            load_info, *indexing, milvus::index::families::kVectorMem);
        load_info.index_params = GenIndexParams(indexing.get());
        load_info.index_params["metric_type"] = knowhere::metric::L2;
        load_info.index = CreateTestIndex("test_hnsw_null", std::move(indexing));
        null_seg->LoadIndex(load_info);

        ScopedSchemaHandle null_handle(*null_schema);
        auto plan_bytes = null_handle.ParseSearch(
            "opt_tag > 0",
            "vec",
            4,
            knowhere::metric::L2,
            "{\"ef\": 64, \"hints\": \"iterative_filter\"}");
        auto plan = query::CreateSearchPlanByExpr(
            null_schema, plan_bytes.data(), plan_bytes.size());
        auto ph =
            query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

        CTraceContext trace{};
        void* raw_iter = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                             null_seg.get(),
                                                             plan.get(),
                                                             ph.get(),
                                                             MAX_TIMESTAMP,
                                                             0,
                                                             0,
                                                             0,
                                                             false,
                                                             4,
                                                             2,
                                                             5.0),
                              &raw_iter)
                      .error_code,
                  Success);

        std::vector<int64_t> got_pks;
        while (true) {
            void* c_raw = nullptr;
            ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(
                                      trace, raw_iter, 0),
                                  &c_raw)
                          .error_code,
                      Success);
            auto* c = static_cast<CSearchSegmentIteratorChunk*>(c_raw);
            if (c->eof) {
                DeleteSearchSegmentIteratorChunk(c);
                break;
            }
            milvus::proto::schema::SearchResultData data;
            ASSERT_TRUE(data.ParseFromArray(
                c->proto.proto_blob, static_cast<int>(c->proto.proto_size)));
            const auto& ids = data.ids().int_id().data();
            for (int i = 0; i < ids.size(); ++i) {
                got_pks.push_back(ids.Get(i));
            }
            DeleteSearchSegmentIteratorChunk(c);
        }
        DeleteSearchSegmentIterator(raw_iter);
        std::sort(got_pks.begin(), got_pks.end());
        EXPECT_EQ(got_pks, (std::vector<int64_t>{4001, 4003, 4005, 4007}));
    }
}

TEST(SearchSegmentIteratorTest, PlainANNIteratorMultiQueryAndOutputFields) {
    const int64_t n = 48;
    const int dim = 8;
    const int64_t nq = 3;
    const int64_t topk = 10;
    const int64_t batch_size = 4;

    std::vector<int64_t> pks(n);
    std::vector<int64_t> tags(n);
    for (int64_t i = 0; i < n; ++i) {
        pks[i] = 5000 + i;
        tags[i] = i * 3;
    }
    auto vecs = MakeDeterministicVectors(n, dim);
    auto [schema, segment] = BuildIndexedHnswSegment(n, dim, vecs, tags, pks);

    ScopedSchemaHandle handle(*schema);
    auto plan_bytes =
        handle.ParseSearch("", "vec", topk, knowhere::metric::L2, "{\"ef\": 64}");
    auto plan = query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    plan->target_entries_.push_back(schema->get_field_id(FieldName("tag")));

    std::vector<float> qvecs(static_cast<size_t>(nq) * dim, 0.0f);
    for (int64_t q = 0; q < nq; ++q) {
        for (int d = 0; d < dim; ++d) {
            qvecs[static_cast<size_t>(q) * dim + d] =
                vecs[static_cast<size_t>(q * 5) * dim + d];
        }
    }
    auto ph_raw = CreatePlaceholderGroupFromBlob(nq, dim, qvecs.data());
    auto ph =
        query::ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());

    // 1) Drain all 3 queries via scale_factor = -1.0 (native AnnIterator).
    CTraceContext trace{};
    void* raw_iter = nullptr;
    ASSERT_EQ(AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                         segment.get(),
                                                         plan.get(),
                                                         ph.get(),
                                                         MAX_TIMESTAMP,
                                                         0,
                                                         0,
                                                         0,
                                                         false,
                                                         topk,
                                                         batch_size,
                                                         -1.0),
                          &raw_iter)
                  .error_code,
              Success);

    std::vector<std::vector<int64_t>> got_pks(nq);
    std::vector<std::vector<float>> got_scores(nq);
    std::vector<std::vector<int64_t>> got_tags(nq);
    int chunk_count = 0;
    while (true) {
        void* c_raw = nullptr;
        ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(trace, raw_iter, 0),
                              &c_raw)
                      .error_code,
                  Success);
        auto* c = static_cast<CSearchSegmentIteratorChunk*>(c_raw);
        if (c->eof) {
            DeleteSearchSegmentIteratorChunk(c);
            break;
        }
        ++chunk_count;
        milvus::proto::schema::SearchResultData data;
        ASSERT_TRUE(data.ParseFromArray(
            c->proto.proto_blob, static_cast<int>(c->proto.proto_size)));
        ASSERT_EQ(data.topks_size(), nq);
        ASSERT_EQ(data.fields_data_size(), 1);
        const auto& ids = data.ids().int_id().data();
        const auto& scores = data.scores();
        const auto& tag_col = data.fields_data(0).scalars().long_data().data();
        int offset = 0;
        for (int64_t q = 0; q < nq; ++q) {
            const int64_t cnt = data.topks(static_cast<int>(q));
            for (int64_t i = 0; i < cnt; ++i) {
                got_pks[q].push_back(ids.Get(offset));
                got_scores[q].push_back(scores.Get(offset));
                got_tags[q].push_back(tag_col.Get(offset));
                ++offset;
            }
        }
        DeleteSearchSegmentIteratorChunk(c);
    }
    DeleteSearchSegmentIterator(raw_iter);

    EXPECT_GT(chunk_count, nq);
    for (int64_t q = 0; q < nq; ++q) {
        ASSERT_EQ(static_cast<int64_t>(got_pks[q].size()), topk);
        std::unordered_set<int64_t> uniq(got_pks[q].begin(), got_pks[q].end());
        EXPECT_EQ(uniq.size(), static_cast<size_t>(topk));
        // Exact match vector for q should appear with score ~0 and matching tag.
        const int64_t expected_pk = 5000 + q * 5;
        EXPECT_EQ(uniq.count(expected_pk), 1u);
        for (size_t i = 0; i < got_pks[q].size(); ++i) {
            EXPECT_EQ(got_tags[q][i], (got_pks[q][i] - 5000) * 3);
        }
    }

    // 2) SkipToQuery(2) skips q0 and q1 cleanly.
    void* skip_iter = nullptr;
    ASSERT_EQ(AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                         segment.get(),
                                                         plan.get(),
                                                         ph.get(),
                                                         MAX_TIMESTAMP,
                                                         0,
                                                         0,
                                                         0,
                                                         false,
                                                         topk,
                                                         batch_size,
                                                         -1.0),
                          &skip_iter)
                  .error_code,
              Success);
    void* c_raw = nullptr;
    ASSERT_EQ(AwaitFuture(AsyncNextSearchSegmentIterator(trace, skip_iter, 2),
                          &c_raw)
                  .error_code,
              Success);
    auto* first = static_cast<CSearchSegmentIteratorChunk*>(c_raw);
    EXPECT_FALSE(first->eof);
    milvus::proto::schema::SearchResultData first_data;
    ASSERT_TRUE(first_data.ParseFromArray(
        first->proto.proto_blob, static_cast<int>(first->proto.proto_size)));
    EXPECT_EQ(first_data.topks(0), 0);
    EXPECT_EQ(first_data.topks(1), 0);
    EXPECT_EQ(first_data.topks(2), batch_size);
    DeleteSearchSegmentIteratorChunk(first);
    DeleteSearchSegmentIterator(skip_iter);

    // 3) Unindexed segment returns Unsupported so Go falls back cleanly.
    auto [raw_schema, unindexed_seg] =
        BuildIndexedHnswSegment(n, dim, vecs, tags, pks, /*load_index=*/false);
    ScopedSchemaHandle raw_handle(*raw_schema);
    auto raw_plan_bytes = raw_handle.ParseSearch(
        "", "vec", topk, knowhere::metric::L2, "{\"ef\": 64}");
    auto raw_plan = query::CreateSearchPlanByExpr(
        raw_schema, raw_plan_bytes.data(), raw_plan_bytes.size());
    auto raw_ph = query::ParsePlaceholderGroup(
        raw_plan.get(), ph_raw.SerializeAsString());
    void* unsupported_iter = nullptr;
    auto st = AwaitFuture(AsyncOpenSearchSegmentIterator(trace,
                                                         unindexed_seg.get(),
                                                         raw_plan.get(),
                                                         raw_ph.get(),
                                                         MAX_TIMESTAMP,
                                                         0,
                                                         0,
                                                         0,
                                                         false,
                                                         topk,
                                                         batch_size,
                                                         -1.0),
                          &unsupported_iter);
    EXPECT_EQ(st.error_code, Unsupported);
    EXPECT_EQ(unsupported_iter, nullptr);
}

}  // namespace
}  // namespace milvus::segcore
