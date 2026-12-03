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
#include <arrow/api.h>
#include <boost/container/vector.hpp>
#include <folly/ScopeGuard.h>
#include <atomic>
#include <condition_variable>
#include <future>
#include <filesystem>
#include <mutex>
#include <thread>

#include "exec/expression/ExprBatchTestUtils.h"
#include "exec/expression/ExprCacheFlight.h"
#include "index/ScalarIndexSort.h"
#include "index/InvertedIndexTantivy.h"
#include "index/JsonScalarIndexWrapper.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/storage_test_utils.h"
#include "query/ExecPlanNodeVisitor.h"

namespace milvus::test {
namespace {
using namespace exec;
using namespace std::chrono_literals;

// Block validity after the real predicate ran: publishing only the predicate
// result would allow followers to escape before the complete result is ready.
struct ReaderGate {
    std::atomic<int> predicates{0};
    std::mutex mutex;
    std::condition_variable cv;
    bool blocked{false};
    bool entered{false};

    void
    Enter() {
        std::unique_lock lock(mutex);
        entered = true;
        cv.notify_all();
        cv.wait(lock, [&] { return !blocked; });
    }
    void
    Release() {
        std::lock_guard lock(mutex);
        blocked = false;
        cv.notify_all();
    }
};

class GatedIntIndex final : public index::ScalarIndexSort<int64_t> {
 public:
    explicit GatedIntIndex(std::shared_ptr<ReaderGate> gate)
        : gate_(std::move(gate)) {
    }
    const TargetBitmap
    In(size_t n, const int64_t* values) override {
        ++gate_->predicates;
        return ScalarIndexSort::In(n, values);
    }
    const TargetBitmap
    NotIn(size_t n, const int64_t* values) override {
        ++gate_->predicates;
        return ScalarIndexSort::NotIn(n, values);
    }
    const TargetBitmap
    Range(const int64_t& value, OpType op) override {
        ++gate_->predicates;
        return ScalarIndexSort::Range(value, op);
    }
    const TargetBitmap
    Range(const int64_t& lo,
          bool lo_inc,
          const int64_t& hi,
          bool hi_inc) override {
        ++gate_->predicates;
        return ScalarIndexSort::Range(lo, lo_inc, hi, hi_inc);
    }
    TargetBitmap
    IsNotNull() override {
        gate_->Enter();
        return ScalarIndexSort::IsNotNull();
    }

 private:
    std::shared_ptr<ReaderGate> gate_;
};

class TestJsonIndex final : public index::JsonInvertedIndex<double> {
 public:
    using index::JsonInvertedIndex<double>::JsonInvertedIndex;

    void
    FinishForRead() {
        finish();
        wrapper_->create_reader(index::SetBitsetSealed);
        FinalizeSealed();
    }
};

proto::plan::GenericValue
Int(int64_t value) {
    proto::plan::GenericValue result;
    result.set_int64_val(value);
    return result;
}

void
ExpectSame(const ColumnVectorPtr& actual, const ColumnVectorPtr& expected) {
    ASSERT_EQ(actual->size(), expected->size());
    TargetBitmapView a(actual->GetRawData(), actual->size());
    TargetBitmapView av(actual->GetValidRawData(), actual->size());
    TargetBitmapView e(expected->GetRawData(), expected->size());
    TargetBitmapView ev(expected->GetValidRawData(), expected->size());
    for (size_t i = 0; i < actual->size(); ++i) {
        EXPECT_EQ(av[i], ev[i]) << i;
        if (ev[i])
            EXPECT_EQ(a[i], e[i]) << i;
    }
}

class ExprCacheFlightIndexTest : public ::testing::TestWithParam<CacheMode> {
 protected:
    static constexpr int64_t rows = 6;
    ExprResCacheManager& manager = ExprResCacheManager::Instance();
    ExprCacheFlightCoordinator& flights = manager.Flights();
    segcore::SegmentSealedUPtr segment;
    std::shared_ptr<ReaderGate> gate = std::make_shared<ReaderGate>();
    FieldId field{100};
    std::filesystem::path directory;

    void
    SetUp() override {
        ExprResCacheManager::SetEnabled(false);
        manager.Clear();
        CacheConfig cache;
        directory =
            std::filesystem::temp_directory_path() /
            ("expr-index-flight-" +
             std::to_string(
                 std::chrono::steady_clock::now().time_since_epoch().count()));
        cache.mode = GetParam();
        cache.disk_base_path = directory.string();
        cache.disk_min_eval_duration_us = 0;
        cache.admission_threshold = 1;
        cache.mem_min_eval_duration_us = 0;
        ASSERT_TRUE(manager.SetConfig(cache));
        ExprCacheFlightConfig config;
        config.enabled = true;
        config.max_wait_ms = 5000;
        ASSERT_TRUE(flights.Configure(config));
    }
    void
    TearDown() override {
        EXPECT_EQ(flights.GetStats().waiters, 0);
        EXPECT_EQ(flights.GetStats().flights, 0);
        EXPECT_EQ(manager.GetMaterializationBytes(), 0);
        flights.Configure({});
        manager.Clear();
        ExprResCacheManager::SetEnabled(false);
        std::filesystem::remove_all(directory);
    }
    void
    LoadRaw(const FieldDataPtr& data) {
        auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        segment->LoadFieldData(PrepareSingleFieldInsertBinlog(
            1, 2, segment->get_segment_id(), field.get(), {data}, cm));
    }
    void
    Install(index::IndexBasePtr index,
            DataType type,
            std::map<std::string, std::string> params = {}) {
        segcore::LoadIndexInfo info;
        info.field_id = field.get();
        info.field_type = type;
        info.index_params = GenIndexParams(index.get());
        for (const auto& [key, value] : params) info.index_params[key] = value;
        if (type == DataType::ARRAY)
            info.element_type = DataType::INT64;
        static std::atomic<uint64_t> sequence{0};
        info.cache_index = CreateTestCacheIndex(
            "expr-flight-index-" + std::to_string(sequence++),
            std::move(index));
        segment->LoadIndex(info);
    }
    void
    Load(bool json) {
        auto schema = std::make_shared<Schema>();
        auto type = json ? DataType::JSON : DataType::INT64;
        field = schema->AddDebugField("value", type, true);
        segment = segcore::CreateSealedSegment(schema);
        if (!json) {
            const int64_t values[] = {0, 1, 2, 3, 4, 5};
            const uint8_t valid[] = {0x1F};
            const bool valid_rows[] = {true, true, true, true, true, false};
            auto data = std::make_shared<FieldData<int64_t>>(type, true);
            data->FillFieldData(values, valid, rows, 0);
            LoadRaw(data);
            auto index = std::make_unique<GatedIntIndex>(gate);
            index->Build(rows, values, valid_rows);
            Install(std::move(index), type);
            return;
        }
        const std::vector<std::string> documents{R"({"a":1,"items":[1,2]})",
                                                 R"({"a":[1,2],"items":[2,1]})",
                                                 R"({"a":3,"items":[3]})",
                                                 R"({"a":"x","items":"x"})",
                                                 R"({"a":null,"items":null})",
                                                 R"({})"};
        arrow::BinaryBuilder builder;
        for (const auto& document : documents) {
            ASSERT_TRUE(builder.Append(document).ok());
        }
        std::shared_ptr<arrow::Array> json_array;
        ASSERT_TRUE(builder.Finish(&json_array).ok());
        auto data = std::make_shared<FieldData<Json>>(DataType::JSON, true);
        data->FillFieldData(json_array);
        LoadRaw(data);
        for (auto [path, cast] :
             {std::pair{"/a", "DOUBLE"}, std::pair{"/items", "ARRAY_DOUBLE"}}) {
            storage::FileManagerContext context;
            context.fieldDataMeta.field_schema.set_data_type(
                proto::schema::JSON);
            context.fieldDataMeta.field_schema.set_fieldid(field.get());
            context.fieldDataMeta.field_id = field.get();
            auto cast_type = JsonCastType::FromString(cast);
            auto index = std::make_unique<TestJsonIndex>(
                cast_type,
                path,
                JsonCastFunction::FromString("unknown"),
                context.fieldDataMeta.field_schema,
                context,
                index::TANTIVY_INDEX_LATEST_VERSION);
            index->BuildWithFieldData({data});
            index->FinishForRead();
            Install(std::move(index),
                    type,
                    {{JSON_PATH, path}, {JSON_CAST_TYPE, cast}});
        }
    }
    void
    LoadArray() {
        auto schema = std::make_shared<Schema>();
        field =
            schema->AddDebugArrayField("items[value]", DataType::INT64, false);
        std::vector<Array> arrays;
        std::vector<boost::container::vector<int64_t>> values;
        for (int64_t i = 0; i < rows; ++i) {
            proto::schema::ScalarField value;
            value.mutable_long_data()->add_data(i);
            arrays.emplace_back(value);
            values.push_back({i});
        }
        auto data = std::make_shared<FieldData<Array>>(DataType::ARRAY, false);
        data->FillFieldData(arrays.data(), arrays.size());
        segment = segcore::CreateSealedSegment(schema);
        LoadRaw(data);
        auto index = std::make_unique<index::InvertedIndexTantivy<int64_t>>();
        Config config;
        config["is_array"] = true;
        config["is_nested_index"] = true;
        index->BuildWithRawDataForUT(rows, values.data(), config);
        ASSERT_TRUE(index->IsNestedIndex());
        ASSERT_EQ(index->Count(), rows);
        Install(std::move(index), DataType::ARRAY);
    }
    std::vector<expr::TypedExprPtr>
    Predicates(bool json) {
        expr::ColumnInfo column(
            field,
            json ? DataType::JSON : DataType::INT64,
            json ? std::vector<std::string>{"a"} : std::vector<std::string>{});
        return {std::make_shared<expr::UnaryRangeFilterExpr>(
                    column, proto::plan::Equal, Int(1)),
                std::make_shared<expr::UnaryRangeFilterExpr>(
                    column, proto::plan::GreaterThan, Int(1)),
                std::make_shared<expr::BinaryRangeFilterExpr>(
                    column, Int(1), Int(3), true, false),
                std::make_shared<expr::TermFilterExpr>(
                    column, std::vector{Int(1), Int(3)})};
    }
    bool
    Waiters(size_t count) {
        auto deadline = std::chrono::steady_clock::now() + 3s;
        while (flights.GetStats().waiters != count &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        return flights.GetStats().waiters == count;
    }
    ExprCacheFlightCoordinator::Key
    Key(const expr::TypedExprPtr& expr) {
        return {{segment->get_segment_id(),
                 expr->CacheSignature(),
                 segment->CaptureReadSnapshot()->GetExprCacheGeneration()},
                rows,
                manager.ConfigEpoch()};
    }
};

TEST_P(ExprCacheFlightIndexTest, ScalarPredicatesComputeOnceIncludingValidity) {
    Load(false);
    ExprBatchSizeGuard batches(2);
    for (const auto& expr : Predicates(false)) {
        SCOPED_TRACE(expr->ToString());
        ExprResCacheManager::SetEnabled(false);
        manager.Clear();
        auto expected = EvalExprInBatches(expr, segment.get(), rows);
        gate->predicates = 0;
        gate->blocked = true;
        gate->entered = false;
        ExprResCacheManager::SetEnabled(true);
        std::vector<std::future<ExprBatchEvalResult>> requests;
        auto release = folly::makeGuard([&] { gate->Release(); });
        auto evaluate = [&] {
            return EvalExprInBatches(expr, segment.get(), rows);
        };
        requests.push_back(std::async(std::launch::async, evaluate));
        {
            std::unique_lock lock(gate->mutex);
            EXPECT_TRUE(
                gate->cv.wait_for(lock, 3s, [&] { return gate->entered; }));
        }
        for (int i = 0; i < 3; ++i)
            requests.push_back(std::async(std::launch::async, evaluate));
        EXPECT_TRUE(Waiters(3));
        EXPECT_EQ(gate->predicates.load(), 1);
        for (auto& request : requests)
            EXPECT_EQ(request.wait_for(0ms), std::future_status::timeout);
        gate->Release();
        std::vector<ColumnVectorPtr> results;
        for (auto& request : requests) {
            auto actual = request.get();
            EXPECT_EQ(actual.batch_sizes, expected.batch_sizes);
            ExpectSame(actual.result, expected.result);
            results.push_back(actual.result);
        }
        EXPECT_EQ(gate->predicates.load(), 1);
        EXPECT_EQ(manager.GetEntryCount(), 1);
        // Neither a follower nor the cache may alias a request's mutable output.
        TargetBitmapView(results[1]->GetRawData(), rows).flip();
        TargetBitmapView(results[1]->GetValidRawData(), rows).reset();
        ExpectSame(results[0], expected.result);
        ExpectSame(results[2], expected.result);
        ExpectSame(EvalExprInBatches(expr, segment.get(), rows).result,
                   expected.result);
        EXPECT_EQ(gate->predicates.load(), 1);
    }
}

TEST_P(ExprCacheFlightIndexTest, JsonRowPredicatesAndExistsJoinFlights) {
    Load(true);
    ExprBatchSizeGuard batches(2);
    auto predicates = Predicates(true);
    expr::ColumnInfo column(field, DataType::JSON, {"a"});
    predicates.push_back(std::make_shared<expr::ExistsExpr>(column));
    predicates.push_back(std::make_shared<expr::JsonContainsExpr>(
        expr::ColumnInfo(field, DataType::JSON, {"items"}),
        proto::plan::JSONContainsExpr_JSONOp_ContainsAll,
        true,
        std::vector{Int(1), Int(2)}));
    for (const auto& expr : predicates) {
        SCOPED_TRACE(expr->ToString());
        ExprResCacheManager::SetEnabled(false);
        manager.Clear();
        auto expected = EvalExprInBatches(expr, segment.get(), rows);
        ExprResCacheManager::SetEnabled(true);
        auto producer = flights.TryJoin(Key(expr));
        ASSERT_TRUE(producer.IsLeader());
        auto follower = std::async(std::launch::async, [&] {
            return EvalExprInBatches(expr, segment.get(), rows);
        });
        auto release = folly::makeGuard([&] { producer.Reset(); });
        EXPECT_TRUE(Waiters(1));
        auto lease = manager.TryAcquireMaterialization(rows);
        ASSERT_TRUE(lease.has_value());
        TargetBitmap result(
            TargetBitmapView(expected.result->GetRawData(), rows));
        TargetBitmap valid(
            TargetBitmapView(expected.result->GetValidRawData(), rows));
        flights.Complete(producer,
                         std::make_shared<ExprCacheFlightCoordinator::Bitmaps>(
                             std::move(*lease), result, valid));
        producer.Reset();
        auto actual = follower.get();
        EXPECT_EQ(actual.batch_sizes, expected.batch_sizes);
        ExpectSame(actual.result, expected.result);
        EXPECT_EQ(manager.GetEntryCount(), 0);
        // Real producer must cache the complete typed-path result and validity.
        ExpectSame(EvalExprInBatches(expr, segment.get(), rows).result,
                   expected.result);
        EXPECT_GT(manager.GetEntryCount(), 0);
    }
}

TEST_P(ExprCacheFlightIndexTest, ScalarFollowerCancellationReachesDriver) {
    Load(false);
    auto expr = Predicates(false).front();
    ExprResCacheManager::SetEnabled(true);
    auto producer = flights.TryJoin(Key(expr));
    ASSERT_TRUE(producer.IsLeader());
    folly::CancellationSource cancellation;
    auto follower = std::async(std::launch::async, [&] {
        auto context = std::make_shared<QueryContext>(
            DEAFULT_QUERY_ID, segment.get(), rows, MAX_TIMESTAMP);
        context->set_read_snapshot(segment->CaptureReadSnapshot());
        OpContext op(cancellation.getToken());
        context->set_op_context(&op);
        auto node =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto plan = plan::PlanFragment(node);
        try {
            query::ExecPlanNodeVisitor::ExecuteTask(plan, context);
            return ErrorCode::UnexpectedError;
        } catch (const SegcoreError& error) {
            return error.get_error_code();
        }
    });
    auto release = folly::makeGuard([&] { producer.Reset(); });
    EXPECT_TRUE(Waiters(1));
    cancellation.requestCancellation();
    EXPECT_EQ(follower.get(), ErrorCode::FollyCancel);
    EXPECT_EQ(gate->predicates.load(), 0);
    EXPECT_EQ(manager.GetEntryCount(), 0);
}

TEST_P(ExprCacheFlightIndexTest, ElementDomainBypassesEvenWhenCountsEqual) {
    LoadArray();
    expr::ColumnInfo column(field, DataType::ARRAY, DataType::INT64);
    column.element_level_ = true;
    auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        column, proto::plan::GreaterThan, Int(1));
    auto expected = EvalExprInBatches(expr, segment.get(), rows).result;
    ExprResCacheManager::SetEnabled(true);
    auto producer = flights.TryJoin(Key(expr));
    ASSERT_TRUE(producer.IsLeader());
    auto request = std::async(std::launch::async, [&] {
        return EvalExprInBatches(expr, segment.get(), rows).result;
    });
    auto release = folly::makeGuard([&] { producer.Reset(); });
    EXPECT_EQ(request.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(flights.GetStats().waiters, 0);
    producer.Reset();
    ExpectSame(request.get(), expected);
}

TEST_P(ExprCacheFlightIndexTest,
       ArrayContainsJoinsAfterElementToRowProjection) {
    LoadArray();
    expr::ColumnInfo column(field, DataType::ARRAY, DataType::INT64);
    auto expr = std::make_shared<expr::JsonContainsExpr>(
        column,
        proto::plan::JSONContainsExpr_JSONOp_ContainsAny,
        true,
        std::vector{Int(1), Int(3)});
    auto expected = EvalExprInBatches(expr, segment.get(), rows).result;
    ExprResCacheManager::SetEnabled(true);
    auto producer = flights.TryJoin(Key(expr));
    ASSERT_TRUE(producer.IsLeader());
    auto request = std::async(std::launch::async, [&] {
        return EvalExprInBatches(expr, segment.get(), rows).result;
    });
    auto release = folly::makeGuard([&] { producer.Reset(); });
    EXPECT_TRUE(Waiters(1));
    auto lease = manager.TryAcquireMaterialization(rows);
    ASSERT_TRUE(lease.has_value());
    TargetBitmap result(TargetBitmapView(expected->GetRawData(), rows));
    TargetBitmap valid(TargetBitmapView(expected->GetValidRawData(), rows));
    flights.Complete(producer,
                     std::make_shared<ExprCacheFlightCoordinator::Bitmaps>(
                         std::move(*lease), result, valid));
    producer.Reset();
    ExpectSame(request.get(), expected);
    EXPECT_EQ(manager.GetEntryCount(), 0);
    ExpectSame(EvalExprInBatches(expr, segment.get(), rows).result, expected);
    EXPECT_EQ(manager.GetEntryCount(), 1);
}

INSTANTIATE_TEST_SUITE_P(Backends,
                         ExprCacheFlightIndexTest,
                         ::testing::Values(CacheMode::Memory, CacheMode::Disk),
                         [](const ::testing::TestParamInfo<CacheMode>& info) {
                             return info.param == CacheMode::Memory ? "Memory"
                                                                    : "Disk";
                         });

}  // namespace
}  // namespace milvus::test
