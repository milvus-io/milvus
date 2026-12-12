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

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <stdexcept>

#include <folly/ScopeGuard.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <gtest/gtest.h>

#include "common/Common.h"
#include "common/Consts.h"
#include "exec/PrefetchTask.h"
#include "exec/expression/ExprCache.h"
#include "index/Families.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/vector/VectorIndexReader.h"
#include "expr/ITypeExpr.h"
#include "query/ExecPlanNodeVisitor.h"
#include "segcore/SegmentGrowingImpl.h"
#include "query/Plan.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "storage/PrefetchThreadPool.h"
#include "test_utils/DataGen.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/skip_metrics_test_utils.h"
#include "test_utils/storage_test_utils.h"

namespace {
using namespace milvus;
using namespace milvus::segcore;
using namespace std::chrono_literals;

constexpr int64_t kPrefetchColdBytes = 128;

class CountingPool : public folly::CPUThreadPoolExecutor {
 public:
    CountingPool() : folly::CPUThreadPoolExecutor(1) {
    }

    void
    add(folly::Func f) override {
        ++submissions;
        folly::CPUThreadPoolExecutor::add(std::move(f));
    }

    int submissions = 0;
};

class ObservedSegment : public ChunkedSegmentSealedImpl {
 public:
    using ChunkedSegmentSealedImpl::ChunkedSegmentSealedImpl;

    std::function<void(OpContext*)>
    MakeVectorPrefetch(FieldId field,
                       const std::shared_ptr<const SegmentReadSnapshot>&
                           snapshot) const override {
        ++vector_prefetch_requests;
        if (use_real_vector_prefetch) {
            return ChunkedSegmentSealedImpl::MakeVectorPrefetch(field,
                                                                snapshot);
        }
        return [reads = vector_warm_reads](OpContext* ctx) {
            ++*reads;
            ctx->storage_usage.scanned_cold_bytes.fetch_add(kPrefetchColdBytes);
            throw std::runtime_error("injected vector warm read failure");
        };
    }

    void
    PrefetchTimestamps(OpContext* ctx) const override {
        ++timestamp_warm_reads;
        ChunkedSegmentSealedImpl::PrefetchTimestamps(ctx);
    }

    bool
    TryAcquireWriter() const {
        return std::unique_lock(mutex_, std::try_to_lock).owns_lock();
    }

    mutable std::atomic<int> vector_prefetch_requests{0};
    std::shared_ptr<std::atomic<int>> vector_warm_reads =
        std::make_shared<std::atomic<int>>(0);
    bool use_real_vector_prefetch{false};
    mutable std::atomic<int> timestamp_warm_reads{0};
};

class DriverPrefetchTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        previous_prefetch_ = ENABLE_DRIVER_PREFETCH.exchange(true);
        schema_ = std::make_shared<Schema>();
        schema_->set_primary_field_id(
            schema_->AddDebugField("pk", DataType::INT64));
        field_ = schema_->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 8, knowhere::metric::L2);
        segment_ = std::make_unique<ObservedSegment>(
            schema_, empty_index_meta, SegcoreConfig::default_config(), 123);
        LoadGeneratedDataIntoSegment(DataGen(schema_, 32), segment_.get());
    }

    void
    TearDown() override {
        ENABLE_DRIVER_PREFETCH.store(previous_prefetch_);
    }

    std::unique_ptr<query::Plan>
    PrepareSearch(const std::string& filter) {
        ScopedSchemaHandle handle(*schema_);
        auto bytes =
            handle.ParseSearch(filter, "vec", 3, knowhere::metric::L2, "{}", 3);
        return query::CreateSearchPlanByExpr(
            schema_, bytes.data(), bytes.size());
    }

    SearchResult
    Search(const query::Plan& plan,
           const SegmentInternalInterface* other = nullptr) {
        auto placeholder = query::ParsePlaceholderGroup(
            &plan, CreatePlaceholderGroup(1, 8).SerializeAsString());
        query::ExecPlanNodeVisitor visitor(
            other ? *other : *segment_, MAX_TIMESTAMP, placeholder.get());
        return visitor.get_moved_result(*plan.plan_node_);
    }

    SearchResult
    Search(const std::string& filter,
           const SegmentInternalInterface* other = nullptr) {
        return Search(*PrepareSearch(filter), other);
    }

    SchemaPtr schema_;
    FieldId field_;
    std::unique_ptr<ObservedSegment> segment_;
    bool previous_prefetch_;
};

TEST_F(DriverPrefetchTest, SingleFilterLeafRunsWithoutScheduling) {
    auto pool = std::make_shared<CountingPool>();
    auto previous = std::exchange(milvus::detail::PrefetchThreadPool(), pool);
    auto restore = folly::makeGuard(
        [&] { milvus::detail::PrefetchThreadPool() = previous; });
    proto::plan::GenericValue value;
    value.set_int64_val(0);
    auto predicate = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(schema_->get_primary_field_id().value(),
                         DataType::INT64),
        proto::plan::GreaterEqual,
        value);
    plan::PlanFragment fragment(
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, predicate));
    auto query = std::make_shared<exec::QueryContext>(
        "single-leaf", segment_.get(), 32, MAX_TIMESTAMP);
    query->set_read_snapshot(segment_->CaptureReadSnapshot());
    auto result = query::ExecPlanNodeVisitor::ExecuteTask(fragment, query);
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->size(), 32);
    EXPECT_EQ(pool->submissions, 0);
}

TEST_F(DriverPrefetchTest, WholeFilterBitmapHitSkipsPredicatePrefetch) {
    auto pool = std::make_shared<CountingPool>();
    auto previous = std::exchange(milvus::detail::PrefetchThreadPool(), pool);
    auto restore_pool = folly::makeGuard(
        [&] { milvus::detail::PrefetchThreadPool() = previous; });
    auto& cache = exec::ExprResCacheManager::Instance();
    const auto was_enabled = exec::ExprResCacheManager::IsEnabled();
    auto restore = folly::makeGuard([&] {
        cache.Clear();
        exec::ExprResCacheManager::SetEnabled(was_enabled);
    });
    exec::CacheConfig config;
    config.mode = exec::CacheMode::Memory;
    config.admission_threshold = 1;
    config.mem_min_eval_duration_us = 0;
    ASSERT_TRUE(cache.SetConfig(config));
    exec::ExprResCacheManager::SetEnabled(true);
    cache.Clear();
    const expr::ColumnInfo pk(schema_->get_primary_field_id().value(),
                              DataType::INT64);
    auto bound = [&](proto::plan::OpType op, int64_t n) {
        proto::plan::GenericValue val;
        val.set_int64_val(n);
        return std::make_shared<expr::UnaryRangeFilterExpr>(pk, op, val);
    };
    auto predicate = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And,
        bound(proto::plan::GreaterEqual, 2),
        bound(proto::plan::LessThan, 17));
    auto run = [&] {
        plan::PlanFragment fragment(std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, predicate));
        auto query = std::make_shared<exec::QueryContext>(
            "cached-filter", segment_.get(), 32, MAX_TIMESTAMP);
        query->set_read_snapshot(segment_->CaptureReadSnapshot());
        query->set_enable_expr_cache(true);
        auto result = query::ExecPlanNodeVisitor::ExecuteTask(fragment, query);
        auto bitmap = std::static_pointer_cast<ColumnVector>(result->child(0));
        return TargetBitmapView(bitmap->GetRawData(), bitmap->size()).count();
    };
    EXPECT_EQ(run(), 17);
    const auto submissions = pool->submissions;
    EXPECT_GT(submissions, 0);
    EXPECT_EQ(run(), 17);
    EXPECT_EQ(pool->submissions, submissions);
}

TEST_F(DriverPrefetchTest, GrowingSearchRunsWithoutPoolSubmissions) {
    auto pool = std::make_shared<CountingPool>();
    auto old = std::exchange(milvus::detail::PrefetchThreadPool(), pool);
    auto restore =
        folly::makeGuard([&] { milvus::detail::PrefetchThreadPool() = old; });
    auto growing = CreateGrowingSegment(schema_, empty_index_meta);
    auto rows = DataGen(schema_, 32);
    const auto offset = growing->PreInsert(32);
    growing->Insert(offset,
                    32,
                    rows.row_ids_.data(),
                    rows.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*rows.raw_));
    auto* impl = dynamic_cast<SegmentInternalInterface*>(growing.get());
    ASSERT_NE(impl, nullptr);
    EXPECT_EQ(Search("pk >= 0", impl).seg_offsets_.size(), 3);
    EXPECT_EQ(pool->submissions, 0);
}

TEST_F(DriverPrefetchTest, EmptyFilterResultCancelsQueuedVectorRead) {
    // Keep the parser's one-time configuration initialization outside the wait.
    auto plan = PrepareSearch("pk == 1 and pk != 1");
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    auto previous = std::exchange(milvus::detail::PrefetchThreadPool(), pool);
    auto restore = folly::makeGuard(
        [&] { milvus::detail::PrefetchThreadPool() = previous; });
    std::promise<void> release;
    auto gate = release.get_future().share();
    pool->add([gate] { gate.wait(); });
    auto query = std::async(std::launch::async, [&] { return Search(*plan); });
    const auto status = query.wait_for(5s);
    release.set_value();
    auto result = query.get();
    pool->join();
    EXPECT_EQ(status, std::future_status::ready);
    EXPECT_EQ(result.unity_topK_, 0);
    EXPECT_TRUE(result.seg_offsets_.empty());
    EXPECT_EQ(segment_->vector_prefetch_requests, 1);
    EXPECT_EQ(segment_->vector_warm_reads->load(), 0);
    EXPECT_EQ(segment_->timestamp_warm_reads, 0);
}

TEST_F(DriverPrefetchTest, VectorWarmReadFailureStillReturnsDemandResults) {
    // Warm demand data first so the comparison isolates the injected cold read.
    ENABLE_DRIVER_PREFETCH.store(false);
    Search("pk >= 0");
    const auto baseline = Search("pk >= 0");
    ENABLE_DRIVER_PREFETCH.store(true);
    const auto warmed = Search("pk >= 0");
    EXPECT_EQ(segment_->vector_warm_reads->load(), 1);
    EXPECT_EQ(segment_->timestamp_warm_reads, 0);
    EXPECT_EQ(baseline.seg_offsets_.size(), 3);
    EXPECT_EQ(warmed.seg_offsets_, baseline.seg_offsets_);
    EXPECT_EQ(warmed.distances_, baseline.distances_);
    EXPECT_EQ(warmed.search_storage_cost_.scanned_remote_bytes,
              baseline.search_storage_cost_.scanned_remote_bytes +
                  kPrefetchColdBytes);
}

TEST_F(DriverPrefetchTest, TemporaryVectorReaderChargesOnlyColdBytes) {
    const cachinglayer::ResourceUsage limit{16 * 1024 * 1024, 0};
    auto dlist = std::make_shared<cachinglayer::internal::DList>(
        false, limit, limit, limit, cachinglayer::EvictionConfig{});
    auto release_segment = folly::makeGuard([&] { segment_.reset(); });
    int loads = 0;
    using Engine = index::KnowhereEngine;
    auto load = [&](OpContext*) -> folly::coro::Task<std::unique_ptr<Engine>> {
        ++loads;
        co_return std::make_unique<Engine>(
            DataType::VECTOR_FLOAT,
            DataType::NONE,
            "FLAT",
            "L2",
            knowhere::Version::GetCurrentVersion().VersionNumber());
    };
    index::IndexCacheConfig config{
        "prefetch-vector-metering",
        cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                           cachinglayer::CellIdMappingMode::IDENTICAL,
                           cachinglayer::CellDataType::OTHER,
                           CacheWarmupPolicy_Disable,
                           true},
        {1024, 0},
        {},
        128};
    auto slot = std::make_shared<cachinglayer::CacheSlot<Engine>>(
        std::make_unique<index::SingleCellIndexStorageTranslator<Engine>>(
            config, false, load),
        dlist.get(),
        true,
        true,
        true,
        5s,
        5s);
    auto index = std::make_shared<index::VectorIndex>(
        slot, DataType::VECTOR_FLOAT, "FLAT", "L2");
    const IndexKey key{field_, IndexIdentity::PreBuiltIndex(1)};
    IndexCapabilityEntry metadata{key};
    metadata.family = milvus::index::families::kVectorMem;
    metadata.value_type = DataType::VECTOR_FLOAT;
    auto runtime = segment_->TestCloneMutableRuntimeResourceState();
    runtime->indexes.Register(
        std::make_shared<IndexInventory::Entry>(std::move(metadata), index));
    segment_->TestPublishRuntimeResourceState(std::move(runtime));
    OpContext ctx;
    auto warm = segment_->ChunkedSegmentSealedImpl::MakeVectorPrefetch(
        field_, segment_->CaptureReadSnapshot());
    ASSERT_TRUE(warm);
    EXPECT_EQ(loads, 0);
    warm(&ctx);
    ASSERT_EQ(loads, 1);
    EXPECT_EQ(ctx.storage_usage.scanned_cold_bytes.load(), 128);
    EXPECT_EQ(ctx.storage_usage.scanned_total_bytes.load(), 0);
    EXPECT_FALSE(segment_->ChunkedSegmentSealedImpl::MakeVectorPrefetch(
        field_, segment_->CaptureReadSnapshot()));
    auto consumer = segment_->CreateIndexReader(&ctx, key);
    consumer->Prefetch();
    EXPECT_EQ(loads, 1);
    EXPECT_EQ(ctx.storage_usage.scanned_cold_bytes.load(), 128);
    EXPECT_EQ(ctx.storage_usage.scanned_total_bytes.load(), 128);
}

class BlockingColumn final : public TestMetricsColumn {
 public:
    BlockingColumn(std::shared_ptr<ChunkStorage> column,
                   std::shared_future<void> gate)
        : TestMetricsColumn(std::move(column), {}), gate_(std::move(gate)) {
    }
    void
    PrefetchChunks(OpContext* ctx, const std::vector<int64_t>&) const override {
        entered.set_value();
        gate_.wait();
        if (ctx) {
            saw_cancellation =
                ctx->cancellation_token.isCancellationRequested();
            ctx->storage_usage.scanned_cold_bytes.fetch_add(kPrefetchColdBytes);
        }
    }
    void
    PrefetchFrom(OpContext* ctx,
                 int64_t,
                 const milvus::detail::ColumnFilterPtr&) const override {
        PrefetchChunks(ctx, {});
    }

    mutable std::promise<void> entered;
    mutable bool saw_cancellation{false};

 private:
    std::shared_future<void> gate_;
};

TEST_F(DriverPrefetchTest, EmptyFilterReturnsWhileVectorWarmReadIsRunning) {
    auto plan = PrepareSearch("pk < 0");
    std::promise<void> release;
    auto runtime = segment_->TestCloneMutableRuntimeResourceState();
    auto column = std::make_shared<BlockingColumn>(
        runtime->fields.at(field_), release.get_future().share());
    runtime->fields[field_] = column;
    segment_->TestPublishRuntimeResourceState(std::move(runtime));
    segment_->use_real_vector_prefetch = true;

    class StartBeforeSearchPool : public folly::CPUThreadPoolExecutor {
     public:
        StartBeforeSearchPool(std::shared_future<void> started,
                              const std::atomic<int>& vector_requests)
            : folly::CPUThreadPoolExecutor(1),
              started_(std::move(started)),
              vector_requests_(vector_requests) {
        }

        void
        add(folly::Func f) override {
            folly::CPUThreadPoolExecutor::add(std::move(f));
            if (vector_requests_ > 0) {
                started_.wait_for(5s);
            }
        }

     private:
        std::shared_future<void> started_;
        const std::atomic<int>& vector_requests_;
    };

    auto started = column->entered.get_future().share();
    auto pool = std::make_shared<StartBeforeSearchPool>(
        started, segment_->vector_prefetch_requests);
    auto previous = std::exchange(milvus::detail::PrefetchThreadPool(), pool);
    auto restore = folly::makeGuard(
        [&] { milvus::detail::PrefetchThreadPool() = previous; });
    auto pending =
        std::async(std::launch::async, [&] { return Search(*plan); });
    const auto start_status = started.wait_for(5s);
    const auto return_status = pending.wait_for(5s);
    release.set_value();
    const auto result = pending.get();
    pool->join();

    EXPECT_EQ(start_status, std::future_status::ready);
    EXPECT_EQ(return_status, std::future_status::ready);
    EXPECT_EQ(result.unity_topK_, 0);
    EXPECT_TRUE(result.seg_offsets_.empty());
    EXPECT_TRUE(column->saw_cancellation);
    EXPECT_EQ(result.search_storage_cost_.scanned_remote_bytes, 0);
}

TEST_F(DriverPrefetchTest, WriterCanLockDuringWholeColumnAndVectorWarmReads) {
    for (bool vector : {false, true}) {
        SCOPED_TRACE(vector);
        std::promise<void> release;
        auto runtime = segment_->TestCloneMutableRuntimeResourceState();
        auto field = vector ? field_ : schema_->get_primary_field_id().value();
        auto column = std::make_shared<BlockingColumn>(
            runtime->fields.at(field), release.get_future().share());
        runtime->fields[field] = column;
        segment_->TestPublishRuntimeResourceState(std::move(runtime));
        auto warm = std::async(std::launch::async, [&] {
            if (vector) {
                auto warm =
                    segment_->ChunkedSegmentSealedImpl::MakeVectorPrefetch(
                        field, segment_->CaptureReadSnapshot());
                warm(nullptr);
            } else {
                segment_->GetDataScanResources(field).first->PrefetchFrom(
                    nullptr, 0, {});
            }
        });
        auto entered = column->entered.get_future().wait_for(5s);
        bool locked = segment_->TryAcquireWriter();
        release.set_value();
        warm.get();
        EXPECT_EQ(entered, std::future_status::ready);
        EXPECT_TRUE(locked);
    }
}

TEST(PrefetchTaskTest, WorkerCanReleaseLastOwner) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    auto task = std::make_shared<exec::BestEffortPrefetchTask>();
    std::weak_ptr<exec::BestEffortPrefetchTask> weak_task = task;
    std::promise<void> entered, release, drained;
    auto gate = release.get_future().share();
    task->Start(pool, {}, [task, &entered, gate](const auto&) {
        entered.set_value();
        gate.wait();
    });
    entered.get_future().wait();
    task.reset();
    release.set_value();
    pool->add([&] { drained.set_value(); });
    EXPECT_EQ(drained.get_future().wait_for(5s), std::future_status::ready);
    EXPECT_TRUE(weak_task.expired());
}

TEST(PrefetchTaskTest, CloseSignalsRunningTaskAndJoinsBeforeReturning) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    exec::BestEffortPrefetchTask task;
    std::promise<void> entered, cancelled, release;
    auto gate = release.get_future().share();
    std::atomic<bool> finished{false};
    task.Start(pool, {}, [&](const folly::CancellationToken& token) {
        folly::CancellationCallback callback(token,
                                             [&] { cancelled.set_value(); });
        entered.set_value();
        gate.wait();
        finished = true;
    });
    entered.get_future().wait();
    auto closing =
        std::async(std::launch::async, [&] { task.CancelAndJoin(); });
    auto notified = cancelled.get_future().wait_for(5s);
    EXPECT_EQ(closing.wait_for(0s), std::future_status::timeout);
    release.set_value();
    closing.get();
    EXPECT_EQ(notified, std::future_status::ready);
    EXPECT_TRUE(finished);
}
}  // namespace
