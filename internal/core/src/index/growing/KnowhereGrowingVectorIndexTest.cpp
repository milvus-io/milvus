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

// This translation unit constructs an IndexNode subclass passed to the native
// knowhere library. Match its native object layout, including metric caches,
// before any knowhere header is included.
#ifndef NOT_COMPILE_FOR_SWIG
#define NOT_COMPILE_FOR_SWIG
#endif

#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "index/GrowingIndexCatchupCost.h"
#include "index/growing/KnowhereGrowingVectorIndex.h"
#include "knowhere/index/index_factory.h"
#include "monitor/Monitor.h"
#include "segcore/indexing/GrowingIndexSet.h"

namespace milvus::index::test {
namespace {

// Pause inside native Add while the owner's writer lock is held.
// A failed assertion must still release the writer before joining its future.
class WriterPause {
 public:
    void
    Arm() {
        std::lock_guard lock(mutex_);
        armed_ = true;
        entered_ = false;
    }

    void
    Enter() {
        std::unique_lock lock(mutex_);
        if (!armed_) {
            return;
        }
        entered_ = true;
        cv_.notify_all();
        cv_.wait(lock, [&] { return !armed_; });
    }

    bool
    WaitUntilEntered() {
        std::unique_lock lock(mutex_);
        return cv_.wait_for(
            lock, std::chrono::seconds(5), [&] { return entered_; });
    }

    void
    Release() {
        std::lock_guard lock(mutex_);
        armed_ = false;
        cv_.notify_all();
    }

 private:
    std::mutex mutex_;
    std::condition_variable cv_;
    bool armed_{false};
    bool entered_{false};
};

struct NativeControl {
    WriterPause build;
    WriterPause add;
    std::atomic<int> adds{0};
    std::atomic<bool> fail_add{false};
    std::atomic<bool> fail_publication_after_add{false};
    std::atomic<bool> short_count{false};
};

// Keep the real concurrent IVFFlat engine and IdMap. Control Add entry and
// the publication's Count validation without production test hooks.
class ControlledVectorNode final : public knowhere::IndexNode {
 public:
    ControlledVectorNode(int32_t version,
                         std::shared_ptr<NativeControl> control)
        : knowhere::IndexNode(version),
          control_(std::move(control)),
          inner_(knowhere::IndexFactory::Instance()
                     .Create<float>(knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC,
                                    version)
                     .value()) {
    }

    knowhere::Status
    Build(const knowhere::DataSetPtr dataset,
          std::shared_ptr<knowhere::Config> cfg,
          bool use_pool,
          milvus::OpContext* ctx) override {
        control_->build.Enter();
        return inner_.Node()->Build(dataset, std::move(cfg), use_pool, ctx);
    }

    knowhere::Status
    Train(const knowhere::DataSetPtr dataset,
          std::shared_ptr<knowhere::Config> cfg,
          bool use_pool) override {
        return inner_.Node()->Train(dataset, std::move(cfg), use_pool);
    }

    knowhere::Status
    Add(const knowhere::DataSetPtr dataset,
        std::shared_ptr<knowhere::Config> cfg,
        bool use_pool) override {
        ++control_->adds;
        control_->add.Enter();
        if (control_->fail_add) {
            return knowhere::Status::internal_error;
        }
        const auto status =
            inner_.Node()->Add(dataset, std::move(cfg), use_pool);
        if (status == knowhere::Status::success &&
            control_->fail_publication_after_add) {
            control_->short_count = true;
        }
        return status;
    }

    knowhere::expected<knowhere::DataSetPtr>
    Search(const knowhere::DataSetPtr dataset,
           std::unique_ptr<knowhere::Config> cfg,
           const knowhere::BitsetView& bitset,
           milvus::OpContext* ctx) const override {
        return inner_.Node()->Search(dataset, std::move(cfg), bitset, ctx);
    }

    knowhere::expected<knowhere::DataSetPtr>
    GetVectorByIds(const knowhere::DataSetPtr dataset,
                   milvus::OpContext* ctx) const override {
        return inner_.Node()->GetVectorByIds(dataset, ctx);
    }

    bool
    HasRawData(const std::string& metric) const override {
        return inner_.Node()->HasRawData(metric);
    }

    knowhere::expected<knowhere::DataSetPtr>
    GetIndexMeta(std::unique_ptr<knowhere::Config> cfg) const override {
        return inner_.Node()->GetIndexMeta(std::move(cfg));
    }

    knowhere::Status
    Serialize(knowhere::BinarySet& binset) const override {
        return inner_.Node()->Serialize(binset);
    }

    knowhere::Status
    Deserialize(const knowhere::BinarySet& binset,
                std::shared_ptr<knowhere::Config> cfg,
                milvus::OpContext* op_context = nullptr) override {
        return inner_.Node()->Deserialize(binset, std::move(cfg), op_context);
    }

    knowhere::Status
    DeserializeFromFile(const std::string& path,
                        std::shared_ptr<knowhere::Config> cfg,
                        milvus::OpContext* op_context = nullptr) override {
        return inner_.Node()->DeserializeFromFile(
            path, std::move(cfg), op_context);
    }

    std::unique_ptr<knowhere::BaseConfig>
    CreateConfig() const override {
        return inner_.Node()->CreateConfig();
    }

    int64_t
    Dim() const override {
        return inner_.Dim();
    }

    int64_t
    Size() const override {
        return inner_.Size();
    }

    int64_t
    Count() const override {
        return control_->short_count ? 0 : inner_.Count();
    }

    std::string
    Type() const override {
        return inner_.Type();
    }

    knowhere::IdMap&
    GetIdMap() override {
        return inner_.Node()->GetIdMap();
    }

    const knowhere::IdMap&
    GetIdMap() const override {
        return inner_.Node()->GetIdMap();
    }

    knowhere::Status
    FinalizeIdMap() override {
        return inner_.Node()->FinalizeIdMap();
    }

 private:
    std::shared_ptr<NativeControl> control_;
    knowhere::Index<knowhere::IndexNode> inner_;
};

class TestVectorSource final : public GrowingVectorSource<float> {
 public:
    const std::array<float, 8> values{0, 0, 2, 2, 4, 4, 6, 6};

    std::span<const float>
    ContiguousRows(int64_t begin, int64_t count) const override {
        return {values.data() + begin * 2, static_cast<size_t>(count * 2)};
    }

    std::shared_ptr<const void>
    CopyRows(int64_t begin, int64_t count, float* output) const override {
        const auto rows = ContiguousRows(begin, count);
        std::copy(rows.begin(), rows.end(), output);
        return {};
    }

    const float*
    Row(int64_t offset) const override {
        return values.data() + offset * 2;
    }
};

class KnowhereGrowingVectorIndexTest : public ::testing::Test {
 protected:
    virtual GrowingBuildOptions
    BuildOptions() const {
        return {};
    }

    void
    SetUp() override {
        static std::atomic<int> next_id{0};
        const auto type =
            "CONTROLLED_GROWING_VECTOR_" + std::to_string(next_id.fetch_add(1));
        knowhere::IndexFactory::Instance().Register<float>(
            type,
            [control = control_](const int32_t& version,
                                 const knowhere::Object&) {
                return knowhere::Index<knowhere::IndexNode>(
                    knowhere::Index<ControlledVectorNode>::Create(version,
                                                                  control));
            },
            knowhere::feature::FLOAT32);
        auto owner = std::make_unique<KnowhereGrowingVectorIndex<float>>(
            DataType::VECTOR_FLOAT,
            type,
            knowhere::metric::L2,
            knowhere::Version::GetCurrentVersion().VersionNumber(),
            2,
            2,
            knowhere::Json{{knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
                           {knowhere::meta::DIM, "2"},
                           {knowhere::indexparam::NLIST, "1"},
                           {knowhere::meta::NUM_BUILD_THREAD, "1"}},
            knowhere::Json{{knowhere::indexparam::NPROBE, "1"}},
            source_,
            false,
            std::function<int64_t()>{},
            BuildOptions());
        owner_ = owner.get();
        segcore::GrowingIndexSet::AppenderMap staged;
        staged.emplace(field_,
                       segcore::GrowingIndexSet::Appender(
                           field_, ReaderCaps{}, std::move(owner)));
        indexes_->RegisterBatch(std::move(staged));
    }

    GrowingIndexSnapshotPin
    Pin() const {
        // Exercise the same maintenance hook + pin sequence as a Segment.
        return indexes_->PinSnapshot(nullptr, field_);
    }

    void
    FirstBatch() {
        const std::array<bool, 4> valid{true, false, true, false};
        owner_->Append(
            0, VectorBatch<float>{4, source_->values.data(), 2, valid.data()});
    }

    std::shared_ptr<NativeControl> control_ = std::make_shared<NativeControl>();
    std::shared_ptr<TestVectorSource> source_ =
        std::make_shared<TestVectorSource>();
    std::unique_ptr<segcore::GrowingIndexSet> indexes_ =
        std::make_unique<segcore::GrowingIndexSet>();
    KnowhereGrowingVectorIndex<float>* owner_{nullptr};
    const FieldId field_{101};
};

TEST_F(KnowhereGrowingVectorIndexTest, VectorDataPinRequiresFullCoverage) {
    FirstBatch();
    const std::array<int64_t, 2> covered{2, 0};
    const std::array<int64_t, 2> partial{4, 0};
    EXPECT_TRUE(indexes_->PinVectorDataForOffsets(nullptr, field_, covered));
    EXPECT_FALSE(indexes_->PinVectorDataForOffsets(nullptr, field_, partial));
}

TEST_F(KnowhereGrowingVectorIndexTest,
       UnpublishedPoisonedColdBuildKeepsVectorDataPinEmpty) {
    // First batch stays below build_threshold (2) and remains in raw chunks.
    const bool valid = true;
    owner_->Append(0, VectorBatch<float>{1, source_->values.data(), 2, &valid});

    // Second batch crosses build_threshold (3 > 2): BuildFromSource succeeds on
    // the threshold prefix, then AddFromSource fails on the tail and poisons
    // the owner before any reader is published.
    control_->fail_add = true;
    const std::array<bool, 2> valid_pair{true, true};
    EXPECT_ANY_THROW(owner_->Append(
        1,
        VectorBatch<float>{
            2, source_->values.data() + 2, 2, valid_pair.data()}));

    // Because no reader was ever published, raw chunks remain authoritative for
    // earlier acknowledged rows; PinVectorDataForOffsets must return an empty
    // pin rather than rethrowing the poison error.
    const std::array<int64_t, 1> acknowledged_offset{0};
    GrowingIndexSnapshotPin data_pin;
    EXPECT_NO_THROW(data_pin = indexes_->PinVectorDataForOffsets(
                        nullptr, field_, acknowledged_offset));
    EXPECT_FALSE(data_pin);

    // Direct index queries and subsequent writer calls still observe poison.
    EXPECT_ANY_THROW(Pin());
    EXPECT_ANY_THROW(owner_->Flush());
}

TEST_F(KnowhereGrowingVectorIndexTest, PinDoesNotWaitForAdd) {
    FirstBatch();
    control_->add.Arm();
    auto writer = std::async(std::launch::async, [&] {
        const bool valid = true;
        owner_->Append(
            4, VectorBatch<float>{1, source_->values.data() + 4, 2, &valid});
    });
    const bool entered = control_->add.WaitUntilEntered();
    auto query = std::async(std::launch::async, [&] { return Pin(); });
    const auto status = query.wait_for(std::chrono::seconds(2));
    // Always unblock and join before asserting, including on the old code.
    control_->add.Release();
    writer.get();
    const auto pin = query.get();
    ASSERT_TRUE(entered);
    EXPECT_EQ(status, std::future_status::ready);
    EXPECT_EQ(pin.CoveredRowEnd(), 4);
    EXPECT_EQ(pin.Reader().Count(), 2);
    EXPECT_EQ(Pin().CoveredRowEnd(), 5);
}

TEST_F(KnowhereGrowingVectorIndexTest, PublicationRetryStaysOnFlush) {
    FirstBatch();
    const auto first = Pin();
    const bool valid = true;
    const VectorBatch<float> tail{1, source_->values.data() + 4, 2, &valid};
    control_->fail_publication_after_add = true;
    EXPECT_ANY_THROW(owner_->Append(4, tail));
    control_->short_count = false;
    control_->fail_publication_after_add = false;
    // Pin must neither retry publication nor advance the published prefix.
    const auto repeated = Pin();
    EXPECT_NE(&repeated.Reader(), &first.Reader());
    EXPECT_EQ(repeated.Reader().Count(), first.Reader().Count());
    EXPECT_EQ(Pin().CoveredRowEnd(), 4);
    owner_->Flush();
    EXPECT_EQ(control_->adds.load(), 1);
    EXPECT_EQ(Pin().CoveredRowEnd(), 5);
}

class AsyncGrowingVectorIndexTest : public KnowhereGrowingVectorIndexTest {
 protected:
    GrowingBuildOptions
    BuildOptions() const override {
        return {.enabled = true};
    }
};

class DeadlineGrowingVectorIndexTest : public AsyncGrowingVectorIndexTest {
 protected:
    static constexpr int64_t kDeadlineMs = 1000;

    GrowingBuildOptions
    BuildOptions() const override {
        return {.enabled = true,
                .finalize_budget_ms = 10000,
                .catchup_deadline_ms = kDeadlineMs};
    }
};

TEST(GrowingIndexCatchupCostTest, AccountsForLogicalAndPhysicalWork) {
    milvus::index::GrowingIndexCatchupCost cost;
    cost.Observe(1000, 0, 1);
    EXPECT_GT(cost.EstimateMs(1, 1), 20);
    cost.Observe(1000, 2, 10);
    EXPECT_DOUBLE_EQ(cost.EstimateMs(10, 10), 50);
    EXPECT_DOUBLE_EQ(cost.EstimateMs(1000, 0), 5.5);
    EXPECT_DOUBLE_EQ(cost.EstimateMs(0, 0), 0);
}

TEST_F(AsyncGrowingVectorIndexTest, NullOnlySampleCannotBudgetVectorAdd) {
    int unlocked_rounds = 0;
    int finalize_attempts = 0;
    growing_build_test_hook = [&](GrowingBuildPhase phase) {
        if (phase == GrowingBuildPhase::kAfterCatchupRound) {
            ++unlocked_rounds;
        }
        if (phase == GrowingBuildPhase::kBeforeFinalize &&
            ++finalize_attempts == 1) {
            // FirstBatch leaves one trailing null beyond the build prefix.
            const bool valid = true;
            owner_->Append(
                4,
                VectorBatch<float>{1, source_->values.data() + 4, 2, &valid});
        }
    };
    auto guard = folly::makeGuard([&] {
        indexes_.reset();
        growing_build_test_hook = {};
    });
    FirstBatch();
    owner_->Flush();
    const auto pin = Pin();
    ASSERT_TRUE(pin);
    EXPECT_EQ(pin.CoveredRowEnd(), 5);
    EXPECT_EQ(pin.Reader().Count(), 3);
    EXPECT_EQ(unlocked_rounds, 2);
}

TEST_F(DeadlineGrowingVectorIndexTest, NullOnlyFinalizeDeferralHonorsDeadline) {
    int finalize_attempts = 0;
    growing_build_test_hook = [&](GrowingBuildPhase phase) {
        if (phase == GrowingBuildPhase::kBeforeFinalize &&
            ++finalize_attempts == 1) {
            // Exact-threshold build ran zero unlocked catch-up slices, so this
            // trailing null has no logical-cost sample yet (+inf) and must
            // defer outside writer_mutex_, honoring the catch-up deadline.
            const bool valid = false;
            owner_->Append(3, VectorBatch<float>{1, nullptr, 2, &valid});
            std::this_thread::sleep_for(std::chrono::milliseconds(kDeadlineMs));
        }
    };
    auto guard = folly::makeGuard([&] {
        indexes_.reset();
        growing_build_test_hook = {};
    });
    auto& deadline_failures =
        monitor::internal_core_growing_index_deadline_failures;
    const auto failures_before = deadline_failures.Value();

    const std::array<bool, 3> exact_threshold_valid{true, false, true};
    owner_->Append(
        0,
        VectorBatch<float>{
            3, source_->values.data(), 2, exact_threshold_valid.data()});
    owner_->Flush();
    EXPECT_EQ(finalize_attempts, 1);
    EXPECT_FALSE(Pin());
    EXPECT_DOUBLE_EQ(deadline_failures.Value(), failures_before + 1);
}

TEST_F(DeadlineGrowingVectorIndexTest,
       SampledInBudgetNullTailFinalizesWithoutDeferral) {
    int finalize_attempts = 0;
    growing_build_test_hook = [&](GrowingBuildPhase phase) {
        if (phase == GrowingBuildPhase::kBeforeFinalize &&
            ++finalize_attempts == 1) {
            // FirstBatch already sampled logical catch-up cost on its trailing
            // null row; one more in-budget null row must finalize immediately
            // under writer_mutex_ instead of starving publication.
            const bool valid = false;
            owner_->Append(4, VectorBatch<float>{1, nullptr, 2, &valid});
        }
    };
    auto guard = folly::makeGuard([&] {
        indexes_.reset();
        growing_build_test_hook = {};
    });

    FirstBatch();
    owner_->Flush();
    EXPECT_EQ(finalize_attempts, 1);
    const auto pin = Pin();
    ASSERT_TRUE(pin);
    EXPECT_EQ(pin.CoveredRowEnd(), 5);
    EXPECT_EQ(pin.Reader().Count(), 2);
}

TEST_F(AsyncGrowingVectorIndexTest,
       FlushWaitsForNullOnlyTailBeforePublication) {
    control_->build.Arm();
    FirstBatch();
    const bool entered = control_->build.WaitUntilEntered();
    if (!entered) {
        control_->build.Release();
        FAIL() << "background build did not reach the native engine";
    }
    // Longer than one staging slice but no new physical vectors. Flush is
    // the boundary used by load/reopen; a query in the meantime gets no pin.
    constexpr int64_t tail_rows = (1 << 20) + 17;
    const auto nulls = std::make_unique<bool[]>(tail_rows);
    owner_->Append(4, VectorBatch<float>{tail_rows, nullptr, 2, nulls.get()});
    auto flush = std::async(std::launch::async, [&] { owner_->Flush(); });
    EXPECT_EQ(flush.wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    EXPECT_FALSE(Pin());
    control_->build.Release();
    flush.get();
    const auto pin = Pin();
    ASSERT_TRUE(pin);
    EXPECT_EQ(pin.CoveredRowEnd(), 4 + tail_rows);
    EXPECT_EQ(pin.Reader().Count(), 2);
    const bool valid = true;
    owner_->Append(
        4 + tail_rows,
        VectorBatch<float>{1, source_->values.data() + 4, 2, &valid});
    EXPECT_EQ(Pin().CoveredRowEnd(), 5 + tail_rows);
    EXPECT_EQ(Pin().Reader().Count(), 3);
    EXPECT_EQ(pin.CoveredRowEnd(), 4 + tail_rows);
}

}  // namespace
}  // namespace milvus::index::test
