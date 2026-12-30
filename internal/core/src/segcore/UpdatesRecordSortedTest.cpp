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
#include <folly/futures/Future.h>
#include <folly/executors/ManualExecutor.h>
#include <array>
#include <chrono>
#include <future>
#include <limits>
#include <numeric>
#include <thread>
#include "segcore/UpdatesRecordSorted.h"
#include "common/ChunkTarget.h"
#include "storage/artifact/LocalDirectory.h"
#include "storage/ThreadPools.h"
#include "query/Plan.h"
#include "query/PlanImpl.h"
#include "query/PlanProto.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "test_utils/DataGen.h"
#include "test_utils/storage_test_utils.h"
#include "test_utils/index_test_utils.h"
#include "test_utils/cachinglayer_test_utils.h"
#include <map>
#include <optional>
#include <stdexcept>
#include "segcore/UpdatesRecord.h"
#include "segcore/UpdatesRecordReaders.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/INullReader.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/UpdatedFieldBatch.h"
#include "query/ExecPlanNodeVisitor.h"
#include <folly/ScopeGuard.h>

namespace milvus::segcore {
namespace {
class UpdatesRecordSortedTest : public ::testing::Test {
 protected:
    Schema schema;
    FieldId age{100};
    UpdatesRecord record;
    void
    SetUp() override {
        auto pk = schema.AddDebugField("pk", DataType::INT64);
        schema.set_primary_field_id(pk);
        age = schema.AddDebugField("age", DataType::INT64, true);
    }
    void
    Put(std::vector<int64_t> rows, Timestamp ts, std::optional<int64_t> value) {
        UpdateAssignment a{age, {}};
        if (value)
            a.literal.mutable_scalar_value()->set_long_data(*value);
        else
            a.literal.set_set_null(true);
        record.Apply(schema, 8, rows, ts, {a});
    }
    std::map<int64_t, std::optional<int64_t>>
    Visible(Timestamp ts) {
        std::map<int64_t, std::optional<int64_t>> result;
        record.VisitUpdates(age, ts, [&](int64_t row, const UpdateValue& v) {
            result[row] = std::holds_alternative<std::monostate>(v)
                              ? std::nullopt
                              : std::optional<int64_t>(std::get<int64_t>(v));
        });
        return result;
    }
};
TEST_F(UpdatesRecordSortedTest, GCSameFloorAndWorkerPublication) {
    folly::ManualExecutor executor;
    UpdatesRecord::Options options{5, &executor};
    size_t images = 0;
    options.map_part = [&](const uint8_t* data, size_t size) {
        ++images;
        auto owner = std::make_shared<std::vector<uint8_t>>(data, data + size);
        return std::shared_ptr<const uint8_t>(owner, owner->data());
    };
    UpdatesRecord subject(options);
    UpdateAssignment a{age, {}};
    for (int64_t ts = 1; ts <= 3; ++ts) {
        a.literal.mutable_scalar_value()->set_long_data(ts);
        subject.Apply(schema, 12, {0, 1, 2, 3, 4}, ts, {a});
    }
    executor.drain();
    // No intervening query, statistics call or write may be needed.
    ASSERT_EQ(images, 3);
    for (size_t expected : {2, 1, 1}) {
        subject.GC(3);
        EXPECT_EQ(subject.SortedStatistics().parts, expected);
        EXPECT_EQ(subject.Stats(age).entries, expected * 5);
        EXPECT_EQ(std::get<int64_t>(*subject.Lookup(age, 0, 3)), 3);
    }
    EXPECT_EQ(images, 3);
}

TEST_F(UpdatesRecordSortedTest, GCStrictPartThreshold) {
    for (int overlap : {2, 3}) {
        folly::ManualExecutor executor;
        UpdatesRecord subject({5, &executor});
        UpdateAssignment a{age, {}};
        a.literal.mutable_scalar_value()->set_long_data(8);
        subject.Apply(schema, 12, {0, 1, 2, 3, 4}, 10, {a});
        a.literal.set_set_null(true);
        subject.Apply(schema, 12, {0, 1, overlap == 3 ? 2 : 5, 6, 7}, 20, {a});
        executor.drain();
        subject.GC(19);
        EXPECT_EQ(subject.Stats(age).entries, 10);
        subject.GC(20);
        EXPECT_EQ(subject.Stats(age).entries, overlap == 3 ? 7 : 10);
        EXPECT_EQ(subject.SortedStatistics().parts, 2);
        EXPECT_EQ(subject.SortedStatistics().tail_entries, 0);
        EXPECT_TRUE(std::holds_alternative<std::monostate>(
            *subject.Lookup(age, 0, 20)));
        EXPECT_EQ(std::get<int64_t>(*subject.Lookup(age, 4, 20)), 8);
    }
}

TEST_F(UpdatesRecordSortedTest, GCPublishAndRetire) {
    folly::ManualExecutor executor;
    UpdatesRecord::Options options{5, &executor};
    std::weak_ptr<const uint8_t> first;
    std::promise<void> rebuilding, resume;
    int images = 0;
    options.map_part = [&](const uint8_t* data, size_t size) {
        auto owner = std::make_shared<std::vector<uint8_t>>(data, data + size);
        auto image = std::shared_ptr<const uint8_t>(owner, owner->data());
        if (++images == 1)
            first = image;
        if (images == 3)
            return std::shared_ptr<const uint8_t>{};  // Failed compaction.
        if (images == 4) {
            rebuilding.set_value();
            resume.get_future().wait();
        }
        return image;
    };
    UpdatesRecord subject(options);
    UpdateAssignment a{age, {}};
    a.literal.mutable_scalar_value()->set_long_data(10);
    subject.Apply(schema, 10001, {0, 1, 10000}, 1, {a});
    subject.Apply(schema, 10001, {0, 1}, 2, {a});
    a.literal.set_set_null(true);
    subject.Apply(schema, 10001, {0, 1, 2, 3, 4}, 3, {a});
    executor.drain();
    auto pin = first.lock();
    ASSERT_TRUE(pin);
    const auto before = subject.SortedStatistics().mapped_bytes;
    subject.GC(3);
    EXPECT_EQ(subject.Stats(age).entries, 10);
    auto worker = std::async(std::launch::async, [&] { subject.GC(3); });
    if (rebuilding.get_future().wait_for(std::chrono::seconds(5)) !=
        std::future_status::ready) {
        resume.set_value();
        FAIL() << "GC never started the replacement";
    }
    auto access = std::async(std::launch::async, [&] {
        EXPECT_EQ(subject.Stats(age).entries, 10);
        EXPECT_EQ(std::get<int64_t>(*subject.Lookup(age, 10000, 3)), 10);
        subject.Apply(schema, 10001, {10000}, 4, {a});
    });
    EXPECT_EQ(access.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    resume.set_value();
    worker.get();
    access.get();
    EXPECT_EQ(subject.Stats(age).entries, 7);
    EXPECT_LT(subject.SortedStatistics().mapped_bytes, before);
    EXPECT_FALSE(first.expired());
    pin.reset();
    EXPECT_TRUE(first.expired());
    EXPECT_EQ(std::get<int64_t>(*subject.Lookup(age, 10000, 3)), 10);
    EXPECT_TRUE(
        std::holds_alternative<std::monostate>(*subject.Lookup(age, 10000, 4)));
    TargetBitmap hits(10001, true), valid(10001, true);
    ASSERT_TRUE(
        subject.TryCorrectInt64Range(age, 3, 10, true, 10, true, hits, valid));
    EXPECT_FALSE(hits[0]);
    EXPECT_FALSE(valid[1]);
    EXPECT_TRUE(hits[10000]);
}

TEST_F(UpdatesRecordSortedTest, GCSkipsLargerRepackedImage) {
    folly::ManualExecutor executor;
    UpdatesRecord subject({8192, &executor});
    const auto field = schema.AddDebugField("small", DataType::INT8);
    UpdateAssignment a{field, {}};
    a.literal.mutable_scalar_value()->set_int_data(8);
    std::vector<int64_t> rows(4096);
    std::iota(rows.begin(), rows.end(), 0);
    subject.Apply(schema, 13025, rows, 1, {a});
    std::iota(rows.begin(), rows.end(), 4096);
    constexpr Timestamp later = (Timestamp{1} << 48) + 1;
    subject.Apply(schema, 13025, rows, later, {a});
    rows.resize(8192);
    std::iota(rows.begin(), rows.begin() + 3359, 0);
    std::iota(rows.begin() + 3359, rows.end(), 8192);
    subject.Apply(schema, 13025, rows, later + 1, {a});
    executor.drain();
    const auto before = subject.StoreStatistics().entry_and_membership_bytes;
    // Removing 41% would mix two previously narrow timestamp blocks.
    subject.GC(later + 1);
    EXPECT_EQ(subject.Stats(field).entries, 16384);
    EXPECT_EQ(subject.StoreStatistics().entry_and_membership_bytes, before);
}

TEST_F(UpdatesRecordSortedTest, Int64SetsWithHistoryAndTail) {
    folly::ManualExecutor executor;
    UpdatesRecord subject({3, &executor});
    auto put = [&](int row, Timestamp ts, std::optional<int64_t> value) {
        UpdateAssignment a{age, {}};
        if (value)
            a.literal.mutable_scalar_value()->set_long_data(*value);
        else
            a.literal.set_set_null(true);
        subject.Apply(schema, 4, {row}, ts, {a});
    };
    put(0, 1, 10);
    put(1, 2, INT64_MIN);
    put(0, 3, 20);
    put(1, 4, std::nullopt);
    put(2, 5, INT64_MAX);
    put(3, 6, 10);
    put(3, 7, 20);
    executor.drain();
    ASSERT_EQ(subject.SortedStatistics().parts, 2);
    for (Timestamp ts = 1; ts <= 7; ++ts) {
        for (bool negate : {true, false}) {
            for (const auto& terms :
                 {std::vector<int64_t>{},
                  std::vector<int64_t>{INT64_MAX, 10, INT64_MIN, 10}}) {
                TargetBitmap hits(4, false), valid(4, true);
                ASSERT_TRUE(subject.TryCorrectInt64Set(
                    age, ts, terms, negate, hits, valid));
                for (int row = 0; row < 4; ++row) {
                    auto v = subject.Lookup(age, row, ts);
                    if (!v) {
                        EXPECT_FALSE(hits[row]);
                        continue;
                    }
                    const auto* number = std::get_if<int64_t>(&*v);
                    EXPECT_EQ(valid[row], number != nullptr);
                    EXPECT_EQ(
                        hits[row],
                        number &&
                            ((std::find(terms.begin(), terms.end(), *number) !=
                              terms.end()) != negate));
                }
            }
        }
    }
}

TEST_F(UpdatesRecordSortedTest, SetNullClearsArithmeticOperand) {
    Put({0}, 100, std::nullopt);
    const int64_t offsets[]{0, 1};
    const int64_t base[]{std::numeric_limits<int64_t>::min(), 42};
    const auto patches = record.Gather(age, 100, offsets, 2);
    exec::UpdatedFieldBatch<int64_t> batch(base, {}, 2, patches, schema[age]);
    EXPECT_FALSE(batch.Validity()[0]);
    EXPECT_EQ(batch.Data()[0], 0);
    EXPECT_TRUE(batch.Validity()[1]);
    EXPECT_EQ(batch.Data()[1], 42);
}

TEST_F(UpdatesRecordSortedTest, FloatingPointTypesAndNulls) {
    auto f = schema.AddDebugField("f", DataType::FLOAT, true);
    auto d = schema.AddDebugField("d", DataType::DOUBLE, true);
    UpdateAssignment a{f, {}}, b{d, {}};
    a.literal.mutable_scalar_value()->set_float_data(1.25f);
    b.literal.mutable_scalar_value()->set_double_data(
        std::numeric_limits<double>::infinity());
    EXPECT_ANY_THROW(record.Apply(schema, 8, {0}, 100, {a, b}));
    EXPECT_FALSE(record.HasUpdates(f));
    EXPECT_ANY_THROW(record.Apply(schema, 8, {0}, 100, {{d, a.literal}}));
    a.literal.mutable_scalar_value()->set_float_data(
        std::numeric_limits<float>::quiet_NaN());
    EXPECT_ANY_THROW(record.Apply(schema, 8, {0}, 100, {a}));
    a.literal.mutable_scalar_value()->set_float_data(-1.25f);
    b.literal.mutable_scalar_value()->set_double_data(1.0000000000000002);
    EXPECT_ANY_THROW(record.Apply(schema, 8, {0}, 100, {{f, b.literal}}));
    record.Apply(schema, 8, {0}, 100, {a, b});
    a.literal.set_set_null(true);
    b.literal.set_set_null(true);
    record.Apply(schema, 8, {0}, 200, {a, b});
    EXPECT_EQ(std::get<float>(*record.Lookup(f, 0, 100)), -1.25f);
    EXPECT_EQ(std::get<double>(*record.Lookup(d, 0, 100)), 1.0000000000000002);
    for (auto field : {f, d}) {
        EXPECT_TRUE(std::holds_alternative<std::monostate>(
            *record.Lookup(field, 0, 200)));
    }
}

TEST_F(UpdatesRecordSortedTest, RejectMalformedArrayBeforePublishing) {
    auto field =
        schema.AddDebugArrayField("list", DataType::INT64, false, true);
    auto plain = schema.AddDebugArrayField("plain", DataType::INT64, false);
    UpdateAssignment scalar{age, {}};
    scalar.literal.mutable_scalar_value()->set_long_data(18);
    UpdateAssignment array{field, {}};
    auto* row = array.literal.mutable_array_value();
    row->mutable_long_data()->add_data(7);
    row->mutable_long_data()->add_data(0);
    row->add_valid_data(true);
    EXPECT_ANY_THROW(record.Apply(schema, 8, {0}, 100, {scalar, array}));
    EXPECT_FALSE(record.HasUpdates(age));
    EXPECT_FALSE(record.HasUpdates(field));
    row->add_valid_data(false);
    record.Apply(schema, 8, {0}, 100, {scalar, array});
    EXPECT_TRUE(record.HasUpdates(age));
    EXPECT_TRUE(record.HasUpdates(field));
    EXPECT_ANY_THROW(
        record.Apply(schema, 8, {0}, 101, {{plain, array.literal}}));
    EXPECT_FALSE(record.HasUpdates(plain));
}

TEST_F(UpdatesRecordSortedTest, CanonicalVersionsReplayAndGC) {
    Put({1, 0}, 100, 5);
    Put({0}, 200, 20);
    Put({1}, 200, std::nullopt);
    Put({2}, 190, 5);
    Put({2}, 200, 5);
    Put({3}, 150, 7);     // An older unseen fragment.
    Put({0, 1}, 100, 5);  // Replay the same cells in a different order.
    EXPECT_EQ(record.Stats(age).entries, 7);
    EXPECT_ANY_THROW(Put({0}, 100, 6));
    EXPECT_TRUE(Visible(99).empty());
    EXPECT_EQ(Visible(100),
              (std::map<int64_t, std::optional<int64_t>>{{0, 5}, {1, 5}}));
    const std::map<int64_t, std::optional<int64_t>> expected{
        {0, 20}, {1, std::nullopt}, {2, 5}, {3, 7}};
    EXPECT_EQ(Visible(200), expected);
    for (auto [row, value] : expected) {
        auto found = record.Lookup(age, row, 200);
        ASSERT_TRUE(found);
        if (value)
            EXPECT_EQ(std::get<int64_t>(*found), *value);
        else
            EXPECT_TRUE(std::holds_alternative<std::monostate>(*found));
    }
    record.GC(200);
    EXPECT_EQ(record.Stats(age).entries, 7);  // Raw tails stay intact.
    EXPECT_EQ(Visible(200), expected);
    Put({3}, 120, 100);  // Cannot resurrect collected identities.
    EXPECT_EQ(Visible(200), expected);
    int64_t offsets[]{2, 0, 7, 1};
    const auto patches = record.Gather(age, 200, offsets, 4);
    ASSERT_EQ(patches.size(), 3);
    EXPECT_EQ(patches[0].position, 0);
    EXPECT_EQ(patches[1].position, 1);
    EXPECT_EQ(patches[2].position, 3);
}
TEST_F(UpdatesRecordSortedTest,
       CancelBeforePublicationLeavesBothViewsUnchanged) {
    Put({0}, 100, 5);
    UpdateAssignment a{age, {}};
    a.literal.mutable_scalar_value()->set_long_data(9);
    EXPECT_ANY_THROW(record.Apply(schema, 8, {0, 1}, 200, {a}, [] {
        throw std::runtime_error("cancel before publication");
    }));
    EXPECT_EQ(Visible(200),
              (std::map<int64_t, std::optional<int64_t>>{{0, 5}}));
    EXPECT_EQ(record.Stats(age).entries, 1);
}
TEST(UpdatesRecordSchemaTest, PrepareNewFieldBeforeAdoption) {
    auto make_schema = [](int max_id, bool added) {
        proto::schema::CollectionSchema proto;
        auto* property = proto.add_properties();
        property->set_key("max_field_id");
        property->set_value(std::to_string(max_id));
        for (int id : {100, 101, 103}) {
            if (id == 103 && !added)
                continue;
            auto* field = proto.add_fields();
            field->set_fieldid(id);
            field->set_name("field" + std::to_string(id));
            field->set_data_type(milvus::proto::schema::Int64);
            field->set_is_primary_key(id == 100);
        }
        auto schema = Schema::ParseFrom(proto);
        schema->set_schema_version(max_id);
        return schema;
    };
    auto old = make_schema(102, false);
    auto next = make_schema(103, true);
    UpdatesRecord subject;
    subject.ApplyPending(old);
    UpdateAssignment known{FieldId(101), {}}, dropped{FieldId(102), {}},
        future{FieldId(103), {}};
    known.literal.mutable_scalar_value()->set_long_data(1);
    future.literal.mutable_scalar_value()->set_long_data(3);
    subject.Apply(*old, 2, {0}, 30, {known, dropped, future});
    EXPECT_EQ(std::get<int64_t>(*subject.Lookup(known.field, 0, 30)), 1);
    EXPECT_FALSE(subject.Lookup(future.field, 0, 30));
    future.literal.mutable_scalar_value()->set_long_data(2);
    subject.Apply(*old, 2, {0}, 20, {future});
    UpdateAssignment invalid{FieldId(103), {}};
    invalid.literal.set_set_null(true);
    UpdatesRecord rejected;
    rejected.ApplyPending(old);
    rejected.Apply(*old, 2, {0}, 20, {future});
    rejected.Apply(*old, 2, {1}, 30, {invalid});
    EXPECT_ANY_THROW(rejected.ApplyPending(next));
    EXPECT_FALSE(rejected.HasUpdates(future.field));
    EXPECT_ANY_THROW(rejected.ApplyPending(next));
    // A newer view without the field may finish preparing before the
    // intermediate view that still needs it.
    auto after_drop = make_schema(104, false);
    subject.ApplyPending(after_drop);
    subject.Apply(*after_drop, 2, {1}, 35, {future});
    subject.ApplyPending(next);
    ASSERT_TRUE(subject.Lookup(future.field, 0, 20));
    EXPECT_EQ(std::get<int64_t>(*subject.Lookup(future.field, 1, 35)), 2);
    EXPECT_EQ(std::get<int64_t>(*subject.Lookup(future.field, 0, 20)), 2);
    EXPECT_EQ(std::get<int64_t>(*subject.Lookup(future.field, 0, 30)), 3);
    // A stale prepare and a live mutation can both see the old physical schema.
    subject.ApplyPending(old);
    subject.Apply(*old, 2, {1}, 40, {future});
    EXPECT_EQ(std::get<int64_t>(*subject.Lookup(future.field, 1, 40)), 2);
    EXPECT_FALSE(subject.Lookup(dropped.field, 0, 40));
    subject.ApplyPending(next);
    EXPECT_EQ(subject.Stats(future.field).entries, 4);
}

TEST_F(UpdatesRecordSortedTest, RealSortedReaderLatestAndHistoricalValidity) {
    const std::array<int64_t, 8> values{5, 1, 5, 7, 1, 5, 10, 11};
    auto original = BuildTestScalarIndex<int64_t>(
        index::families::kSort, values.size(), values.data());
    Put({0}, 100, 20);  // Base hit becomes a miss.
    Put({1}, 100, 5);   // Base miss becomes a hit.
    Put({2}, 100, std::nullopt);
    Put({3}, 190, 5);
    Put({3}, 200, 20);  // A matching older version must not leak.
    for (auto ts : {Timestamp(99), Timestamp(100), Timestamp(200)}) {
        UpdateReadBinding binding{record, age, ts, DataType::INT64, true};
        auto corrected = binding.CorrectOriginalIndex(original.get());
        auto pred = dynamic_cast<const index::IScalarPredicateReader<int64_t>*>(
            corrected.get());
        auto nulls = dynamic_cast<const index::INullReader*>(corrected.get());
        ASSERT_NE(pred, nullptr);
        const auto before = record.Diagnostics();
        auto hits = pred->Range(5, true, 6, false);
        const int64_t terms[] = {5, 20, 5};
        auto included = pred->In(3, terms);
        auto excluded = pred->NotIn(3, terms);
        auto equal = pred->Range(5, index::CompareOp::Equal);
        auto different = pred->Range(5, index::CompareOp::NotEqual);
        auto lessEq = pred->Range(5, index::CompareOp::LessEqual);
        auto greaterThan = pred->Range(5, index::CompareOp::GreaterThan);
        auto less = pred->Range(5, index::CompareOp::LessThan);
        auto greater = pred->Range(5, index::CompareOp::GreaterEqual);
        auto validity = nulls->IsNotNull();
        for (size_t row = 0; row < values.size(); ++row) {
            const bool updated = ts >= 100 && row < 3;
            const bool valid = !(updated && row == 2);
            int64_t expected = updated ? (row == 0 ? 20 : 5) : values[row];
            if (ts >= 200 && row == 3)
                expected = 20;
            EXPECT_EQ(validity[row], valid);
            EXPECT_EQ(included[row],
                      valid && (expected == 5 || expected == 20));
            EXPECT_EQ(excluded[row], valid && expected != 5 && expected != 20);
            EXPECT_EQ(equal[row], valid && expected == 5);
            EXPECT_EQ(different[row], valid && expected != 5);
            EXPECT_EQ(lessEq[row], valid && expected <= 5);
            EXPECT_EQ(greaterThan[row], valid && expected > 5);
            EXPECT_EQ(less[row], valid && expected < 5);
            EXPECT_EQ(greater[row], valid && expected >= 5);
            EXPECT_EQ(hits[row], valid && expected >= 5 && expected < 6);
        }
        // This is the RED assertion for the new fast path, with a real base index.
        if (ts >= 200)
            EXPECT_EQ(record.Diagnostics().history_scans, before.history_scans);
    }
}

TEST_F(UpdatesRecordSortedTest, RealThresholdPublicationAndRepeatedCandidates) {
    constexpr size_t n = 500000;
    std::vector<int64_t> rows(n - 1);
    std::iota(rows.begin(), rows.end(), 0);
    UpdateAssignment a{age, {}};
    a.literal.mutable_scalar_value()->set_long_data(5);
    record.Apply(schema, n + 8, rows, 100, {a});
    auto state = record.SortedStatistics();
    EXPECT_EQ(state.prefix_entries, 0);
    EXPECT_EQ(state.tail_entries, n - 1);
    EXPECT_EQ(state.pending_builds, 0);
    record.Apply(schema, n + 8, {0, 1}, 100, {a});
    EXPECT_EQ(record.SortedStatistics().tail_entries, n - 1);
    record.Apply(schema, n + 8, {int64_t(n - 1)}, 101, {a});
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    do {
        state = record.SortedStatistics();
        if (state.prefix_entries == n)
            break;
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    } while (std::chrono::steady_clock::now() < deadline);
    ASSERT_EQ(state.prefix_entries, n);
    EXPECT_EQ(state.tail_entries, 0);
    EXPECT_EQ(state.builds, 1);
    TargetBitmap matches(n + 8, false), validity(n + 8, true);
    UpdatesRecord::ReadStats stats;
    ASSERT_TRUE(record.TryCorrectInt64Range(
        age, 101, 5, true, 6, false, matches, validity, &stats));
    EXPECT_EQ(matches.count(), n);
    EXPECT_EQ(stats.dictionary_probes, 0);
    a.literal.mutable_scalar_value()->set_long_data(20);
    record.Apply(schema, n + 8, {0}, 102, {a});
    a.literal.set_set_null(true);
    record.Apply(schema, n + 8, {1}, 102, {a});
    matches = TargetBitmap(n + 8, true);
    ASSERT_TRUE(record.TryCorrectInt64Range(
        age, 102, 5, true, 6, false, matches, validity, &stats));
    EXPECT_FALSE(matches[0]);
    EXPECT_FALSE(matches[1]);
    EXPECT_EQ(matches.count(), n - 2 + 8);  // Untouched base hits survive.
    EXPECT_FALSE(validity[1]);
    EXPECT_TRUE(validity[0]);
    EXPECT_EQ(stats.dictionary_probes,
              0);  // Each part corrects the previous result in place.
    EXPECT_EQ(stats.selected_offsets, n - 2);
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(age, 0, 101)), 5);
    ASSERT_TRUE(record.TryCorrectInt64Range(
        age, 101, 5, true, 6, false, matches, validity));
    EXPECT_TRUE(matches[0]);
    EXPECT_TRUE(matches[1]);
    EXPECT_TRUE(validity[1]);
    // Existing reader Count() can clip the physical row domain.
    matches = TargetBitmap(3, true);
    validity = TargetBitmap(3, true);
    ASSERT_TRUE(record.TryCorrectInt64Range(
        age, 102, 5, true, 6, false, matches, validity));
    EXPECT_EQ(matches.count(), 1);
    EXPECT_TRUE(matches[2]);
}

TEST_F(UpdatesRecordSortedTest,
       ComplementPreservesLatestVersionsAcrossPrefixFrozenAndActive) {
    folly::ManualExecutor executor;
    UpdatesRecord subject({8, &executor});
    const std::array<int64_t, 16> base{
        5, 5, 5, 5, 5, 5, 5, 5, 30, 5, 30, 5, 5, 30, 5, 30};
    std::vector<std::map<Timestamp, std::optional<int64_t>>> history(
        base.size());
    const auto put = [&](int64_t row,
                         Timestamp ts,
                         std::optional<int64_t> value) {
        UpdateAssignment assignment{age, {}};
        if (value)
            assignment.literal.mutable_scalar_value()->set_long_data(*value);
        else
            assignment.literal.set_set_null(true);
        subject.Apply(schema, base.size(), {row}, ts, {assignment});
        history[row][ts] = value;
    };
    auto original = BuildTestScalarIndex<int64_t>(
        index::families::kSort, base.size(), base.data());
    const auto check = [&](Timestamp ts, size_t rows) {
        for (auto [lower, upper] : {std::pair<int64_t, int64_t>{0, 10},
                                    {5, 5},
                                    {5, 30},
                                    {30, 40},
                                    {-10, 100},
                                    {40, 50},
                                    {30, 5}}) {
            for (bool li : {false, true}) {
                for (bool ui : {false, true}) {
                    const auto match = [&](int64_t value) {
                        return (li ? value >= lower : value > lower) &&
                               (ui ? value <= upper : value < upper);
                    };
                    UpdateReadBinding binding{
                        subject, age, ts, DataType::INT64, true};
                    auto corrected =
                        binding.CorrectOriginalIndex(original.get());
                    auto* predicate = dynamic_cast<
                        const index::IScalarPredicateReader<int64_t>*>(
                        corrected.get());
                    auto* nulls = dynamic_cast<const index::INullReader*>(
                        corrected.get());
                    auto actual = predicate->Range(lower, li, upper, ui);
                    auto valid = nulls->IsNotNull();
                    TargetBitmap direct(rows, false), direct_valid(rows, true);
                    for (size_t row = 0; row < rows; ++row)
                        direct[row] = match(base[row]);
                    const auto unchanged = direct.clone();
                    UpdatesRecord::ReadStats stats;
                    const bool fast = subject.TryCorrectInt64Range(age,
                                                                   ts,
                                                                   lower,
                                                                   li,
                                                                   upper,
                                                                   ui,
                                                                   direct,
                                                                   direct_valid,
                                                                   &stats);
                    size_t selected = 0;
                    for (size_t row = 0; row < base.size(); ++row) {
                        std::optional<int64_t> value = base[row];
                        const auto end = history[row].upper_bound(ts);
                        const bool updated = end != history[row].begin();
                        if (updated)
                            value = std::prev(end)->second;
                        const bool hit = value && match(*value);
                        EXPECT_EQ(actual[row], hit) << row << " at " << ts;
                        EXPECT_EQ(valid[row], value.has_value());
                        if (row < rows) {
                            selected += updated && hit;
                            if (fast) {
                                EXPECT_EQ(direct[row], hit);
                                EXPECT_EQ(direct_valid[row], value.has_value());
                            } else {
                                EXPECT_EQ(direct[row], unchanged[row]);
                            }
                        }
                    }
                    if (fast)
                        EXPECT_EQ(stats.selected_offsets, selected);
                }
            }
        }
    };
    for (int64_t row = 0; row < 6; ++row) put(row, 100, 5);
    put(6, 100, 30);
    put(7, 100, std::nullopt);
    executor.drain();
    ASSERT_EQ(subject.SortedStatistics().prefix_entries, 8);
    const auto before = subject.SortedStatistics();
    TargetBitmap hits(base.size(), false), valid(base.size(), true);
    UpdatesRecord::ReadStats stats;
    ASSERT_TRUE(subject.TryCorrectInt64Range(
        age, 100, 0, true, 10, false, hits, valid, &stats));
    EXPECT_EQ(stats.scanned_entries, 2);  // One miss and one NULL.
    EXPECT_EQ(stats.dictionary_probes, 0);
    EXPECT_EQ(stats.selected_offsets, 6);
    check(100, base.size());
    EXPECT_EQ(subject.SortedStatistics().owned_bytes, before.owned_bytes);
    EXPECT_EQ(subject.SortedStatistics().mask_bytes, before.mask_bytes);

    put(0, 200, 30);  // Prefix hit becomes a frozen miss.
    put(6, 200, 5);   // Stale prefix miss must not clear the latest hit.
    put(1, 200, std::nullopt);
    put(7, 200, 5);
    put(8, 200, 5);
    put(9, 200, 30);
    put(10, 200, std::nullopt);
    put(11, 200, 5);
    ASSERT_EQ(subject.SortedStatistics().pending_builds, 1);
    check(200, base.size());
    put(0, 300, 5);  // Stale frozen miss must not clear the active hit.
    put(6, 300, 30);
    put(8, 300, std::nullopt);
    put(9, 300, 5);
    put(10, 300, 5);
    put(11, 300, std::nullopt);
    put(12, 300, 30);
    ASSERT_EQ(subject.SortedStatistics().prefix_entries, 8);
    ASSERT_EQ(subject.SortedStatistics().tail_entries, 15);
    for (auto ts :
         {Timestamp(99), Timestamp(100), Timestamp(200), Timestamp(300)}) {
        check(ts, base.size());
        check(ts,
              3);  // A clipped reader must preserve its physical row domain.
    }
    // Read both while a merge is pending and after its frozen tail is published.
    for (int i = 0; i < 3; ++i) {
        executor.drain();
        subject.SortedStatistics();
        check(300, base.size());
    }
    EXPECT_EQ(subject.SortedStatistics().prefix_entries, 16);
    EXPECT_EQ(subject.SortedStatistics().tail_entries, 7);
    put(14, 400, 30);
    executor.drain();
    ASSERT_EQ(subject.SortedStatistics().prefix_entries, 24);
    EXPECT_EQ(subject.SortedStatistics().tail_entries, 0);
    check(400, base.size());
    check(400, 3);
}

TEST(UpdatesRecordSortedRetrieveTest, RealSealedRangeMVCCAndOutputLookup) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto age = schema->AddDebugField("age", DataType::INT64);
    schema->set_primary_field_id(pk);
    const std::array<int64_t, 8> values{5, 1, 5, 7, 1, 5, 10, 11};
    auto data = DataGen(schema, values.size());
    for (auto& f : *data.raw_->mutable_fields_data()) {
        auto* column = f.mutable_scalars()->mutable_long_data()->mutable_data();
        for (size_t i = 0; i < values.size(); ++i)
            column->Set(i, f.field_id() == pk.get() ? int64_t(i) : values[i]);
    }
    std::fill(data.timestamps_.begin(), data.timestamps_.end(), 10);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto index = BuildTestScalarIndex<int64_t>(
        index::families::kSort, values.size(), values.data());
    LoadIndexInfo load;
    load.field_id = age.get();
    load.field_type = DataType::INT64;
    load.index_params = GenIndexParams(index.get(), index::families::kSort);
    SetTestIndexMetadata(load, *index, index::families::kSort);
    load.index = CreateTestIndex("update-soa-retrieve", std::move(index));
    segment->LoadIndex(load);
    ASSERT_TRUE(segment->HasIndex(age));
    IdArray ids;
    UpdateAssignment assignment{age, {}};
    for (auto [key, value] :
         {std::pair<int64_t, int64_t>{0, 20}, {1, 5}, {2, 20}}) {
        ids.mutable_int_id()->clear_data();
        ids.mutable_int_id()->add_data(key);
        assignment.literal.mutable_scalar_value()->set_long_data(value);
        segment->ApplyUpdates(ids, 100, {assignment});
    }
    proto::plan::PlanNode plan_node;
    plan_node.add_output_field_ids(pk.get());
    plan_node.add_output_field_ids(age.get());
    auto* query = plan_node.mutable_query();
    query->set_limit(8);
    auto* range = query->mutable_predicates()->mutable_binary_range_expr();
    range->mutable_column_info()->set_field_id(age.get());
    range->mutable_column_info()->set_data_type(proto::schema::Int64);
    range->mutable_lower_value()->set_int64_val(5);
    range->mutable_upper_value()->set_int64_val(6);
    range->set_lower_inclusive(true);
    range->set_upper_inclusive(false);
    auto plan =
        milvus::query::ProtoParser(schema).CreateRetrievePlan(plan_node);
    auto result = segment->Retrieve(
        nullptr, plan.get(), 100, DEFAULT_MAX_OUTPUT_SIZE, false);
    ASSERT_EQ(result->offset_size(), 2);
    EXPECT_EQ(result->offset(0), 1);
    EXPECT_EQ(result->offset(1), 5);
    EXPECT_EQ(result->fields_data(1).scalars().long_data().data(0), 5);
    auto historical = segment->Retrieve(
        nullptr, plan.get(), 99, DEFAULT_MAX_OUTPUT_SIZE, false);
    ASSERT_EQ(historical->offset_size(), 3);
    EXPECT_EQ(historical->offset(0), 0);
    EXPECT_EQ(historical->offset(1), 2);
    ids.mutable_int_id()->clear_data();
    ids.mutable_int_id()->add_data(5);
    Timestamp deleted_at = 150;
    segment->Delete(1, &ids, &deleted_at);
    result = segment->Retrieve(
        nullptr, plan.get(), 200, DEFAULT_MAX_OUTPUT_SIZE, false);
    ASSERT_EQ(result->offset_size(), 1);
    EXPECT_EQ(result->offset(0), 1);
}

TEST(UpdatesRecordSortedRetrieveTest, FloatingPointFiltersAndOutput) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto f = schema->AddDebugField("f", DataType::FLOAT);
    auto d = schema->AddDebugField("d", DataType::DOUBLE);
    schema->set_primary_field_id(pk);
    constexpr int64_t rows = 8;
    auto data = DataGen(schema, rows);
    for (auto& field : *data.raw_->mutable_fields_data()) {
        auto* values = field.mutable_scalars();
        for (int i = 0; i < rows; ++i) {
            if (field.field_id() == pk.get())
                values->mutable_long_data()->set_data(i, i);
            else if (field.field_id() == f.get())
                values->mutable_float_data()->set_data(i, 0);
            else
                values->mutable_double_data()->set_data(i, 0);
        }
    }
    std::fill(data.timestamps_.begin(), data.timestamps_.end(), 10);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    std::array<double, rows> base{};
    auto index =
        BuildTestScalarIndex<double>(index::families::kSort, rows, base.data());
    LoadIndexInfo load;
    load.field_id = d.get();
    load.field_type = DataType::DOUBLE;
    load.index_params = GenIndexParams(index.get(), index::families::kSort);
    SetTestIndexMetadata(load, *index, index::families::kSort);
    load.index = CreateTestIndex("update-double", std::move(index));
    segment->LoadIndex(load);
    ASSERT_TRUE(segment->HasIndex(d));
    IdArray ids;
    ids.mutable_int_id()->add_data(3);
    UpdateAssignment a{f, {}}, b{d, {}};
    a.literal.mutable_scalar_value()->set_float_data(1.25f);
    b.literal.mutable_scalar_value()->set_double_data(1.0000000000000002);
    segment->ApplyUpdates(ids, 100, {a, b});

    for (auto field : {f, d}) {
        proto::plan::PlanNode node;
        node.add_output_field_ids(pk.get());
        node.add_output_field_ids(f.get());
        node.add_output_field_ids(d.get());
        auto* query = node.mutable_query();
        query->set_limit(rows);
        auto* range = query->mutable_predicates()->mutable_binary_range_expr();
        range->mutable_column_info()->set_field_id(field.get());
        range->mutable_column_info()->set_data_type(
            field == f ? proto::schema::Float : proto::schema::Double);
        range->mutable_lower_value()->set_float_val(1);
        range->mutable_upper_value()->set_float_val(2);
        range->set_lower_inclusive(true);
        range->set_upper_inclusive(false);
        auto plan = milvus::query::ProtoParser(schema).CreateRetrievePlan(node);
        auto before = segment->Retrieve(
            nullptr, plan.get(), 99, DEFAULT_MAX_OUTPUT_SIZE, false);
        EXPECT_EQ(before->offset_size(), 0);
        auto result = segment->Retrieve(
            nullptr, plan.get(), 100, DEFAULT_MAX_OUTPUT_SIZE, false);
        ASSERT_EQ(result->offset_size(), 1);
        EXPECT_EQ(result->offset(0), 3);
        EXPECT_EQ(result->fields_data(1).scalars().float_data().data(0), 1.25f);
        EXPECT_EQ(result->fields_data(2).scalars().double_data().data(0),
                  1.0000000000000002);
    }
}

TEST(UpdatesRecordSortedRetrieveTest, WarmBaseCacheCannotHideVisibleUpdates) {
    using exec::ExprResCacheManager;
    auto& cache = ExprResCacheManager::Instance();
    ExprResCacheManager::SetEnabled(false);
    cache.Clear();
    auto cleanup = folly::makeGuard([&] {
        cache.Clear();
        ExprResCacheManager::SetEnabled(false);
    });
    exec::CacheConfig config;
    config.mode = exec::CacheMode::Memory;
    config.mem_max_bytes = 1 << 20;
    config.materialization_max_bytes = 1 << 20;
    config.mem_min_eval_duration_us = 0;
    config.admission_threshold = 1;
    ASSERT_TRUE(cache.SetConfig(config));
    ExprResCacheManager::SetEnabled(true);

    for (bool indexed : {false, true}) {
        for (bool whole_filter : {false, true}) {
            SCOPED_TRACE(testing::Message() << indexed << "/" << whole_filter);
            cache.Clear();
            auto schema = std::make_shared<Schema>();
            auto pk = schema->AddDebugField("pk", DataType::INT64);
            auto age = schema->AddDebugField("age", DataType::INT64, true);
            schema->set_primary_field_id(pk);
            constexpr int64_t rows = 64;
            auto data = DataGen(schema, rows);
            std::array<int64_t, rows> base;
            base.fill(5);
            for (auto& field : *data.raw_->mutable_fields_data()) {
                auto* scalars = field.mutable_scalars();
                auto* values = scalars->mutable_long_data()->mutable_data();
                for (int64_t i = 0; i < rows; ++i)
                    values->Set(i, field.field_id() == pk.get() ? i : 5);
                if (field.field_id() == age.get()) {
                    scalars->clear_valid_data();
                    for (int64_t i = 0; i < rows; ++i)
                        scalars->add_valid_data(true);
                }
            }
            std::fill(data.timestamps_.begin(), data.timestamps_.end(), 10);
            auto segment = CreateSealedWithFieldDataLoaded(schema, data);
            auto* sealed =
                dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
            ASSERT_NE(sealed, nullptr);
            if (indexed) {
                auto index = BuildTestScalarIndex<int64_t>(
                    index::families::kSort, rows, base.data());
                LoadIndexInfo load;
                load.field_id = age.get();
                load.field_type = DataType::INT64;
                load.index_params =
                    GenIndexParams(index.get(), index::families::kSort);
                SetTestIndexMetadata(load, *index, index::families::kSort);
                load.index = CreateTestIndex("update-cache", std::move(index));
                segment->LoadIndex(load);
            }
            proto::plan::GenericValue value;
            value.set_int64_val(5);
            auto predicate = std::make_shared<expr::UnaryRangeFilterExpr>(
                expr::ColumnInfo(age, DataType::INT64),
                proto::plan::Equal,
                value);
            auto filter = std::make_shared<plan::FilterBitsNode>(
                DEFAULT_PLANNODE_ID, predicate);
            auto check = [&](Timestamp ts, bool updated) {
                auto lease =
                    sealed->AcquireReadLease(folly::CancellationToken());
                auto context = std::make_shared<exec::QueryContext>(
                    "update-cache", segment.get(), rows, ts);
                context->set_read_snapshot(segment->CaptureReadSnapshot());
                context->set_enable_expr_cache(whole_filter);
                context->set_enable_sub_expr_cache_write(!whole_filter);
                auto fragment = plan::PlanFragment(filter);
                auto result =
                    query::ExecPlanNodeVisitor::ExecuteTask(fragment, context);
                auto bits = std::static_pointer_cast<ColumnVector>(
                    result->childrens()[0]);
                TargetBitmapView excluded(bits->GetRawData(), bits->size());
                for (int64_t i = 0; i < rows; ++i)
                    EXPECT_EQ(excluded[i], updated && i < 2);
            };
            check(99, false);
            check(99, false);
            ASSERT_GT(cache.GetEntryCount(), 0);
            IdArray ids;
            ids.mutable_int_id()->add_data(0);
            UpdateAssignment assignment{age, {}};
            assignment.literal.mutable_scalar_value()->set_long_data(20);
            segment->ApplyUpdates(ids, 100, {assignment});
            ids.mutable_int_id()->set_data(0, 1);
            assignment.literal.set_set_null(true);
            segment->ApplyUpdates(ids, 100, {assignment});
            check(100, true);
            check(99, false);
            check(100, true);
            if (indexed) {
                segment->DropFieldData(age);
                ASSERT_FALSE(segment->HasFieldData(age));
            }
            auto snapshot = segment->CaptureReadSnapshot();
            for (Timestamp ts : {99, 100}) {
                OpContext op;
                auto context = std::make_shared<exec::QueryContext>(
                    "update-project", segment.get(), rows, ts);
                context->set_op_context(&op);
                context->set_read_schema(schema);
                context->set_read_snapshot(snapshot);
                auto mvcc = std::make_shared<plan::MvccNode>(
                    "update_mvcc", std::vector<plan::PlanNodePtr>{});
                auto project = std::make_shared<plan::ProjectNode>(
                    "update_project",
                    std::vector<FieldId>{age},
                    std::vector<std::string>{"age"},
                    std::vector<DataType>{DataType::INT64},
                    std::vector<plan::PlanNodePtr>{mvcc});
                auto fragment = plan::PlanFragment(project);
                auto output =
                    query::ExecPlanNodeVisitor::ExecuteTask(fragment, context);
                ASSERT_EQ(output->size(), rows);
                auto column =
                    std::static_pointer_cast<ColumnVector>(output->child(0));
                for (int64_t i = 0; i < rows; ++i) {
                    const bool valid = ts < 100 || i != 1;
                    EXPECT_EQ(column->ValidAt(i), valid);
                    if (valid)
                        EXPECT_EQ(column->ValueAt<int64_t>(i),
                                  ts == 100 && i == 0 ? 20 : 5);
                }
            }
        }
    }
}

class BlockLowWorkers {
 public:
    BlockLowWorkers() {
        auto& pool = ThreadPools::GetExecutor(LOW);
        gate = release.get_future().share();
        for (size_t i = 0; i < pool.numThreads(); ++i) {
            tasks.push_back(
                folly::via(&pool, [wait = gate] { wait.wait(); }).semi());
        }
    }
    ~BlockLowWorkers() {
        Release();
        for (auto& task : tasks) std::move(task).get();
    }
    void
    Release() {
        if (!released) {
            released = true;
            release.set_value();
        }
    }

 private:
    std::promise<void> release;
    std::shared_future<void> gate;
    std::vector<folly::SemiFuture<folly::Unit>> tasks;
    bool released = false;
};

TEST_F(UpdatesRecordSortedTest,
       PendingBuildGCAndOldFragmentCannotPublishStaleData) {
    folly::ManualExecutor executor;
    UpdatesRecord subject({4, &executor});
    UpdateAssignment a{age, {}};
    a.literal.mutable_scalar_value()->set_long_data(5);
    subject.Apply(schema, 8, {0, 1, 2, 3}, 100, {a});
    a.literal.mutable_scalar_value()->set_long_data(20);
    subject.Apply(schema, 8, {0}, 120, {a});
    a.literal.mutable_scalar_value()->set_long_data(40);
    subject.Apply(schema, 8, {0}, 200, {a});
    subject.GC(150);  // No published parts yet.
    ASSERT_EQ(subject.Stats(age).entries, 6);
    EXPECT_EQ(subject.SortedStatistics().prefix_entries, 0);
    subject.GC(180);
    EXPECT_EQ(subject.SortedStatistics().prefix_entries, 0);
    a.literal.mutable_scalar_value()->set_long_data(7);
    subject.Apply(schema, 8, {4}, 190, {a});  // Older unseen fragment.
    EXPECT_EQ(subject.SortedStatistics().prefix_entries, 0);
    subject.GC(210);  // Preserve unordered history.
    ASSERT_EQ(subject.Stats(age).entries, 7);
    EXPECT_EQ(subject.SortedStatistics().prefix_entries, 0);
    EXPECT_EQ(subject.SortedStatistics().pending_builds, 1);
    executor.drain();
    const auto stats = subject.SortedStatistics();
    ASSERT_EQ(stats.pending_builds, 0);
    ASSERT_EQ(stats.prefix_entries, 4);
    ASSERT_EQ(stats.tail_entries, 3);
    EXPECT_EQ(stats.parts, 1);
    TargetBitmap matches(8, false), validity(8, true);
    ASSERT_TRUE(subject.TryCorrectInt64Range(
        age, 210, 5, true, 6, false, matches, validity));
    EXPECT_EQ(matches.count(), 3);
    EXPECT_FALSE(matches[0]);
    matches = TargetBitmap(8, false);
    ASSERT_TRUE(subject.TryCorrectInt64Range(
        age, 210, 40, true, 41, false, matches, validity));
    EXPECT_EQ(matches.count(), 1);
    EXPECT_TRUE(matches[0]);
    EXPECT_EQ(std::get<int64_t>(*subject.Lookup(age, 4, 210)), 7);
}

TEST_F(UpdatesRecordSortedTest, TimestamptzDoesNotCreateExpressionCopy) {
    folly::ManualExecutor executor;
    UpdatesRecord subject({2, &executor});
    auto ts = schema.AddDebugField("event_time", DataType::TIMESTAMPTZ, true);
    UpdateAssignment a{ts, {}};
    a.literal.mutable_scalar_value()->set_timestamptz_data(1000);
    subject.Apply(schema, 4, {0, 1}, 100, {a});
    subject.Apply(schema, 4, {2}, 90, {a});
    subject.GC(100);
    const auto stats = subject.SortedStatistics();
    EXPECT_EQ(stats.owned_bytes, 0);
    EXPECT_EQ(stats.mask_bytes, 0);
    EXPECT_EQ(stats.pending_builds, 0);
    EXPECT_EQ(stats.tail_entries, 0);
    EXPECT_EQ(std::get<int64_t>(*subject.Lookup(ts, 2, 100)), 1000);
    EXPECT_EQ(subject.VisitUpdates(ts, 100, [](int64_t, const UpdateValue&) {})
                  .selected_offsets,
              3);
}

class RejectOnceExecutor : public folly::Executor {
 public:
    size_t attempts = 0;
    folly::ManualExecutor queue;
    void
    add(folly::Func f) override {
        if (++attempts == 1)
            throw std::runtime_error("injected submission failure");
        queue.add(std::move(f));
    }
};

TEST_F(UpdatesRecordSortedTest, FailedSubmissionUsesRawAndRetriesWhileIdle) {
    RejectOnceExecutor executor;
    std::function<void()> retry;
    UpdatesRecord::Options options{2, &executor};
    options.defer_retry = [&](auto delay, auto callback) {
        EXPECT_EQ(delay, std::chrono::seconds(1));
        retry = std::move(callback);
    };
    UpdatesRecord subject(options);
    UpdateAssignment a{age, {}};
    a.literal.mutable_scalar_value()->set_long_data(5);
    subject.Apply(schema, 4, {0, 1}, 100, {a});
    for (int i = 0; i < 3; ++i) {
        TargetBitmap matches(4, false), validity(4, true);
        ASSERT_TRUE(subject.TryCorrectInt64Range(
            age, 100, 5, true, 6, false, matches, validity));
        EXPECT_EQ(matches.count(), 2);
        EXPECT_EQ(executor.attempts, 1);
    }
    auto stats = subject.SortedStatistics();
    EXPECT_EQ(stats.build_failures, 1);
    EXPECT_EQ(executor.attempts, 1);
    ASSERT_TRUE(retry);
    retry();
    retry();  // Stale delivery cannot submit the same tail twice.
    EXPECT_EQ(executor.attempts, 2);
    executor.queue.drain();
    stats = subject.SortedStatistics();
    ASSERT_EQ(stats.pending_builds, 0);
    EXPECT_EQ(stats.prefix_entries, 2);
    EXPECT_EQ(stats.tail_entries, 0);
    EXPECT_EQ(stats.builds, 1);
}

TEST_F(UpdatesRecordSortedTest,
       ConcurrentAppendAndNaturalPublicationKeepCompleteCoverage) {
    constexpr size_t n = 4096, batch = 64;
    UpdatesRecord subject({256, nullptr});
    UpdateAssignment a{age, {}};
    a.literal.mutable_scalar_value()->set_long_data(5);
    std::atomic<bool> finished{false};
    std::exception_ptr error;
    std::thread writer([&] {
        try {
            for (size_t start = 0; start < n; start += batch) {
                std::vector<int64_t> offsets(batch);
                std::iota(offsets.begin(), offsets.end(), start);
                subject.Apply(schema, n, offsets, 100 + start, {a});
                std::this_thread::yield();
            }
        } catch (...) {
            error = std::current_exception();
        }
        finished.store(true);
    });
    size_t previous = 0;
    do {
        TargetBitmap matches(n, false), validity(n, true);
        if (subject.TryCorrectInt64Range(
                age, n + 100, 5, true, 6, false, matches, validity)) {
            const auto count = matches.count();
            EXPECT_GE(count, previous);
            EXPECT_EQ(count % batch, 0);
            for (size_t i = 0; i < n; ++i) EXPECT_EQ(matches[i], i < count);
            previous = count;
        }
    } while (!finished.load());
    writer.join();
    EXPECT_EQ(error, nullptr);
    TargetBitmap matches(n, false), validity(n, true);
    ASSERT_TRUE(subject.TryCorrectInt64Range(
        age, n + 100, 5, true, 6, false, matches, validity));
    EXPECT_EQ(matches.count(), n);
}

TEST_F(UpdatesRecordSortedTest, DestroyOwnerWithQueuedBuild) {
    BlockLowWorkers blocked;
    std::vector<int64_t> rows(500000);
    std::iota(rows.begin(), rows.end(), 0);
    UpdateAssignment a{age, {}};
    a.literal.mutable_scalar_value()->set_long_data(5);
    {
        UpdatesRecord temporary;
        temporary.Apply(schema, rows.size(), rows, 100, {a});
        ASSERT_EQ(temporary.SortedStatistics().pending_builds, 1);
    }
    blocked.Release();
}

TEST_F(UpdatesRecordSortedTest, MultiplePartsLocalVersionsAndRawTail) {
    folly::ManualExecutor executor;
    UpdatesRecord subject({3, &executor});
    auto add =
        [&](std::vector<int64_t> rows, Timestamp ts, std::optional<int64_t> v) {
            UpdateAssignment a{age, {}};
            if (v)
                a.literal.mutable_scalar_value()->set_long_data(*v);
            else
                a.literal.set_set_null(true);
            subject.Apply(schema, 10001, rows, ts, {a});
        };
    add({0, 10000}, 10, 5);
    add({0}, 11, 40);
    add({0, 1, 2, 3}, 12, 5);
    add({1}, 13, std::nullopt);
    auto check = [&](bool has_late_version = false) {
        for (auto ts : {9, 10, 11, 12, 13}) {
            TargetBitmap hits(10001, false), valid(10001, true);
            ASSERT_TRUE(subject.TryCorrectInt64Range(
                age, ts, 5, true, 6, false, hits, valid));
            EXPECT_EQ(hits[0], ts == 10 || ts >= 12);
            EXPECT_EQ(hits[10000], ts >= 10);
            EXPECT_EQ(hits[1], ts == 12);
            EXPECT_EQ(valid[1], ts != 13);
            EXPECT_EQ(hits[3], ts >= 12);
            int64_t rows[] = {3, 1, 0, 1, 500, 10000};
            auto patches = subject.Gather(age, ts, rows, 6);
            if (ts == 9 && has_late_version) {
                // The value at TS 8 is visible even though the predicate misses.
                ASSERT_EQ(patches.size(), 1);
                EXPECT_EQ(patches[0].position, 2);
                EXPECT_EQ(std::get<int64_t>(patches[0].value), 9);
            } else {
                EXPECT_EQ(patches.size(), ts < 10 ? 0 : ts < 12 ? 2 : 5);
            }
        }
    };
    check();
    while (subject.SortedStatistics().pending_builds) {
        executor.drain();
        check();
    }
    auto stats = subject.SortedStatistics();
    EXPECT_EQ(stats.parts, 2);
    EXPECT_EQ(stats.prefix_entries, 6);
    EXPECT_EQ(stats.index_entries, 5);
    EXPECT_EQ(stats.tail_entries, 2);
    add({0}, 10, 5);
    EXPECT_ANY_THROW(add({0}, 10, 99));
    add({0}, 8, 9);
    check(true);
}

TEST_F(UpdatesRecordSortedTest, WorkerPublishesMappedPartsWhileIdle) {
    auto dir = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "update-parts-XXXXXX",
        "update test");
    folly::ManualExecutor executor;
    UpdatesRecord::Options options{2, &executor};
    size_t images = 0;
    options.map_part = [&](const uint8_t* data,
                           size_t size) -> std::shared_ptr<const uint8_t> {
        auto target = std::make_shared<MmapChunkTarget>(
            dir->Path() + "/" + std::to_string(++images),
            false,
            size,
            storage::io::Priority::LOW);
        target->write(data, size);
        const auto* image = reinterpret_cast<const uint8_t*>(target->release());
        return {target, image};
    };
    {
        UpdatesRecord subject(options);
        UpdateAssignment a{age, {}};
        a.literal.mutable_scalar_value()->set_long_data(5);
        subject.Apply(schema, 8, {1, 2, 3, 4}, 10, {a});
        executor.drain();
        ASSERT_EQ(images, 2);
        EXPECT_EQ(std::get<int64_t>(*subject.Lookup(age, 1, 10)), 5);
        ASSERT_EQ(images, 2);
        EXPECT_EQ(std::get<int64_t>(*subject.Lookup(age, 4, 10)), 5);
        TargetBitmap hits(8, false), valid(8, true);
        ASSERT_TRUE(subject.TryCorrectInt64Range(
            age, 10, 5, true, 6, false, hits, valid));
        EXPECT_EQ(hits.count(), 4);
        ASSERT_EQ(subject.SortedStatistics().parts, 2);
    }
    EXPECT_TRUE(std::filesystem::is_empty(dir->Path()));
}

TEST_F(UpdatesRecordSortedTest, FailedImageKeepsFrozenInputReadable) {
    folly::ManualExecutor executor;
    UpdatesRecord::Options options{2, &executor};
    bool fail = true;
    std::function<void()> retry;
    options.defer_retry = [&](auto, auto callback) {
        retry = std::move(callback);
    };
    options.map_part = [&](const uint8_t* data,
                           size_t size) -> std::shared_ptr<const uint8_t> {
        if (fail)
            return {};
        auto image = std::make_shared<std::vector<uint8_t>>(data, data + size);
        return {image, image->data()};
    };
    UpdatesRecord subject(options);
    UpdateAssignment a{age, {}};
    a.literal.mutable_scalar_value()->set_long_data(3);
    subject.Apply(schema, 8, {1, 2}, 10, {a});
    executor.drain();
    auto state = subject.SortedStatistics();
    EXPECT_EQ(state.build_failures, 1);
    ASSERT_EQ(state.tail_entries, 2);
    EXPECT_EQ(std::get<int64_t>(*subject.Lookup(age, 1, 10)), 3);
    fail = false;
    ASSERT_TRUE(retry);
    retry();
    executor.drain();
    EXPECT_GT(subject.SortedStatistics().mapped_bytes, 0);
    EXPECT_EQ(std::get<int64_t>(*subject.Lookup(age, 2, 10)), 3);
}
}  // namespace
}  // namespace milvus::segcore

namespace milvus::segcore {
TEST(UpdatesRecordCompactTest, NarrowOffsetsAndAtomicFields) {
    Schema schema;
    auto pk = schema.AddDebugField("pk", DataType::INT64);
    schema.set_primary_field_id(pk);
    auto a = schema.AddDebugField("a", DataType::INT64);
    auto b = schema.AddDebugField("b", DataType::INT64);
    UpdatesRecord record;
    UpdateAssignment x{a, {}}, y{b, {}};
    x.literal.mutable_scalar_value()->set_long_data(10);
    y.literal.mutable_scalar_value()->set_long_data(20);
    EXPECT_ANY_THROW(record.Apply(schema, 1024, {2, -1, 0}, 100, {x}));
    EXPECT_ANY_THROW(record.Apply(schema, 1024, {2, 1024, 0}, 100, {x}));
    EXPECT_ANY_THROW(record.Apply(
        schema, uint64_t(1) << 33, {2, int64_t(1) << 32, 0}, 100, {x}));
    EXPECT_EQ(record.StoreStatistics().versions, 0);
    record.Apply(schema, 1024, {0}, 100, {x, y});
    std::vector<int64_t> rows(1024);
    std::iota(rows.begin(), rows.end(), 0);
    y.literal.mutable_scalar_value()->set_long_data(30);
    EXPECT_ANY_THROW(record.Apply(schema, 1024, rows, 100, {x, y}));
    EXPECT_EQ(record.StoreStatistics().versions, 2);
    EXPECT_FALSE(record.Lookup(a, 1, 100));
    record.Apply(schema, 1024, rows, 200, {x, y});
    EXPECT_EQ(record.Stats(a).entries, 1025);
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(b, 0, 100)), 20);
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(b, 0, 200)), 30);
    auto read = record.VisitUpdates(a, 200, [](int64_t, const UpdateValue&) {});
    EXPECT_EQ(read.scanned_entries, 1025);
    EXPECT_EQ(read.selected_offsets, 1024);
    EXPECT_FALSE(read.used_visited);
}
TEST(UpdatesRecordCompactTest, RetryingFrozenDoesNotAbsorbActive) {
    Schema schema;
    auto pk = schema.AddDebugField("pk", DataType::INT64);
    schema.set_primary_field_id(pk);
    auto age = schema.AddDebugField("age", DataType::INT64);
    RejectOnceExecutor executor;
    std::function<void()> retry;
    UpdatesRecord::Options options{2, &executor};
    options.defer_retry = [&](auto, auto callback) {
        retry = std::move(callback);
    };
    UpdatesRecord record(options);
    UpdateAssignment a{age, {}};
    a.literal.mutable_scalar_value()->set_long_data(5);
    record.Apply(schema, 4, {0, 1}, 100, {a});
    record.Apply(schema, 4, {2}, 200, {a});
    ASSERT_TRUE(retry);
    retry();
    executor.queue.drain();
    auto state = record.SortedStatistics();
    EXPECT_EQ(state.prefix_entries, 2);
    EXPECT_EQ(state.tail_entries, 1);
    EXPECT_EQ(state.pending_builds, 0);
    TargetBitmap hit(4, false), valid(4, true);
    ASSERT_TRUE(
        record.TryCorrectInt64Range(age, 200, 5, true, 6, false, hit, valid));
    EXPECT_EQ(hit.count(), 3);
}
}  // namespace milvus::segcore

namespace milvus::segcore {
TEST(UpdatesRecordCompactTest, HistoriesAndExpressionMatchIndependentOracle) {
    Schema schema;
    auto pk = schema.AddDebugField("pk", DataType::INT64);
    schema.set_primary_field_id(pk);
    auto age = schema.AddDebugField("age", DataType::INT64, true);
    folly::ManualExecutor executor;
    UpdatesRecord record({17, &executor});
    std::map<int64_t, std::map<Timestamp, std::optional<int64_t>>> oracle;
    for (int64_t i = 0; i < 1000; ++i) {
        const int64_t row = (i * 19) % 64;
        const Timestamp ts = 100 + (i * 37) % 1000;
        const std::optional<int64_t> value =
            i % 7 ? std::optional<int64_t>(i % 20) : std::nullopt;
        UpdateAssignment a{age, {}};
        if (value)
            a.literal.mutable_scalar_value()->set_long_data(*value);
        else
            a.literal.set_set_null(true);
        record.Apply(schema, 64, {row}, ts, {a});
        if (i % 13 == 0)
            record.Apply(schema, 64, {row}, ts, {a});
        oracle[row][ts] = value;
        if (i % 43 == 0)
            executor.drain();
    }
    do {
        executor.drain();
    } while (record.SortedStatistics().pending_builds);
    ASSERT_EQ(record.Stats(age).entries, 1000);
    const auto check = [&](Timestamp ts) {
        std::map<int64_t, std::optional<int64_t>> visible;
        record.VisitUpdates(
            age, ts, [&](int64_t row, const UpdateValue& value) {
                visible[row] =
                    std::holds_alternative<std::monostate>(value)
                        ? std::nullopt
                        : std::optional<int64_t>(std::get<int64_t>(value));
            });
        for (const auto& [row, versions] : oracle) {
            auto end = versions.upper_bound(ts);
            auto found = record.Lookup(age, row, ts);
            if (end == versions.begin()) {
                EXPECT_FALSE(found);
                EXPECT_EQ(visible.count(row), 0);
            } else {
                const auto expected = std::prev(end)->second;
                ASSERT_TRUE(found);
                EXPECT_EQ(visible.at(row), expected);
                if (expected)
                    EXPECT_EQ(std::get<int64_t>(*found), *expected);
                else
                    EXPECT_TRUE(std::holds_alternative<std::monostate>(*found));
            }
        }
    };
    for (Timestamp ts : {99, 100, 233, 699, 1099}) check(ts);
    TargetBitmap hits(64, false), valid(64, true);
    ASSERT_TRUE(record.TryCorrectInt64Range(
        age, 1099, 5, true, 10, false, hits, valid));
    for (const auto& [row, versions] : oracle) {
        const auto value = versions.rbegin()->second;
        EXPECT_EQ(valid[row], value.has_value());
        EXPECT_EQ(hits[row], value && *value >= 5 && *value < 10);
    }
    record.GC(699);
    check(699);
    check(1099);
}
}  // namespace milvus::segcore

namespace milvus::segcore {
class AlwaysRejectExecutor : public folly::Executor {
 public:
    size_t attempts = 0;
    void
    add(folly::Func) override {
        ++attempts;
        throw std::runtime_error("persistent submission failure");
    }
};
TEST(UpdatesRecordCompactTest,
     FailedBuildWithActiveTailDoesNotRetryEveryQuery) {
    Schema schema;
    auto pk = schema.AddDebugField("pk", DataType::INT64);
    schema.set_primary_field_id(pk);
    auto age = schema.AddDebugField("age", DataType::INT64);
    AlwaysRejectExecutor executor;
    std::vector<int64_t> delays;
    std::function<void()> retry;
    UpdatesRecord::Options options{2, &executor};
    options.defer_retry = [&](auto delay, auto callback) {
        delays.push_back(delay.count());
        retry = std::move(callback);
    };
    UpdatesRecord record(options);
    UpdateAssignment a{age, {}};
    a.literal.mutable_scalar_value()->set_long_data(5);
    record.Apply(schema, 4, {0, 1}, 100, {a});
    record.Apply(schema, 4, {2}, 200, {a});
    auto query = [&] {
        TargetBitmap hits(4, false), valid(4, true);
        EXPECT_TRUE(record.TryCorrectInt64Range(
            age, 200, 5, true, 6, false, hits, valid));
        EXPECT_EQ(hits.count(), 3);
    };
    query();
    const auto attempts = executor.attempts;
    for (int i = 0; i < 20; ++i) query();
    EXPECT_EQ(executor.attempts, attempts);
    record.SortedStatistics();
    EXPECT_EQ(executor.attempts, attempts);
    for (int i = 0; i < 7; ++i) {
        ASSERT_TRUE(retry);
        auto attempt = std::move(retry);
        attempt();
    }
    EXPECT_EQ(delays, (std::vector<int64_t>{1, 2, 4, 8, 16, 32, 60, 60}));
}
TEST(UpdatesRecordCompactTest, NewFieldDoesNotInheritAnotherFieldsGCFloor) {
    Schema schema;
    auto pk = schema.AddDebugField("pk", DataType::INT64);
    schema.set_primary_field_id(pk);
    auto a = schema.AddDebugField("a", DataType::INT64);
    auto b = schema.AddDebugField("b", DataType::INT64);
    UpdatesRecord record;
    UpdateAssignment x{a, {}}, y{b, {}};
    x.literal.mutable_scalar_value()->set_long_data(10);
    y.literal.mutable_scalar_value()->set_long_data(20);
    record.Apply(schema, 8, {0}, 100, {x});
    record.GC(200);
    record.Apply(schema, 8, {0}, 150, {y});
    ASSERT_TRUE(record.Lookup(b, 0, 200));
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(b, 0, 200)), 20);
    EXPECT_EQ(record.VisitUpdates(b, 149, [](int64_t, const UpdateValue&) {})
                  .scanned_entries,
              0);
    UpdatesRecord::ReadStats stats;
    record.ReadRangeUpdates(b, 149, 0, 8, nullptr, {}, 0, &stats);
    EXPECT_EQ(stats.dictionary_probes, 0);
}
}  // namespace milvus::segcore

namespace milvus::segcore {
TEST(UpdatesRecordPackedTest, NullableTimestampTagPreservesHistoryAndGC) {
    Schema schema;
    auto pk = schema.AddDebugField("pk", DataType::INT64);
    schema.set_primary_field_id(pk);
    auto field = schema.AddDebugField("value", DataType::INT64, true);
    folly::ManualExecutor executor;
    UpdatesRecord record({2, &executor});
    const Timestamp high = (Timestamp{1} << 63) - 1;
    const auto put = [&](Timestamp ts, std::optional<int64_t> value) {
        UpdateAssignment assignment{field, {}};
        if (value)
            assignment.literal.mutable_scalar_value()->set_long_data(*value);
        else
            assignment.literal.set_set_null(true);
        record.Apply(schema, 2, {0}, ts, {assignment});
    };
    put(high - 2, std::nullopt);
    put(high, 42);
    put(high - 1, 7);  // Insert between tagged NULL and later non-NULL.
    put(high - 2, std::nullopt);
    EXPECT_EQ(record.Stats(field).entries, 3);
    EXPECT_FALSE(record.Lookup(field, 0, high - 3));
    EXPECT_TRUE(std::holds_alternative<std::monostate>(
        *record.Lookup(field, 0, high - 2)));
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(field, 0, high - 1)), 7);
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(field, 0, MAX_TIMESTAMP)), 42);
    EXPECT_ANY_THROW(put(high - 2, 0));
    EXPECT_ANY_THROW(put(high + 1, 8));
    EXPECT_EQ(record.Stats(field).entries, 3);
    executor.drain();
    record.SortedStatistics();
    TargetBitmap hits(2, false), valid(2, true);
    ASSERT_TRUE(record.TryCorrectInt64Range(
        field, MAX_TIMESTAMP, 40, true, 50, false, hits, valid));
    EXPECT_TRUE(hits[0]);
    record.GC(high - 1);
    EXPECT_EQ(record.Stats(field).entries, 3);  // Out of order.
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(field, 0, high - 1)), 7);
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(field, 0, MAX_TIMESTAMP)), 42);
}

TEST(UpdatesRecordPackedTest, NonNullableKeepsFullTimestampAndAtomicRejection) {
    Schema schema;
    auto pk = schema.AddDebugField("pk", DataType::INT64);
    schema.set_primary_field_id(pk);
    auto plain = schema.AddDebugField("plain", DataType::INT64);
    auto nullable = schema.AddDebugField("nullable", DataType::INT64, true);
    UpdatesRecord record;
    UpdateAssignment a{plain, {}}, b{nullable, {}};
    a.literal.mutable_scalar_value()->set_long_data(10);
    b.literal.mutable_scalar_value()->set_long_data(20);
    const Timestamp high = Timestamp{1} << 63;
    record.Apply(schema, 4, {0}, high - 1, {a, b});
    a.literal.mutable_scalar_value()->set_long_data(30);
    EXPECT_ANY_THROW(record.Apply(schema, 4, {0, 1}, high, {a, b}));
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(plain, 0, MAX_TIMESTAMP)), 10);
    EXPECT_FALSE(record.Lookup(plain, 1, MAX_TIMESTAMP));
    record.Apply(schema, 4, {0}, high, {a});
    a.literal.mutable_scalar_value()->set_long_data(40);
    record.Apply(schema, 4, {0}, MAX_TIMESTAMP, {a});
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(plain, 0, high)), 30);
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(plain, 0, MAX_TIMESTAMP)), 40);
    a.literal.set_set_null(true);
    EXPECT_ANY_THROW(record.Apply(schema, 4, {1}, high, {a}));
    record.GC(high);
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(plain, 0, high)), 30);
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(plain, 0, MAX_TIMESTAMP)), 40);
}

TEST(UpdatesRecordPackedTest, TailCapacityIsIndependentOfSegmentSize) {
    Schema schema;
    auto pk = schema.AddDebugField("pk", DataType::INT64);
    schema.set_primary_field_id(pk);
    auto field = schema.AddDebugField("value", DataType::INT64);
    UpdateAssignment assignment{field, {}};
    assignment.literal.mutable_scalar_value()->set_long_data(10);
    UpdatesRecord sealed, growing;
    std::vector<int64_t> first(1000), rest(500);
    std::iota(first.begin(), first.end(), 0);
    std::iota(rest.begin(), rest.end(), 1000);
    for (auto* record : {&sealed, &growing}) {
        const size_t row_count = record == &sealed ? 10000000 : 1500;
        record->Apply(schema, row_count, first, 100, {assignment});
        record->Apply(schema, row_count, rest, 100, {assignment});
        EXPECT_EQ(record->Stats(field).entries, 1500);
        EXPECT_EQ(std::get<int64_t>(*record->Lookup(field, 1499, 100)), 10);
    }
    // Unsealed storage grows with the accepted updates.
    EXPECT_LT(sealed.StoreStatistics().entry_and_membership_bytes, 128 * 1024);
    EXPECT_EQ(growing.StoreStatistics().entry_and_membership_bytes,
              sealed.StoreStatistics().entry_and_membership_bytes);
    growing.Grow(2500);
    growing.Apply(schema, 2500, {2000}, 200, {assignment});
    EXPECT_EQ(std::get<int64_t>(*growing.Lookup(field, 2000, 200)), 10);
}
}  // namespace milvus::segcore

namespace milvus::segcore {
TEST(UpdatesRecordPackedPrefixTest, BlockBoundariesWidthsAndCanonicalValues) {
    for (bool nullable : {false, true}) {
        for (uint8_t width : {1, 2, 3, 4, 5, 6, 7, 8}) {
            Schema schema;
            auto pk = schema.AddDebugField("pk", DataType::INT64);
            schema.set_primary_field_id(pk);
            auto field =
                schema.AddDebugField("value", DataType::INT64, nullable);
            folly::ManualExecutor executor;
            UpdatesRecord record({5000, &executor});
            const Timestamp high =
                width == 8 ? (nullable ? (Timestamp{1} << 62) : MAX_TIMESTAMP)
                           : Timestamp{1} << (width * 8 - (nullable ? 2 : 1));
            UpdateAssignment value{field, {}};
            for (int64_t i = 0; i < 5000; ++i) {
                const bool is_null = nullable && i % 11 == 0;
                if (is_null)
                    value.literal.set_set_null(true);
                else
                    value.literal.mutable_scalar_value()->set_long_data(i % 97);
                record.Apply(schema, 5000, {i}, i % 2 ? high : 0, {value});
            }
            executor.drain();
            record.SortedStatistics();
            for (int64_t i = 0; i < 5000; ++i) {
                auto v = record.Lookup(field, i, MAX_TIMESTAMP);
                ASSERT_TRUE(v);
                if (nullable && i % 11 == 0)
                    EXPECT_TRUE(std::holds_alternative<std::monostate>(*v));
                else
                    EXPECT_EQ(std::get<int64_t>(*v), i % 97);
                if (i % 2)
                    EXPECT_FALSE(record.Lookup(field, i, high - 1));
            }
            TargetBitmap hits(5000, false), valid(5000, true);
            UpdatesRecord::ReadStats stats;
            ASSERT_TRUE(record.TryCorrectInt64Range(field,
                                                    MAX_TIMESTAMP,
                                                    20,
                                                    true,
                                                    80,
                                                    false,
                                                    hits,
                                                    valid,
                                                    &stats));
            for (size_t i = 0; i < 5000; ++i) {
                EXPECT_EQ(
                    hits[i],
                    !(nullable && i % 11 == 0) && i % 97 >= 20 && i % 97 < 80);
            }
            EXPECT_EQ(stats.dictionary_probes, 0);
            EXPECT_EQ(record.SortedStatistics().owned_bytes,
                      5000 * sizeof(uint32_t));
        }
    }
}

TEST(UpdatesRecordPackedLookupTest, SparseOffsetsGrowthAndAtomicFailure) {
    Schema schema;
    auto pk = schema.AddDebugField("pk", DataType::INT64);
    schema.set_primary_field_id(pk);
    auto field = schema.AddDebugField("value", DataType::INT64);
    UpdatesRecord record({1000000, nullptr});
    UpdateAssignment a{field, {}};
    const std::vector<int64_t> rows{0, 255, 256, 4095, 4096, 65535};
    for (int64_t ts : {100, 300, 200}) {
        a.literal.mutable_scalar_value()->set_long_data(ts);
        record.Apply(schema, 65536, rows, ts, {a});
    }
    for (auto row : rows) {
        EXPECT_EQ(std::get<int64_t>(*record.Lookup(field, row, 250)), 200);
        EXPECT_EQ(std::get<int64_t>(*record.Lookup(field, row, 300)), 300);
    }
    EXPECT_FALSE(record.Lookup(field, 257, 300));
    a.literal.mutable_scalar_value()->set_long_data(400);
    EXPECT_THROW(record.Apply(schema,
                              131072,
                              {256, 65536},
                              400,
                              {a},
                              [] { throw std::runtime_error("abort"); }),
                 std::runtime_error);
    EXPECT_FALSE(record.Lookup(field, 65536, 400));
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(field, 256, 400)), 300);
    record.Apply(schema, 131072, {256, 65536}, 400, {a});
    record.GC(250);
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(field, 256, 250)), 200);
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(field, 256, 400)), 400);
    EXPECT_EQ(std::get<int64_t>(*record.Lookup(field, 65536, 400)), 400);
    EXPECT_FALSE(record.Lookup(field, 65536, 300));
}
}  // namespace milvus::segcore
