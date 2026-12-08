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
#include <folly/executors/ManualExecutor.h>
#include <atomic>
#include <condition_variable>
#include <future>
#include <mutex>
#include <numeric>
#include <stdexcept>
#include <vector>

#include "index/SharedValidityBitmap.h"
#include "index/contracts/growing/IGrowingIndex.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "cachinglayer/Metrics.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/growing/GrowingScalarSource.h"
#include "index/growing/SortedArrayGrowingIndex.h"
#include "segcore/ConcurrentVector.h"
#include "segcore/segcore_init_c.h"
#include "segcore/indexing/GrowingIndexSet.h"
#include "test_utils/SegcoreConfigUtils.h"

namespace milvus::index {
namespace {
TEST(SortedArrayGrowing, ConfigurationBoundaryPreservesPreviousSettings) {
    auto& config = segcore::SegcoreConfig::default_config();
    segcore::ScopedSegcoreConfigRestore restore(config);
    auto status = SegcoreSetGrowingStringIndex(true, 50000);
    ASSERT_EQ(status.error_code, Success);
    EXPECT_TRUE(config.get_enable_growing_string_index());
    EXPECT_EQ(config.get_growing_string_index_rebuild_rows(), 50000);
    for (const int64_t invalid :
         {int64_t{0}, int64_t{-1}, int64_t{UINT32_MAX} + 1}) {
        status = SegcoreSetGrowingStringIndex(false, invalid);
        EXPECT_EQ(status.error_code, ConfigInvalid);
        free(const_cast<char*>(status.error_msg));
        EXPECT_TRUE(config.get_enable_growing_string_index());
        EXPECT_EQ(config.get_growing_string_index_rebuild_rows(), 50000);
    }
}

TEST(SortedArrayGrowing, StringSourcePinsOriginalChunksWithoutCopying) {
    std::vector<std::string> values(47);
    for (size_t i = 0; i < values.size(); ++i)
        values[i] = i % 2 ? "short" : std::string(128, 'a' + i % 26);
    std::shared_ptr<const GrowingStringSource::View> pinned;
    std::vector<const char*> addresses;
    {
        segcore::ConcurrentVector<std::string> raw(17);
        raw.set_data_raw(0, values.data(), values.size());
        for (size_t i = 0; i < values.size(); ++i)
            addresses.push_back(raw.view_element(i).data());
        auto source = segcore::MakeGrowingStringSource(&raw);
        pinned = source->Pin(values.size());
        raw.clear();
        const std::string replacement = "replacement";
        raw.set_data_raw(0, &replacement, 1);
    }
    for (auto [begin, end] : {std::pair{0, 47}, {13, 37}, {46, 47}, {17, 17}}) {
        int64_t next = begin;
        pinned->VisitRange(begin, end, [&](int64_t row, auto span) {
            EXPECT_EQ(row, next);
            EXPECT_LE(span.size(), 17 - row % 17);
            for (const auto& value : span) {
                EXPECT_EQ(value, values[next]);
                EXPECT_EQ(value.data(), addresses[next]);
                ++next;
            }
        });
        EXPECT_EQ(next, end);
    }
    EXPECT_THROW(pinned->VisitRange(0, 48, [](auto, auto) {}), SegcoreError);
    EXPECT_THROW(pinned->VisitRange(-1, 0, [](auto, auto) {}), SegcoreError);
}

TEST(SortedArrayGrowing, StringSnapshotMatchesRawForBoundedQueries) {
    const std::vector<std::string> values{"",
                                          "abc",
                                          "ab",
                                          "abc",
                                          "z",
                                          std::string("ab\0c", 4),
                                          std::string(1, char(255)),
                                          "abcd",
                                          "ignored-null",
                                          "alpha"};
    segcore::ConcurrentVector<std::string> raw(3);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = segcore::MakeGrowingStringSource(&raw);
    uint64_t bits = 0x2ff;  // Only row 8 is NULL.
    auto valid =
        ValidityView::FromPacked(reinterpret_cast<const uint8_t*>(&bits));
    {
        SortedStringArraySnapshot sorted(
            source->Pin(values.size()), values.size(), valid);
        for (size_t q = 0; q <= values.size(); ++q) {
            const std::string_view terms[]{"abc", "", "abc", "missing"};
            auto in = sorted.In(4, terms, q),
                 not_in = sorted.NotIn(4, terms, q);
            auto nulls = sorted.IsNull(q), nonnull = sorted.IsNotNull(q);
            auto range = sorted.Range("ab", true, "z", false, q);
            auto broad = sorted.Range("", true, "z", true, q);
            auto equal = sorted.Range("abc", bitset::CompareOpType::EQ, q);
            auto unequal = sorted.Range("abc", bitset::CompareOpType::NE, q);
            auto empty = sorted.In(0, nullptr, q);
            ASSERT_EQ(in.size(), q);
            for (size_t i = 0; i < q; ++i) {
                const bool v = i != 8;
                const std::string_view x = values[i];
                EXPECT_EQ(bool(in[i]), v && (x == "abc" || x.empty()));
                EXPECT_EQ(bool(not_in[i]), v && x != "abc" && !x.empty());
                EXPECT_EQ(bool(nulls[i]), !v);
                EXPECT_EQ(bool(nonnull[i]), v);
                EXPECT_EQ(bool(range[i]), v && x >= "ab" && x < "z");
                EXPECT_EQ(bool(broad[i]), v && x <= "z");
                EXPECT_EQ(bool(equal[i]), v && x == "abc");
                EXPECT_EQ(bool(unequal[i]), v && x != "abc");
                EXPECT_FALSE(empty[i]);
            }
            for (const std::string prefix : {std::string{},
                                             std::string("ab"),
                                             std::string("ab\0", 3),
                                             std::string(1, char(255)),
                                             std::string("not-found")}) {
                auto result = sorted.Prefix(prefix, q);
                for (size_t i = 0; i < q; ++i)
                    EXPECT_EQ(bool(result[i]),
                              i != 8 && std::string_view(values[i]).starts_with(
                                            prefix));
            }
        }
    }
}

std::shared_ptr<const GrowingStringSource>
NullableStringSource(const segcore::VectorBase* raw,
                     const bool* valid,
                     size_t n) {
    auto validity = std::make_shared<segcore::ThreadSafeValidData>(127);
    proto::schema::FieldSchema field;
    field.set_fieldid(100);
    field.set_name("name");
    field.set_data_type(proto::schema::VarChar);
    field.set_nullable(true);
    auto* length = field.add_type_params();
    length->set_key("max_length");
    length->set_value("65535");
    DataArray data;
    for (size_t i = 0; i < n; ++i) data.add_valid_data(valid[i]);
    validity->set_data_raw(0, n, &data, FieldMeta::ParseFrom(field));
    return segcore::MakeGrowingStringSource(raw, std::move(validity));
}

std::unique_ptr<IGrowingIndex>
CreateStringIndex(std::shared_ptr<const GrowingStringSource> source,
                  folly::ManualExecutor& executor,
                  SortedArrayOptions options = {}) {
    options.build_executor = &executor;
    return CreateSortedArrayGrowingIndex(std::move(source), options);
}

void
FinishStringBuild(IGrowingIndex& owner, folly::ManualExecutor& executor) {
    executor.drain();
    owner.CommitIfNeeded();
}

void
CheckStringReader(const GrowingIndexSnapshotPin& pin,
                  const std::vector<std::string>& values,
                  const bool* valid,
                  size_t q) {
    ASSERT_TRUE(pin);
    ASSERT_EQ(pin.Reader().Count(), q);
    const auto& r =
        dynamic_cast<const IScalarPredicateReader<std::string_view>&>(
            pin.Reader());
    const auto& n = dynamic_cast<const INullReader&>(pin.Reader());
    const auto& p = dynamic_cast<const IPatternMatchReader&>(pin.Reader());
    EXPECT_TRUE(p.ShouldUseForOp(PatternOp::PrefixMatch, "a"));
    for (auto op : {PatternOp::Match,
                    PatternOp::PostfixMatch,
                    PatternOp::InnerMatch,
                    PatternOp::RegexMatch})
        EXPECT_FALSE(p.ShouldUseForOp(op, "a"));
    std::string_view terms[]{"alpha", "beta", "alpha", "tail-only"};
    auto in = r.In(4, terms), not_in = r.NotIn(4, terms);
    auto nulls = n.IsNull(), nonnull = n.IsNotNull();
    auto prefix = p.PatternMatch("a", PatternOp::PrefixMatch);
    auto range = r.Range("a", true, "c", false);
    auto reversed = r.Range("z", false, "a", false);
    auto empty = r.In(0, nullptr), all = r.NotIn(0, nullptr);
    for (const auto* b : {&in,
                          &not_in,
                          &nulls,
                          &nonnull,
                          &prefix,
                          &range,
                          &reversed,
                          &empty,
                          &all})
        ASSERT_EQ(b->size(), q);
    for (size_t i = 0; i < q; ++i) {
        const bool v = !valid || valid[i];
        const std::string_view x = values[i];
        const bool member = x == "alpha" || x == "beta" || x == "tail-only";
        EXPECT_EQ(bool(in[i]), v && member) << i;
        EXPECT_EQ(bool(not_in[i]), v && !member) << i;
        EXPECT_EQ(bool(nulls[i]), !v);
        EXPECT_EQ(bool(nonnull[i]), v);
        EXPECT_EQ(bool(prefix[i]), v && x.starts_with("a"));
        EXPECT_EQ(bool(range[i]), v && x >= "a" && x < "c");
        EXPECT_FALSE(reversed[i]);
        EXPECT_FALSE(empty[i]);
        EXPECT_EQ(bool(all[i]), v);
    }
    for (auto op : {CompareOp::Equal,
                    CompareOp::NotEqual,
                    CompareOp::LessThan,
                    CompareOp::LessEqual,
                    CompareOp::GreaterThan,
                    CompareOp::GreaterEqual}) {
        auto result = r.Range("beta", op);
        for (size_t i = 0; i < q; ++i) {
            const auto c = values[i].compare("beta");
            const bool match = op == CompareOp::Equal         ? c == 0
                               : op == CompareOp::NotEqual    ? c != 0
                               : op == CompareOp::LessThan    ? c < 0
                               : op == CompareOp::LessEqual   ? c <= 0
                               : op == CompareOp::GreaterThan ? c > 0
                                                              : c >= 0;
            EXPECT_EQ(bool(result[i]), (!valid || valid[i]) && match);
        }
    }
}

TEST(SortedArrayGrowing, StringGateTailSnapshotsAndFinalRefund) {
    folly::ManualExecutor executor;
    using namespace milvus::cachinglayer;
    auto& gauge = milvus::cachinglayer::monitor::cache_loaded_bytes(
        CellDataType::OTHER, StorageType::MEMORY);
    const auto original_bytes = gauge.Value();
    const size_t n = 100257;
    std::vector<std::string> values(n);
    FixedVector<bool> valid(n);
    for (size_t i = 0; i < n; ++i) {
        values[i] = i % 3 == 0 ? "alpha" : i % 3 == 1 ? "beta" : "z";
        valid[i] = i % 5 != 0;
    }
    values[100031] = "tail-only";
    {
        segcore::ConcurrentVector<std::string> raw(127);
        raw.set_data_raw(0, values.data(), n);
        auto source = NullableStringSource(&raw, valid.data(), values.size());
        auto owner = CreateStringIndex(source, executor, {128});
        EXPECT_FALSE(owner->PinSnapshot());
        owner->OnRawDataReady(99999);
        owner->Flush();
        EXPECT_FALSE(owner->PinSnapshot());
        owner->OnRawDataReady(100000);
        FinishStringBuild(*owner, executor);
        auto first = owner->PinSnapshot();
        CheckStringReader(first, values, valid.data(), 100000);
        owner->OnRawDataReady(100067);
        auto mixed = owner->PinSnapshot();
        for (const auto q : {0, 1, 127, 99999, 100000, 100032, 100067}) {
            auto pin = owner->PinSnapshot(nullptr, q);
            EXPECT_EQ(pin.CoveredRowEnd(), q);
            CheckStringReader(pin, values, valid.data(), q);
        }
        owner->OnRawDataReady(n);
        FinishStringBuild(*owner, executor);
        auto latest = owner->PinSnapshot();
        const auto bytes = *owner->MemoryUsage();
        owner->OnRawDataReady(n);
        EXPECT_EQ(*owner->MemoryUsage(), bytes);
        owner.reset();
        source.reset();
        raw.clear();
        CheckStringReader(first, values, valid.data(), 100000);
        CheckStringReader(mixed, values, valid.data(), 100067);
        CheckStringReader(latest, values, valid.data(), n);
    }
    EXPECT_DOUBLE_EQ(gauge.Value(), original_bytes);
}

class ControlledStringSource : public GrowingStringSource {
 public:
    explicit ControlledStringSource(
        std::shared_ptr<const GrowingStringSource> source)
        : source(std::move(source)) {
    }
    std::shared_ptr<const View>
    Pin(int64_t row_end) const override {
        if (fail)
            throw std::bad_alloc();
        if (on_pin)
            on_pin();
        ++pins;
        auto view = source->Pin(row_end);
        if (!on_visit)
            return view;
        struct ObservedView final : View {
            std::shared_ptr<const View> source;
            std::function<void(int64_t, int64_t)> observe;
            bool
            IsNullable() const noexcept override {
                return source->IsNullable();
            }
            void
            CopyValidity(int64_t begin,
                         int64_t count,
                         bool* out) const override {
                source->CopyValidity(begin, count, out);
            }
            void
            VisitRange(int64_t begin,
                       int64_t end,
                       const Visitor& visitor) const override {
                observe(begin, end);
                source->VisitRange(begin, end, visitor);
            }
        };
        auto observed = std::make_shared<ObservedView>();
        observed->source = std::move(view);
        observed->observe = on_visit;
        return observed;
    }
    std::shared_ptr<const GrowingStringSource> source;
    bool fail{false};
    std::function<void()> on_pin;
    std::function<void(int64_t, int64_t)> on_visit;
    mutable size_t pins{0};
};

TEST(SortedArrayGrowing, StringDefaultPolicyBuildsAt100kThenEvery50k) {
    folly::ManualExecutor executor;
    std::vector<std::string> values(330000);
    for (size_t i = 0; i < values.size(); ++i)
        values[i] = std::to_string(i % 1000);
    segcore::ConcurrentVector<std::string> raw(1000);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = std::make_shared<ControlledStringSource>(
        segcore::MakeGrowingStringSource(&raw));
    std::vector<std::pair<int64_t, int64_t>> reads;
    source->on_visit = [&](int64_t begin, int64_t end) {
        reads.emplace_back(begin, end);
    };
    // Exercise the VARCHAR factory defaults, not a test-only threshold.
    auto owner = CreateStringIndex(source, executor);
    owner->OnRawDataReady(99999);
    owner->Flush();
    EXPECT_FALSE(owner->PinSnapshot());
    EXPECT_TRUE(reads.empty());
    owner->OnRawDataReady(100000);
    FinishStringBuild(*owner, executor);
    EXPECT_EQ(reads, (std::vector<std::pair<int64_t, int64_t>>{{0, 100000}}));
    auto first = owner->PinSnapshot();
    size_t begin = 100000;
    for (const size_t end :
         {130000, 149999, 150000, 200000, 250000, 300000, 330000}) {
        reads.clear();
        owner->OnRawDataReady(end);
        FinishStringBuild(*owner, executor);
        const bool rebuilt = end % 50000 == 0;
        if (rebuilt)
            EXPECT_EQ(
                reads,
                (std::vector<std::pair<int64_t, int64_t>>{{end - 50000, end}}));
        else
            EXPECT_TRUE(reads.empty());
        auto pin = owner->PinSnapshot();
        CheckStringReader(pin, values, nullptr, end);
        if (!rebuilt) {
            // Every raw visit belongs to the unindexed tail, never the prefix.
            for (auto [read_begin, read_end] : reads) {
                EXPECT_EQ(read_begin, end / 50000 * 50000);
                EXPECT_EQ(read_end, end);
            }
            EXPECT_FALSE(reads.empty());
        }
        begin = end;
    }
    CheckStringReader(first, values, nullptr, 100000);
    auto current = owner->PinSnapshot(nullptr, 31);
    CheckStringReader(current, values, nullptr, 31);
}

TEST(SortedArrayGrowing, StringBuildRetryAndReaderDuringRebuild) {
    folly::ManualExecutor executor;
    std::vector<std::string> values(100101, "alpha");
    segcore::ConcurrentVector<std::string> raw(127);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = std::make_shared<ControlledStringSource>(
        segcore::MakeGrowingStringSource(&raw));
    auto owner = CreateStringIndex(source, executor, {100});
    owner->OnRawDataReady(100000);
    FinishStringBuild(*owner, executor);
    auto old = owner->PinSnapshot();
    source->fail = true;
    EXPECT_NO_THROW(owner->OnRawDataReady(100100));
    FinishStringBuild(*owner, executor);
    source->fail = false;
    // Failed optional work cannot poison repeated collection or the raw tail.
    EXPECT_NO_THROW(owner->CommitIfNeeded());
    CheckStringReader(owner->PinSnapshot(), values, nullptr, 100100);
    source->on_visit = [](int64_t, int64_t) {
        throw std::logic_error("worker failure");
    };
    owner->OnRawDataReady(100101);
    FinishStringBuild(*owner, executor);
    source->on_visit = {};
    CheckStringReader(owner->PinSnapshot(), values, nullptr, 100101);
    owner->Flush();
    FinishStringBuild(*owner, executor);
    CheckStringReader(old, values, nullptr, 100000);
    CheckStringReader(owner->PinSnapshot(), values, nullptr, 100101);
}

TEST(SortedArrayGrowing, StringAllNullAndAccumulatedThreshold) {
    folly::ManualExecutor executor;
    std::vector<std::string> values(100128, "ignored");
    FixedVector<bool> valid(values.size(), false);
    segcore::ConcurrentVector<std::string> raw(128);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = NullableStringSource(&raw, valid.data(), values.size());
    auto owner = CreateStringIndex(source, executor, {128});
    for (size_t begin = 0; begin < 100000; begin += 100)
        owner->OnRawDataReady(begin + 100);
    FinishStringBuild(*owner, executor);
    CheckStringReader(owner->PinSnapshot(), values, valid.data(), 100000);
    owner->OnRawDataReady(100064);
    owner->OnRawDataReady(100128);
    owner->Flush();
    FinishStringBuild(*owner, executor);
    CheckStringReader(
        owner->PinSnapshot(), values, valid.data(), values.size());
}

TEST(SortedArrayGrowing, StringThresholdIgnoresFeedBatchAndFlushBelowGate) {
    folly::ManualExecutor executor;
    std::vector<std::string> values(100300, "alpha");
    segcore::ConcurrentVector<std::string> raw(128);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = std::make_shared<ControlledStringSource>(
        segcore::MakeGrowingStringSource(&raw));
    auto owner = CreateStringIndex(source, executor, {100});
    for (size_t begin = 0; begin < 99900; begin += 100) {
        owner->OnRawDataReady(begin + 100);
        owner->Flush();
    }
    EXPECT_EQ(source->pins, 0);
    source->fail = true;
    EXPECT_NO_THROW(owner->OnRawDataReady(100000));
    EXPECT_FALSE(owner->PinSnapshot());
    source->fail = false;
    owner->OnRawDataReady(100000);
    owner->Flush();
    FinishStringBuild(*owner, executor);
    auto old = owner->PinSnapshot();
    owner->OnRawDataReady(100050);
    owner->OnRawDataReady(100100);
    owner->Flush();
    FinishStringBuild(*owner, executor);
    CheckStringReader(old, values, nullptr, 100000);
    CheckStringReader(owner->PinSnapshot(), values, nullptr, 100100);
}

TEST(SortedArrayGrowing, StringConcurrentRawAppendKeepsPublishedReadersStable) {
    folly::ManualExecutor executor;
    std::vector<std::string> values(100300);
    for (size_t i = 0; i < values.size(); ++i)
        values[i] = i % 3 ? "alpha" : "z";
    segcore::ConcurrentVector<std::string> raw(127);
    raw.set_data_raw(0, values.data(), 100000);
    auto owner = CreateStringIndex(
        segcore::MakeGrowingStringSource(&raw), executor, {100});
    owner->OnRawDataReady(100000);
    FinishStringBuild(*owner, executor);
    auto retained = owner->PinSnapshot();
    auto writer = std::async(std::launch::async, [&] {
        for (size_t begin = 100000; begin < values.size(); begin += 30) {
            raw.set_data_raw(begin, values.data() + begin, 30);
            owner->OnRawDataReady(begin + 30);
        }
    });
    do {
        auto pin = owner->PinSnapshot();
        CheckStringReader(pin, values, nullptr, pin.Reader().Count());
        CheckStringReader(retained, values, nullptr, 100000);
    } while (writer.wait_for(std::chrono::seconds(0)) !=
             std::future_status::ready);
    writer.get();
    executor.drain();
    owner->CommitIfNeeded();
    executor.drain();
    owner->CommitIfNeeded();
    CheckStringReader(owner->PinSnapshot(), values, nullptr, values.size());
}

TEST(SortedArrayGrowing, BackgroundBuildUsesActualPrefixAndLatestTail) {
    folly::ManualExecutor executor;
    std::vector<std::string> values(173000, "alpha");
    values[130001] = "tail-only";
    segcore::ConcurrentVector<std::string> raw(127);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = std::make_shared<ControlledStringSource>(
        segcore::MakeGrowingStringSource(&raw));
    std::vector<std::pair<int64_t, int64_t>> visits;
    source->on_visit = [&](int64_t begin, int64_t end) {
        visits.emplace_back(begin, end);
    };
    auto owner = CreateStringIndex(source, executor);
    owner->OnRawDataReady(100000);
    EXPECT_TRUE(visits.empty());
    EXPECT_FALSE(owner->PinSnapshot());
    owner->CommitIfNeeded();
    EXPECT_FALSE(owner->PinSnapshot());
    owner->OnRawDataReady(130000);
    FinishStringBuild(*owner, executor);
    EXPECT_EQ(visits, (std::vector<std::pair<int64_t, int64_t>>{{0, 100000}}));
    auto old = owner->PinSnapshot();
    CheckStringReader(old, values, nullptr, 130000);
    visits.clear();
    owner->OnRawDataReady(173000);
    EXPECT_EQ(owner->PinSnapshot().CoveredRowEnd(), 173000);
    EXPECT_TRUE(visits.empty());
    FinishStringBuild(*owner, executor);
    EXPECT_EQ(visits,
              (std::vector<std::pair<int64_t, int64_t>>{{100000, 173000}}));
    CheckStringReader(owner->PinSnapshot(), values, nullptr, 173000);
    CheckStringReader(owner->PinSnapshot(nullptr, 17), values, nullptr, 17);
    CheckStringReader(old, values, nullptr, 130000);
}

TEST(SortedArrayGrowing, BackgroundFailureRetryAndQueuedCancellation) {
    folly::ManualExecutor executor;
    std::vector<std::string> values(100001, "alpha");
    segcore::ConcurrentVector<std::string> raw(127);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = std::make_shared<ControlledStringSource>(
        segcore::MakeGrowingStringSource(&raw));
    size_t failed_visits = 0;
    source->on_visit = [&](int64_t, int64_t) {
        ++failed_visits;
        throw std::bad_alloc();
    };
    auto owner = CreateStringIndex(source, executor);
    owner->OnRawDataReady(100000);
    FinishStringBuild(*owner, executor);
    EXPECT_FALSE(owner->PinSnapshot());
    owner->CommitIfNeeded();
    executor.drain();
    EXPECT_EQ(failed_visits, 1);
    source->on_visit = {};
    owner->OnRawDataReady(100001);
    FinishStringBuild(*owner, executor);
    CheckStringReader(owner->PinSnapshot(), values, nullptr, values.size());
    owner.reset();

    bool visited = false;
    source->on_visit = [&](int64_t, int64_t) { visited = true; };
    owner = CreateStringIndex(source, executor);
    owner->OnRawDataReady(100000);
    owner.reset();
    raw.clear();
    executor.drain();
    EXPECT_FALSE(visited);
}

TEST(SortedArrayGrowing, BackgroundFailureDoesNotPoisonMaintenance) {
    folly::ManualExecutor executor;
    std::vector<std::string> values(100000, "alpha");
    segcore::ConcurrentVector<std::string> raw(127);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = std::make_shared<ControlledStringSource>(
        segcore::MakeGrowingStringSource(&raw));
    source->on_visit = [](int64_t, int64_t) {
        throw std::logic_error("source contract violation");
    };
    auto owner = CreateStringIndex(source, executor);
    owner->OnRawDataReady(values.size());
    executor.drain();
    EXPECT_NO_THROW(owner->CommitIfNeeded());
    EXPECT_NO_THROW(owner->CommitIfNeeded());
    EXPECT_FALSE(owner->PinSnapshot());
}

TEST(SortedArrayGrowing, RawReadyDoesNotEnumerateOrWaitForBuild) {
    folly::ManualExecutor executor;
    std::vector<std::string> values(173000, "alpha");
    segcore::ConcurrentVector<std::string> raw(127);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = std::make_shared<ControlledStringSource>(
        segcore::MakeGrowingStringSource(&raw));
    size_t visits = 0;
    source->on_visit = [&](int64_t, int64_t) { ++visits; };
    auto owner = CreateStringIndex(source, executor);
    owner->OnRawDataReady(99999);
    EXPECT_EQ(*owner->MemoryUsage(), 0);
    EXPECT_EQ(source->pins, 0);
    owner->OnRawDataReady(100000);
    owner->OnRawDataReady(130000);
    EXPECT_EQ(visits, 0);
    EXPECT_FALSE(owner->PinSnapshot(nullptr, 130000));
    FinishStringBuild(*owner, executor);
    // Query coverage is authoritative even if a notification was coalesced.
    CheckStringReader(
        owner->PinSnapshot(nullptr, 173000), values, nullptr, 173000);
    CheckStringReader(owner->PinSnapshot(nullptr, 17), values, nullptr, 17);
}

TEST(SortedArrayGrowing, ReadyBuildSurvivesPublicationFailure) {
    folly::ManualExecutor executor;
    std::vector<std::string> values(100000, "alpha");
    segcore::ConcurrentVector<std::string> raw(127);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = std::make_shared<ControlledStringSource>(
        segcore::MakeGrowingStringSource(&raw));
    size_t builds = 0;
    source->on_visit = [&](int64_t, int64_t) { ++builds; };
    auto owner = CreateStringIndex(source, executor);
    owner->OnRawDataReady(values.size());
    executor.drain();
    source->fail = true;
    EXPECT_NO_THROW(owner->CommitIfNeeded());
    EXPECT_FALSE(owner->PinSnapshot());
    source->fail = false;
    owner->CommitIfNeeded();
    EXPECT_EQ(builds, 1);
    CheckStringReader(owner->PinSnapshot(), values, nullptr, values.size());
}

TEST(SortedArrayGrowing, SubmissionAllocationFailureKeepsRawFallback) {
    struct Executor final : folly::Executor {
        bool reject{true};
        folly::ManualExecutor tasks;
        void
        add(folly::Func fn) override {
            if (reject)
                throw std::bad_alloc();
            tasks.add(std::move(fn));
        }
    } executor;
    std::vector<std::string> values(100000, "alpha");
    segcore::ConcurrentVector<std::string> raw(127);
    raw.set_data_raw(0, values.data(), values.size());
    SortedArrayOptions options;
    options.build_executor = &executor;
    auto owner = CreateSortedArrayGrowingIndex(
        segcore::MakeGrowingStringSource(&raw), options);
    EXPECT_NO_THROW(owner->OnRawDataReady(values.size()));
    EXPECT_NO_THROW(owner->CommitIfNeeded());
    EXPECT_FALSE(owner->PinSnapshot());
    executor.reject = false;
    EXPECT_NO_THROW(owner->Flush());
    executor.tasks.drain();
    EXPECT_NO_THROW(owner->CommitIfNeeded());
    ASSERT_TRUE(owner->PinSnapshot());
    CheckStringReader(owner->PinSnapshot(), values, nullptr, values.size());
}

TEST(SortedArrayGrowing, FlushDuringBuildRequestsLatestPrefix) {
    folly::ManualExecutor executor;
    std::vector<std::string> values(130000, "alpha");
    segcore::ConcurrentVector<std::string> raw(127);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = std::make_shared<ControlledStringSource>(
        segcore::MakeGrowingStringSource(&raw));
    std::vector<int64_t> ends;
    source->on_visit = [&](int64_t, int64_t end) { ends.push_back(end); };
    auto owner = CreateStringIndex(source, executor);
    owner->OnRawDataReady(100000);
    owner->OnRawDataReady(130000);
    owner->Flush();
    FinishStringBuild(*owner, executor);
    FinishStringBuild(*owner, executor);
    EXPECT_EQ(ends, (std::vector<int64_t>{100000, 130000}));
    CheckStringReader(owner->PinSnapshot(), values, nullptr, values.size());
}

TEST(SortedArrayGrowing, LowPoolBuildDoesNotBlockAppendOrOwnerTeardown) {
    using namespace milvus::cachinglayer;
    auto& gauge = milvus::cachinglayer::monitor::cache_loaded_bytes(
        CellDataType::OTHER, StorageType::MEMORY);
    const auto original_bytes = gauge.Value();
    std::vector<std::string> values(100001, "alpha");
    segcore::ConcurrentVector<std::string> raw(127);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = std::make_shared<ControlledStringSource>(
        segcore::MakeGrowingStringSource(&raw));
    std::promise<void> entered, release;
    auto started = entered.get_future();
    auto gate = release.get_future().share();
    auto lifetime = std::make_shared<int>(0);
    std::weak_ptr<int> pending = lifetime;
    const auto caller = std::this_thread::get_id();
    source->on_visit = [&, lifetime](int64_t, int64_t) {
        EXPECT_NE(std::this_thread::get_id(), caller);
        entered.set_value();
        gate.wait();
    };
    // No executor override: exercise the production shared LOW pool.
    auto owner = CreateSortedArrayGrowingIndex(source);
    owner->OnRawDataReady(100000);
    lifetime.reset();
    const auto status = started.wait_for(std::chrono::seconds(10));
    if (status == std::future_status::ready) {
        source->on_visit = {};
        owner->OnRawDataReady(100001);
        owner->CommitIfNeeded();
        EXPECT_FALSE(owner->PinSnapshot());
    }
    owner.reset();
    raw.clear();
    release.set_value();
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!pending.expired() && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    EXPECT_EQ(status, std::future_status::ready);
    EXPECT_TRUE(pending.expired());
    EXPECT_DOUBLE_EQ(gauge.Value(), original_bytes);
}

class FailingSortedMemory final : public std::pmr::memory_resource {
 public:
    explicit FailingSortedMemory(int remaining) : remaining(remaining) {
    }
    int remaining;
    size_t outstanding{0};

 private:
    void*
    do_allocate(size_t bytes, size_t alignment) override {
        if (remaining-- == 0)
            throw std::bad_alloc();
        auto* p = std::pmr::new_delete_resource()->allocate(bytes, alignment);
        outstanding += bytes;
        return p;
    }
    void
    do_deallocate(void* p, size_t bytes, size_t alignment) override {
        outstanding -= bytes;
        std::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
    }
    bool
    do_is_equal(
        const std::pmr::memory_resource& other) const noexcept override {
        return this == &other;
    }
};

TEST(SortedArrayGrowing, CompactStringEntriesRetainRawPayload) {
    std::vector<std::string> values{
        "", "short", std::string(128, 'x'), std::string("a\0b", 3), "中文"};
    segcore::ConcurrentVector<std::string> raw(2);
    raw.set_data_raw(0, values.data(), values.size());
    auto memory = std::make_shared<FailingSortedMemory>(100);
    {
        SortedStringArraySnapshot sorted(
            segcore::MakeGrowingStringSource(&raw)->Pin(values.size()),
            values.size(),
            {},
            memory);
        EXPECT_EQ(memory->outstanding, values.size() * 16);
        raw.clear();
        for (size_t i = 0; i < values.size(); ++i) {
            std::string_view term(values[i]);
            auto result = sorted.In(1, &term);
            EXPECT_EQ(result.count(), 1);
            EXPECT_TRUE(result[i]);
        }
    }
    EXPECT_EQ(memory->outstanding, 0);
}

TEST(SortedArrayGrowing, StringBuildAllocationRollback) {
    std::vector<std::string> values(32, "alpha");
    segcore::ConcurrentVector<std::string> raw(17);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = segcore::MakeGrowingStringSource(&raw);
    uint64_t validity = ~uint64_t{1};
    auto valid =
        ValidityView::FromPacked(reinterpret_cast<const uint8_t*>(&validity));
    {
        int failures = 0;
        bool success = false;
        for (int fail_after = 0; fail_after < 8; ++fail_after) {
            auto memory = std::make_shared<FailingSortedMemory>(fail_after);
            try {
                SortedStringArraySnapshot sorted(
                    source->Pin(32), 32, valid, memory);
                EXPECT_EQ(sorted.IsNotNull().count(), 31);
                success = true;
            } catch (const std::bad_alloc&) {
                ++failures;
            }
            EXPECT_EQ(memory->outstanding, 0);
            if (success)
                break;
        }
        EXPECT_TRUE(success);
        EXPECT_GE(failures, 2);
    }
}

TEST(SortedArrayGrowing, RebuildReadsOnlyNewTailAndBalancesFailures) {
    std::vector<std::string> values{"",
                                    "alpha",
                                    "alpha",
                                    std::string(1024, 'z'),
                                    "中文",
                                    std::string("a\0b", 3),
                                    "alpha",
                                    ""};
    segcore::ConcurrentVector<std::string> raw(3);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = std::make_shared<ControlledStringSource>(
        segcore::MakeGrowingStringSource(&raw));
    auto memory = std::make_shared<FailingSortedMemory>(100);
    std::vector<std::pair<int64_t, int64_t>> visits;
    source->on_visit = [&](int64_t begin, int64_t end) {
        visits.emplace_back(begin, end);
    };
    auto old = std::make_unique<SortedStringArraySnapshot>(
        source->Pin(5), 5, ValidityView{}, memory);
    const auto old_bytes = memory->outstanding;
    bool succeeded = false;
    for (int fail_after = 0; fail_after < 8 && !succeeded; ++fail_after) {
        memory->remaining = fail_after;
        visits.clear();
        try {
            SortedStringArraySnapshot merged(source->Pin(values.size()),
                                             values.size(),
                                             {},
                                             memory,
                                             old.get());
            EXPECT_EQ(visits,
                      (std::vector<std::pair<int64_t, int64_t>>{{5, 8}}));
            SortedStringArraySnapshot reference(
                segcore::MakeGrowingStringSource(&raw)->Pin(8), 8, {});
            for (size_t q : {0, 3, 5, 8}) {
                for (const auto& value : values) {
                    std::string_view term(value);
                    auto actual = merged.In(1, &term, q);
                    auto expected = reference.In(1, &term, q);
                    EXPECT_TRUE(actual == expected);
                    EXPECT_TRUE(merged.NotIn(1, &term, q) ==
                                reference.NotIn(1, &term, q));
                    EXPECT_TRUE(merged.Prefix(term, q) ==
                                reference.Prefix(term, q));
                    EXPECT_TRUE(
                        merged.Range(term, bitset::CompareOpType::LE, q) ==
                        reference.Range(term, bitset::CompareOpType::LE, q));
                }
            }
            succeeded = true;
        } catch (const std::bad_alloc&) {
        }
        EXPECT_EQ(memory->outstanding, old_bytes);
    }
    EXPECT_TRUE(succeeded);
    old.reset();
    EXPECT_EQ(memory->outstanding, 0);
}

TEST(SortedArrayGrowing, ActualRawEvaluationErrorsRemainErrors) {
    folly::ManualExecutor executor;
    std::vector<std::string> values(100001, "alpha");
    segcore::ConcurrentVector<std::string> raw(127);
    raw.set_data_raw(0, values.data(), values.size());
    auto source = std::make_shared<ControlledStringSource>(
        segcore::MakeGrowingStringSource(&raw));
    auto owner = CreateStringIndex(source, executor);
    owner->OnRawDataReady(100000);
    FinishStringBuild(*owner, executor);
    source->on_pin = [] { throw std::logic_error("broken raw pin"); };
    EXPECT_THROW(owner->PinSnapshot(), std::logic_error);
    source->on_pin = {};
    EXPECT_THROW(owner->PinSnapshot(nullptr, -1), SegcoreError);
    EXPECT_THROW(owner->PinSnapshot(nullptr, 200000), SegcoreError);
    source->on_visit = [](int64_t, int64_t) {
        throw std::logic_error("broken raw tail");
    };
    auto pin = owner->PinSnapshot(nullptr, 100001);
    const auto& reader =
        dynamic_cast<const IScalarPredicateReader<std::string_view>&>(
            pin.Reader());
    std::string_view term("alpha");
    EXPECT_THROW(reader.In(1, &term), std::logic_error);
}

TEST(SortedArrayGrowing, ValidityPrefixAndAllocationRollback) {
    SharedValidityBitmap validity(64);
    validity.PrepareAppend(65, true);
    validity.AppendNull(3);
    validity.AppendNull(64);
    validity.FinishAppend(65);
    const auto old = validity.Freeze();
    EXPECT_THROW(validity.PrepareAppend(
                     1000, true, [](size_t) { throw std::bad_alloc(); }),
                 std::bad_alloc);
    EXPECT_EQ(validity.Freeze().Count(), 65);
    validity.PrepareAppend(1000, true);
    validity.AppendNull(66);
    validity.FinishAppend(1000);
    for (size_t end = 0; end <= 65; ++end) {
        auto bitmap = old.ToBitmap(end);
        for (size_t i = 0; i < end; ++i)
            EXPECT_EQ(bool(bitmap[i]), i != 3 && i != 64);
    }
}
}  // namespace
}  // namespace milvus::index
