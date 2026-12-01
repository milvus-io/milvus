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
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/growing/GrowingScalarSource.h"
#include "index/growing/SortedArrayGrowingIndex.h"
#include "segcore/ConcurrentVector.h"
#include "segcore/segcore_init_c.h"
#include "segcore/indexing/GrowingIndexSet.h"

namespace milvus::index {
namespace {
TEST(SortedArrayGrowing, BackendConfiguration) {
    auto& config = segcore::SegcoreConfig::default_config();
    const auto backend = config.get_mutable_scalar_index_backend();
    const auto rows = config.get_sorted_array_rebuild_rows();
    EXPECT_THROW(config.set_mutable_scalar_index_backend(
                     segcore::MutableScalarIndexBackend::SortedArray, 0),
                 SegcoreError);
    EXPECT_THROW(config.set_mutable_scalar_index_backend(
                     static_cast<segcore::MutableScalarIndexBackend>(99), 10),
                 SegcoreError);
    EXPECT_EQ(config.get_mutable_scalar_index_backend(), backend);
    EXPECT_EQ(config.get_sorted_array_rebuild_rows(), rows);
    config.set_mutable_scalar_index_backend(
        segcore::MutableScalarIndexBackend::SortedArray, 123);
    EXPECT_EQ(config.get_sorted_array_rebuild_rows(), 123);
    config.set_mutable_scalar_index_backend(backend, rows);
}

TEST(SortedArrayGrowing, BackendCConfigurationBoundary) {
    auto& config = segcore::SegcoreConfig::default_config();
    const auto backend = config.get_mutable_scalar_index_backend();
    const auto rows = config.get_sorted_array_rebuild_rows();
    auto status =
        SegcoreSetMutableScalarIndexBackend(CMutableScalarSortedArray, 123);
    ASSERT_EQ(status.error_code, Success);
    EXPECT_EQ(config.get_mutable_scalar_index_backend(),
              segcore::MutableScalarIndexBackend::SortedArray);
    for (const auto invalid_rows :
         {int64_t{-1}, int64_t{0}, int64_t{UINT32_MAX} + 1}) {
        status = SegcoreSetMutableScalarIndexBackend(CMutableScalarBTree,
                                                     invalid_rows);
        EXPECT_EQ(status.error_code, ConfigInvalid);
        free(const_cast<char*>(status.error_msg));
        EXPECT_EQ(config.get_mutable_scalar_index_backend(),
                  segcore::MutableScalarIndexBackend::SortedArray);
        EXPECT_EQ(config.get_sorted_array_rebuild_rows(), 123);
    }
    status = SegcoreSetMutableScalarIndexBackend(99, 32);
    EXPECT_EQ(status.error_code, ConfigInvalid);
    free(const_cast<char*>(status.error_msg));
    config.set_mutable_scalar_index_backend(backend, rows);
}

TEST(SortedArrayGrowing, ChunkSourceRetainsRawStorage) {
    std::vector<int64_t> values(47);
    std::iota(values.begin(), values.end(), int64_t{100});
    std::shared_ptr<const GrowingScalarSource> source;
    {
        segcore::ConcurrentVector<int64_t> raw(17);
        raw.set_data_raw(0, values.data(), values.size());
        source = segcore::MakeGrowingScalarSource(&raw);
    }
    for (auto [begin, end] : {std::pair{0, 47}, {13, 37}, {46, 47}, {17, 17}}) {
        int64_t next = begin;
        source->VisitRange(begin, end, [&](int64_t row, auto span) {
            EXPECT_EQ(row, next);
            EXPECT_LE(span.size(), 17 - row % 17);
            for (const auto value : span) EXPECT_EQ(value, values[next++]);
        });
        EXPECT_EQ(next, end);
    }
}

class TestScalarSource : public GrowingScalarSource {
 public:
    explicit TestScalarSource(size_t n) : values(n) {
        for (size_t i = 0; i < n; ++i)
            values[i] = static_cast<int64_t>((i * 13) % 31) - 15;
    }
    void
    VisitRange(int64_t begin,
               int64_t end,
               const Visitor& visitor) const override {
        if (fail.load())
            throw std::bad_alloc();
        if (on_visit)
            on_visit();
        ASSERT_GE(begin, 0);
        ASSERT_LE(end, values.size());
        // Deliberately cross bitmap words at non-aligned chunk boundaries.
        for (auto row = begin; row < end;) {
            auto count = std::min<int64_t>(end - row, 17 - row % 17);
            visitor(row, {values.data() + row, static_cast<size_t>(count)});
            row += count;
        }
        visits.emplace_back(begin, end);
    }
    std::vector<int64_t> values;
    mutable std::vector<std::pair<int64_t, int64_t>> visits;
    std::atomic<bool> fail{false};
    std::function<void()> on_visit;
};

void
Append(IGrowingIndex& owner,
       const TestScalarSource& source,
       size_t begin,
       size_t end,
       const bool* valid = nullptr) {
    dynamic_cast<IAppendable<ScalarBatch<int64_t>>&>(owner).Append(
        begin, {end - begin, source.values.data() + begin, valid});
}

void
CheckReader(const GrowingIndexSnapshotPin& pin,
            const std::vector<int64_t>& values,
            const bool* valid,
            size_t q) {
    ASSERT_EQ(pin.Reader().Count(), q);
    const auto& r =
        dynamic_cast<const IScalarPredicateReader<int64_t>&>(pin.Reader());
    const auto& nulls = dynamic_cast<const INullReader&>(pin.Reader());
    const int64_t terms[]{-12, 7, 7, 100};
    auto in = r.In(4, terms), not_in = r.NotIn(4, terms);
    auto is_null = nulls.IsNull(), not_null = nulls.IsNotNull();
    auto empty = r.In(0, nullptr), all_valid = r.NotIn(0, nullptr);
    auto range = r.Range(-7, true, 9, false);
    auto eq = r.Range(7, CompareOp::Equal),
         ne = r.Range(7, CompareOp::NotEqual);
    auto lt = r.Range(7, CompareOp::LessThan),
         le = r.Range(7, CompareOp::LessEqual);
    auto gt = r.Range(7, CompareOp::GreaterThan),
         ge = r.Range(7, CompareOp::GreaterEqual);
    auto reversed = r.Range(9, true, -7, true);
    for (const auto* result : {&in,
                               &not_in,
                               &is_null,
                               &not_null,
                               &empty,
                               &all_valid,
                               &range,
                               &eq,
                               &ne,
                               &lt,
                               &le,
                               &gt,
                               &ge,
                               &reversed})
        ASSERT_EQ(result->size(), q);
    for (size_t i = 0; i < q; ++i) {
        const bool v = !valid || valid[i];
        const auto x = values[i];
        const bool member = x == -12 || x == 7;
        EXPECT_EQ(bool(in[i]), v && member) << i;
        EXPECT_EQ(bool(not_in[i]), v && !member) << i;
        EXPECT_EQ(bool(is_null[i]), !v);
        EXPECT_EQ(bool(not_null[i]), v);
        EXPECT_FALSE(empty[i]);
        EXPECT_EQ(bool(all_valid[i]), v);
        EXPECT_EQ(bool(range[i]), v && x >= -7 && x < 9) << i;
        EXPECT_EQ(bool(eq[i]), v && x == 7);
        EXPECT_EQ(bool(ne[i]), v && x != 7);
        EXPECT_EQ(bool(lt[i]), v && x < 7);
        EXPECT_EQ(bool(le[i]), v && x <= 7);
        EXPECT_EQ(bool(gt[i]), v && x > 7);
        EXPECT_EQ(bool(ge[i]), v && x >= 7);
        EXPECT_FALSE(reversed[i]);
    }
}

TEST(SortedArrayGrowing, PrefixTailOldQueryAndRetainedReader) {
    auto source = std::make_shared<TestScalarSource>(257);
    auto owner = CreateSortedArrayGrowingIndex(source, {64});
    bool valid[257];
    for (size_t i = 0; i < 257; ++i) valid[i] = i % 5 != 0;
    CheckReader(owner->PinSnapshot(), source->values, valid, 0);
    Append(*owner, *source, 0, 31, valid);  // S=0: all tail.
    CheckReader(owner->PinSnapshot(), source->values, valid, 31);
    auto early = owner->PinSnapshot();
    Append(*owner, *source, 31, 70, valid + 31);   // S=70.
    Append(*owner, *source, 70, 103, valid + 70);  // S=70, N=103.
    for (const auto q : {0, 1, 31, 63, 64, 65, 69, 70, 71, 101, 103}) {
        source->visits.clear();
        auto pin = owner->PinSnapshot(nullptr, q);
        CheckReader(pin, source->values, valid, q);
        EXPECT_EQ(pin.CoveredRowEnd(), 103);
        if (q <= 70)
            EXPECT_TRUE(source->visits.empty());
        for (auto [begin, end] : source->visits) {
            EXPECT_EQ(begin, 70);
            EXPECT_EQ(end, q);
        }
    }
    auto mixed = owner->PinSnapshot();
    Append(*owner, *source, 103, 257, valid + 103);
    CheckReader(early, source->values, valid, 31);
    CheckReader(mixed, source->values, valid, 103);
    auto latest = owner->PinSnapshot();
    auto copy = source->values;
    std::weak_ptr<TestScalarSource> weak = source;
    owner.reset();
    source.reset();
    EXPECT_FALSE(weak.expired());
    CheckReader(latest, copy, valid, 257);
    CheckReader(mixed, copy, valid, 103);
    early = {};
    mixed = {};
    latest = {};
    EXPECT_TRUE(weak.expired());
}

TEST(SortedArrayGrowing, BuildFailureRetryAndMemoryRetirement) {
    auto source = std::make_shared<TestScalarSource>(256);
    auto owner = CreateSortedArrayGrowingIndex(source, {64});
    Append(*owner, *source, 0, 64);
    const auto original_bytes = *owner->MemoryUsage();
    auto old = owner->PinSnapshot();
    source->fail = true;
    EXPECT_THROW(Append(*owner, *source, 64, 128), std::bad_alloc);
    EXPECT_EQ(owner->PinSnapshot().CoveredRowEnd(), 64);
    EXPECT_EQ(*owner->MemoryUsage(), original_bytes);
    CheckReader(
        old, source->values, nullptr, 64);  // fully sorted: no source read.
    source->fail = false;
    Append(*owner, *source, 64, 128);
    CheckReader(owner->PinSnapshot(), source->values, nullptr, 128);
    const auto retained_bytes = *owner->MemoryUsage();
    old = {};
    EXPECT_LT(*owner->MemoryUsage(), retained_bytes);
    const auto stable_bytes = *owner->MemoryUsage();
    Append(*owner, *source, 64, 128);  // idempotent accepted-range retry.
    EXPECT_EQ(*owner->MemoryUsage(), stable_bytes);
    EXPECT_EQ(owner->PinSnapshot().CoveredRowEnd(), 128);
    auto& writer = dynamic_cast<IAppendable<ScalarBatch<int64_t>>&>(*owner);
    EXPECT_ANY_THROW(writer.Append(129, {1, source->values.data(), nullptr}));
    EXPECT_ANY_THROW(writer.Append(std::numeric_limits<uint32_t>::max(),
                                   {2, source->values.data(), nullptr}));
    EXPECT_EQ(owner->PinSnapshot().CoveredRowEnd(), 128);
}

TEST(SortedArrayGrowing, FlushAndAllNull) {
    auto source = std::make_shared<TestScalarSource>(67);
    auto owner = CreateSortedArrayGrowingIndex(source, {1000});
    bool valid[67]{};
    Append(*owner, *source, 0, 67, valid);
    CheckReader(owner->PinSnapshot(), source->values, valid, 67);
    owner->Flush();
    source->visits.clear();
    CheckReader(owner->PinSnapshot(), source->values, valid, 67);
    EXPECT_TRUE(source->visits.empty());
}

TEST(SortedArrayGrowing, QueryDoesNotWaitForRebuild) {
    auto source = std::make_shared<TestScalarSource>(128);
    auto owner = CreateSortedArrayGrowingIndex(source, {64});
    Append(*owner, *source, 0, 64);
    std::promise<void> entered, release;
    auto released = release.get_future().share();
    source->on_visit = [&] {
        entered.set_value();
        released.wait();
    };
    auto writer = std::async(std::launch::async,
                             [&] { Append(*owner, *source, 64, 128); });
    entered.get_future().wait();
    auto reader = std::async(std::launch::async, [&] {
        owner->CommitIfNeeded();
        CheckReader(owner->PinSnapshot(), source->values, nullptr, 64);
    });
    const auto ready = reader.wait_for(std::chrono::seconds(2));
    release
        .set_value();  // Always unblock the writer, including a failed check.
    EXPECT_EQ(ready, std::future_status::ready);
    reader.get();
    writer.get();
    source->on_visit = {};
    CheckReader(owner->PinSnapshot(), source->values, nullptr, 128);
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
