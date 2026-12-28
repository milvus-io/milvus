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

#include "index/scalar/bitmap/BitmapIndexLoader.h"
#include "index/test_utils/StorageTestUtils.h"

#include <array>
#include <cstdint>
#include <limits>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/Consts.h"
#include "common/Types.h"
#include "index/Meta.h"
#include "index/contracts/query/INullReader.h"
#include "index/scalar/bitmap/BitmapIndexReader.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/ScalarReaderFactory.h"
#include "index/test_utils/ScalarTestData.h"

namespace milvus::index::test {
namespace {

template <typename Posting>
void
CheckBitmapCache(bool offset_cache) {
    const cachinglayer::ResourceUsage limit{16 * 1024 * 1024, 0};
    auto dlist = std::make_shared<cachinglayer::internal::DList>(
        false, limit, limit, limit, cachinglayer::EvictionConfig{});
    std::vector<LoadSchedulingPriority> priorities;
    auto load = [&](OpContext* ctx)
        -> folly::coro::Task<
            std::unique_ptr<BitmapPostingStorage<std::string, Posting>>> {
        priorities.push_back(ctx->runtime_load_priority.value());
        BitmapPostingMap<std::string, Posting> postings;
        if constexpr (std::is_same_v<Posting, roaring::Roaring>) {
            postings["apple"].add(0);
        } else {
            auto posting = TargetBitmap(2, false);
            posting.set(0);
            postings.emplace("apple", std::move(posting));
        }
        auto validity = TargetBitmap(2, false);
        validity.set(0);
        co_return std::make_unique<BitmapPostingStorage<std::string, Posting>>(
            std::move(postings),
            BitmapStorageOptions{.valid_bitset = std::move(validity),
                                 .total_num_rows = 2,
                                 .value_type = DataType::VARCHAR,
                                 .offset_cache = offset_cache});
    };
    IndexCacheConfig cache{
        "bitmap-storage-test",
        cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                           cachinglayer::CellIdMappingMode::IDENTICAL,
                           cachinglayer::CellDataType::OTHER,
                           CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                           true},
        {1024 * 1024, 0},
        {},
        128};
    std::weak_ptr<
        cachinglayer::CacheSlot<BitmapPostingStorage<std::string, Posting>>>
        slot_lifetime;
    auto make_index = [&] {
        auto slot = std::make_shared<cachinglayer::CacheSlot<
            BitmapPostingStorage<std::string, Posting>>>(
            std::make_unique<SingleCellIndexStorageTranslator<
                BitmapPostingStorage<std::string, Posting>>>(
                cache, false, load),
            dlist.get(),
            true,
            true,
            true,
            std::chrono::seconds(5),
            std::chrono::seconds(5));
        slot_lifetime = slot;
        return CreateBitmapIndex<std::string, Posting>(
            slot,
            IndexMetadata{ReaderCaps{.predicate = true,
                                     .pattern_match = true,
                                     .value_lookup = true,
                                     .cheap_value_lookup = offset_cache},
                          Domain::Row,
                          DataType::VARCHAR,
                          2});
    };
    auto index = make_index();
    OpContext first_ctx;
    first_ctx.runtime_load_priority = LoadSchedulingPriority::High;
    OpContext second_ctx;
    second_ctx.runtime_load_priority = LoadSchedulingPriority::Low;
    auto first = index->CreateReader(&first_ctx);
    EXPECT_EQ(first->Count(), 2);
    EXPECT_TRUE(priorities.empty());
    const auto* values =
        dynamic_cast<const IScalarValueReader<std::string_view>*>(first.get());
    ASSERT_NE(values, nullptr);
    const int64_t rows[] = {0, 1};
    values->Gather(
        rows, 2, [&](int64_t i, const std::string_view* value, bool valid) {
            EXPECT_EQ(valid, i == 0);
            if (valid)
                EXPECT_EQ(*value, "apple");
        });
    EXPECT_EQ(values->Lookup(0), "apple");
    const auto scanned_bytes =
        first_ctx.storage_usage.scanned_total_bytes.load();
    ASSERT_GT(scanned_bytes, 0);
    EXPECT_FALSE(values->Lookup(1).has_value());
    EXPECT_EQ(values->Lookup(0), "apple");
    const auto* predicates =
        dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
            first.get());
    ASSERT_NE(predicates, nullptr);
    const std::string_view key = "apple";
    EXPECT_EQ(predicates->In(1, &key).count(), 1);
    EXPECT_EQ(predicates->NotIn(1, &key).count(), 0);
    EXPECT_EQ(predicates->Range(key, CompareOp::NotEqual).count(), 0);
    EXPECT_EQ(
        priorities,
        (std::vector<LoadSchedulingPriority>{LoadSchedulingPriority::High}));
    EXPECT_EQ(first_ctx.storage_usage.scanned_total_bytes.load(),
              scanned_bytes);
    index.reset();
    EXPECT_FALSE(slot_lifetime.expired());
    first.reset();
    EXPECT_TRUE(slot_lifetime.expired());
    index = make_index();
    auto second = index->CreateReader(&second_ctx);
    const auto* nulls = dynamic_cast<const INullReader*>(second.get());
    ASSERT_NE(nulls, nullptr);
    EXPECT_EQ(nulls->IsNull().count(), 1);
    EXPECT_EQ(priorities,
              (std::vector<LoadSchedulingPriority>{
                  LoadSchedulingPriority::High, LoadSchedulingPriority::Low}));
    index.reset();
    second.reset();
    EXPECT_TRUE(slot_lifetime.expired());
}

TEST(BitmapIndexCacheTest, OperationsSharePinUntilReaderDestruction) {
    for (const bool offset_cache : {false, true}) {
        CheckBitmapCache<roaring::Roaring>(offset_cache);
        CheckBitmapCache<TargetBitmap>(offset_cache);
    }
}

TEST(BitmapIndexOwnershipTest, RequestViewsShareKeysAndRetainTheIndex) {
    BitmapRoaringPostingMap<std::string> postings;
    postings["first"].add(0);
    postings["second"].add(1);
    TargetBitmap validity(3, true);
    validity.reset(2);
    auto index = CreateBitmapIndex<std::string>(
        std::move(postings),
        BitmapStorageOptions{.valid_bitset = std::move(validity),
                             .total_num_rows = 3,
                             .value_type = DataType::VARCHAR,
                             .offset_cache = true});
    std::weak_ptr<IIndex> index_lifetime = index;
    auto first = index->CreateReader(nullptr);
    auto second = index->CreateReader(nullptr);
    const auto* nulls = dynamic_cast<const INullReader*>(first.get());
    const auto* other = dynamic_cast<const INullReader*>(second.get());
    ASSERT_NE(nulls, nullptr);
    ASSERT_NE(other, nullptr);
    auto shared = nulls->SharedValidity();
    ASSERT_TRUE(shared.has_value());
    EXPECT_EQ(shared->kind, ValidityKind::Mixed);
    ASSERT_NE(shared->bits, nullptr);
    auto another = other->SharedValidity();
    ASSERT_TRUE(another.has_value());
    EXPECT_EQ(shared->bits, another->bits);
    EXPECT_TRUE((*shared->bits)[0]);
    EXPECT_FALSE((*shared->bits)[shared->bits->size() - 1]);
    ASSERT_NE(first.get(), second.get());
    EXPECT_EQ(index->Metadata().count, 3);
    EXPECT_TRUE(index->Metadata().caps.cheap_value_lookup);
    index.reset();
    EXPECT_FALSE(index_lifetime.expired());

    const auto* first_values =
        dynamic_cast<const IScalarValueReader<std::string_view>*>(first.get());
    const auto* second_values =
        dynamic_cast<const IScalarValueReader<std::string_view>*>(second.get());
    ASSERT_NE(first_values, nullptr);
    ASSERT_NE(second_values, nullptr);
    const int64_t offset = 1;
    const char* first_key = nullptr;
    first_values->Gather(
        &offset, 1, [&](int64_t, const std::string_view* value, bool valid) {
            ASSERT_TRUE(valid);
            ASSERT_NE(value, nullptr);
            first_key = value->data();
        });
    second_values->Gather(
        &offset, 1, [&](int64_t, const std::string_view* value, bool valid) {
            ASSERT_TRUE(valid);
            ASSERT_NE(value, nullptr);
            EXPECT_EQ(value->data(), first_key);
            EXPECT_EQ(*value, "second");
        });
    auto owned = first_values->Lookup(offset);
    first.reset();
    EXPECT_FALSE(index_lifetime.expired());
    const auto* predicates =
        dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
            second.get());
    ASSERT_NE(predicates, nullptr);
    const std::string_view key = "first";
    EXPECT_EQ(predicates->NotIn(1, &key).count(), 1);
    EXPECT_EQ(predicates->Range(key, CompareOp::Equal).count(), 1);
    second.reset();
    EXPECT_TRUE(index_lifetime.expired());
    EXPECT_EQ(owned, "second");
}

template <typename T>
void
ExpectPredicateProfiles(std::string_view type_name) {
    for (const auto suffix : {std::string_view{},
                              std::string_view{"Mmap"},
                              std::string_view{"NonNull"},
                              std::string_view{"NonNullMmap"}}) {
        const auto name =
            "Bitmap" + std::string(type_name) + std::string(suffix);
        const auto& backend = ScalarReaderBackends().Get<T>(name);
        EXPECT_TRUE(backend.DeriveCaps().predicate) << name;
    }
}

TEST(BitmapIndexReaderTest, AdvertisesPrimitivePredicateMatrix) {
    ExpectPredicateProfiles<bool>("Bool");
    ExpectPredicateProfiles<int8_t>("Int8");
    ExpectPredicateProfiles<int16_t>("Int16");
    ExpectPredicateProfiles<int32_t>("Int32");
    ExpectPredicateProfiles<int64_t>("Int64");
    ExpectPredicateProfiles<float>("Float");
    ExpectPredicateProfiles<double>("Double");
    ExpectPredicateProfiles<std::string_view>("Varchar");
}

TEST(BitmapIndexReaderTest, DenseUnionAcrossBlocksAndTail) {
    constexpr size_t rows = 1025;
    BitmapBitsetPostingMap<int64_t> postings;
    std::vector<int64_t> keys;
    for (int64_t key = 0; key < 12; ++key) {
        keys.push_back(key);
        TargetBitmap bits(rows);
        for (size_t i = key; i < rows; i += 13) {
            bits.set(i);
        }
        postings.emplace(key, std::move(bits));
    }
    auto reader = CreateBitmapIndexReader<int64_t>(
        std::move(postings),
        BitmapStorageOptions{.valid_bitset = TargetBitmap(rows, true),
                             .total_num_rows = rows});
    auto matches = reader->In(keys.size(), keys.data());
    for (size_t i = 0; i < rows; ++i) {
        EXPECT_EQ(bool(matches[i]), i % 13 != 12);
    }
}

TEST(BitmapIndexReaderTest, DenseUnionHandlesMissingAndDuplicateKeys) {
    BitmapBitsetPostingMap<int64_t> postings;
    for (int64_t key : {1, 2, 3}) {
        TargetBitmap bits(65);
        bits.set(key);
        bits.set(64);
        postings.emplace(key, std::move(bits));
    }
    auto index = CreateBitmapIndex<int64_t>(
        std::move(postings),
        BitmapStorageOptions{.valid_bitset = TargetBitmap(65, true),
                             .total_num_rows = 65,
                             .value_lookup = false});
    auto reader = index->CreateReader(nullptr);
    auto* predicate =
        dynamic_cast<const IScalarPredicateReader<int64_t>*>(reader.get());
    ASSERT_NE(predicate, nullptr);
    const int64_t keys[] = {9, 1, 1, 2, 3};
    EXPECT_FALSE(predicate->SharedPosting(9));
    auto posting = predicate->SharedPosting(1);
    ASSERT_TRUE(posting);
    EXPECT_EQ(posting, predicate->SharedPosting(1));
    EXPECT_TRUE(predicate->In(0, nullptr).none());
    EXPECT_TRUE(predicate->In(1, keys).none());
    EXPECT_EQ(predicate->In(3, keys).count(), 2);
    auto hits = predicate->In(5, keys);
    EXPECT_EQ(hits.count(), 4);
    EXPECT_TRUE(hits[64]);
    EXPECT_EQ(predicate->NotIn(5, keys).count(), 61);
    reader.reset();
    index.reset();
    EXPECT_EQ(posting->count(), 2);
    EXPECT_TRUE((*posting)[64]);
}

TEST(BitmapIndexReaderTest, SingleRoaringPostingRequiresExactValidityCoverage) {
    for (bool covers : {false, true}) {
        BitmapRoaringPostingMap<int64_t> postings;
        postings[1].add(0);
        TargetBitmap valid(3, false);
        valid.set(0);
        if (!covers)
            valid.set(2);
        auto index = CreateBitmapIndex<int64_t>(
            std::move(postings),
            BitmapStorageOptions{.valid_bitset = std::move(valid),
                                 .total_num_rows = 3});
        auto reader = index->CreateReader(nullptr);
        auto* predicate =
            dynamic_cast<const IScalarPredicateReader<int64_t>*>(reader.get());
        ASSERT_NE(predicate, nullptr);
        const int64_t keys[] = {9, 1};
        EXPECT_EQ(bool(predicate->SharedPosting(1)), covers);
        EXPECT_TRUE(predicate->In(1, keys).none());
        EXPECT_EQ(predicate->In(2, keys).count(), 1);
        EXPECT_EQ(predicate->NotIn(2, keys).count(), covers ? 0 : 1);
    }
}

TEST(BitmapIndexReaderTest, ProvidesInt64Queries) {
    // This promise is checked without capability filtering, so a regression
    // cannot silently remove this backend from the shared query suites.
    const auto& backend = ScalarReaderBackends().Get<int64_t>("BitmapInt64");
    const auto caps = backend.DeriveCaps();
    EXPECT_TRUE(caps.predicate);
    EXPECT_TRUE(caps.value_lookup);

    const std::array<int64_t, 1> values{42};
    const std::array<ScalarBuildBatch<int64_t>, 1> batches{
        ScalarBuildBatch<int64_t>{values, {}}};
    auto reader = backend.Create(ScalarBuildInput<int64_t>{batches});
    ASSERT_NE(reader, nullptr);
    EXPECT_TRUE(reader->Caps().predicate);
    EXPECT_TRUE(reader->Caps().value_lookup);
    EXPECT_NE(
        dynamic_cast<const IScalarPredicateReader<int64_t>*>(reader.get()),
        nullptr);
    EXPECT_NE(dynamic_cast<const IScalarValueReader<int64_t>*>(reader.get()),
              nullptr);
}

TEST(BitmapIndexReaderTest, ProvidesVarcharQueries) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("BitmapVarchar");
    const auto caps = backend.DeriveCaps();
    EXPECT_TRUE(caps.predicate);
    EXPECT_TRUE(caps.pattern_match);
    EXPECT_EQ(backend.PatternPolicy(PatternOp::Match),
              PatternQueryPolicy::UseAndRun);

    const std::array<std::string_view, 1> values{"value"};
    const std::array<ScalarBuildBatch<std::string_view>, 1> batches{
        ScalarBuildBatch<std::string_view>{values, {}}};
    auto reader = backend.Create(ScalarBuildInput<std::string_view>{batches});
    ASSERT_NE(reader, nullptr);
    EXPECT_TRUE(reader->Caps().predicate);
    EXPECT_TRUE(reader->Caps().pattern_match);
    EXPECT_NE(dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                  reader.get()),
              nullptr);
    EXPECT_NE(dynamic_cast<const IPatternMatchReader*>(reader.get()), nullptr);
}

TEST(BitmapIndexReaderTest, OffsetCacheBooleanParams) {
    ScalarTestData<int32_t> data({7, 8, 7});
    const ScalarTestInput<int32_t> input(data);
    const auto& builder =
        ScalarReaderBackends().Get<int32_t>("BitmapInt32NonNull");
    auto artifact = builder.Build(input.View(), {.row_count = 3});
    const auto packed = SerializeV3(*artifact);
    auto check = [&](const Config& params, bool enabled) {
        SCOPED_TRACE(params.dump());
        BackendCatalog catalog;
        catalog.Add<int32_t>({.name = "bitmap",
                              .family = families::kBitmap,
                              .load_params = params});
        const auto& backend = catalog.Get<int32_t>("bitmap");
        EXPECT_EQ(backend.DeriveCaps().cheap_value_lookup, enabled);
        const auto storage =
            OpenV3Storage<BitmapIndexLoader, int32_t, TargetBitmap>(
                backend, packed, {.row_count = 3});
        ASSERT_EQ(storage->offset_cache.size(), enabled ? 3 : 0);
        if (enabled) {
            ASSERT_NE(storage->offset_cache[1], nullptr);
            EXPECT_EQ(*storage->offset_cache[1], 8);
        }
    };
    check(Config::object(), false);
    check({{ENABLE_OFFSET_CACHE, true}}, true);
    check({{ENABLE_OFFSET_CACHE, false}}, false);
    for (const auto* value : {"true", "True", "TRUE", "1", "t", "T"}) {
        check({{ENABLE_OFFSET_CACHE, value}}, true);
    }
    for (const auto* value : {"false", "False", "FALSE", "0", "f", "F"}) {
        check({{ENABLE_OFFSET_CACHE, value}}, false);
    }
    for (const auto* value : {"TrUe", "TrueXXXX", " true", "true ", ""}) {
        check({{ENABLE_OFFSET_CACHE, value}}, false);
    }
}

TEST(BitmapIndexReaderTest, NullablePackedWordBoundaryKeepsFinalAllocation) {
    for (bool mmap : {false, true}) {
        SCOPED_TRACE(mmap);
        const auto& backend = ScalarReaderBackends().Get<int32_t>(
            mmap ? "BitmapInt32Mmap" : "BitmapInt32");
        std::array<int64_t, 2> resident{};
        for (const size_t rows : {size_t{64}, size_t{65}}) {
            ScalarTestData<int32_t> data(
                std::vector<int32_t>(rows, int32_t{7}));
            data.validity.reset(0);
            const ScalarTestInput<int32_t> input(data);
            auto artifact = backend.Build(input.View(), {.row_count = rows});
            auto storage =
                OpenV3Storage<BitmapIndexLoader, int32_t, TargetBitmap>(
                    backend, SerializeV3(*artifact), {.row_count = rows});
            resident[rows == 64 ? 0 : 1] = storage->CellByteSize().memory_bytes;
            auto index = CreateBitmapIndex(std::move(storage));
            auto reader = index->CreateReader(nullptr);
            ASSERT_NE(reader, nullptr);
            const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
            const auto* predicate =
                dynamic_cast<const IScalarPredicateReader<int32_t>*>(
                    reader.get());
            ASSERT_NE(nulls, nullptr);
            ASSERT_NE(predicate, nullptr);
            ExpectHits(nulls->IsNull(), rows, {0});
            const int32_t key = 7;
            EXPECT_EQ(predicate->In(1, &key).count(), rows - 1);
        }
        // The 65th row expands one validity word and one dense posting word.
        // Retaining a second validity staging buffer would add another word.
        EXPECT_EQ(resident[1] - resident[0], 2 * sizeof(uint64_t));
    }
}

// Roaring layout (keys above the build-mode bound): broad ranges take the
// complement path, narrow ones the forward path, both must equal a scan.
TEST(BitmapIndexReaderTest, RoaringRangeMatchesScan) {
    constexpr size_t kRows = 4096;
    constexpr int64_t kKeys = 640;
    constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
    constexpr int64_t kMax = std::numeric_limits<int64_t>::max();

    ScalarTestData<int64_t> data{std::vector<int64_t>(kRows)};
    for (size_t i = 0; i < kRows; ++i) {
        // Every key in [-320, 319] appears, and key 0 holds every 3rd row.
        data.values[i] =
            i % 3 == 0 ? 0 : static_cast<int64_t>(i % kKeys) - kKeys / 2;
    }
    data.values[1] = kMin;
    data.values[2] = kMax;
    std::set<int64_t> keys;
    for (size_t i = 0; i < kRows; ++i) {
        if (i % 7 == 0) {
            data.validity.reset(i);
        } else {
            keys.insert(data.values[i]);
        }
    }
    ASSERT_GT(keys.size(),
              static_cast<size_t>(DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND));
    const auto scan = [&](auto&& matches) {
        TargetBitmap expected(kRows, false);
        for (size_t i = 0; i < kRows; ++i) {
            if (data.validity[i] && matches(data.values[i])) {
                expected.set(i);
            }
        }
        return expected;
    };

    for (bool mmap : {false, true}) {
        SCOPED_TRACE(mmap);
        const auto& backend = ScalarReaderBackends().Get<int64_t>(
            mmap ? "BitmapInt64Mmap" : "BitmapInt64");
        const ScalarTestInput<int64_t> input(data);
        auto artifact = backend.Build(input.View(), {.row_count = kRows});
        const auto persisted = SerializeV3(*artifact);
        // The loader picks Roaring from this persisted key count.
        ASSERT_EQ(persisted.metadata.at(BITMAP_INDEX_LENGTH).get<size_t>(),
                  keys.size());
        auto reader = OpenV3(backend, persisted, {.row_count = kRows});
        ASSERT_NE(reader, nullptr);
        const auto* predicate =
            dynamic_cast<const IScalarPredicateReader<int64_t>*>(reader.get());
        ASSERT_NE(predicate, nullptr);

        using Cmp = bool (*)(int64_t, int64_t);
        const std::pair<CompareOp, Cmp> ops[] = {
            {CompareOp::LessThan, [](int64_t v, int64_t t) { return v < t; }},
            {CompareOp::LessEqual, [](int64_t v, int64_t t) { return v <= t; }},
            {CompareOp::GreaterThan,
             [](int64_t v, int64_t t) { return v > t; }},
            {CompareOp::GreaterEqual,
             [](int64_t v, int64_t t) { return v >= t; }},
        };
        for (const int64_t threshold : {kMin,
                                        int64_t{-321},
                                        int64_t{-320},
                                        int64_t{0},
                                        int64_t{319},
                                        int64_t{320},
                                        kMax}) {
            for (const auto& [op, matches] : ops) {
                SCOPED_TRACE(threshold);
                SCOPED_TRACE(static_cast<int>(op));
                const auto expected = scan(
                    [&](int64_t value) { return matches(value, threshold); });
                EXPECT_TRUE(predicate->Range(threshold, op) == expected);
            }
        }

        struct Interval {
            int64_t lo;
            bool lo_inc;
            int64_t hi;
            bool hi_inc;
        };
        for (const auto& range : {Interval{kMin, true, kMax, true},
                                  Interval{kMin, false, kMax, false},
                                  Interval{-320, true, 319, true},
                                  Interval{-319, true, 318, true},
                                  Interval{-10, false, 10, false},
                                  Interval{0, true, 0, true},
                                  Interval{0, true, 0, false},
                                  Interval{0, false, 0, true},
                                  Interval{0, false, 0, false},
                                  Interval{5, true, -5, true}}) {
            SCOPED_TRACE(range.lo);
            SCOPED_TRACE(range.hi);
            const auto expected = scan([&](int64_t value) {
                return (range.lo_inc ? value >= range.lo : value > range.lo) &&
                       (range.hi_inc ? value <= range.hi : value < range.hi);
            });
            EXPECT_TRUE(predicate->Range(
                            range.lo, range.lo_inc, range.hi, range.hi_inc) ==
                        expected);
        }
    }
}

// Non-nested ARRAY rows sit in one posting per element, so a row with values
// on both sides of a range still matches: the complement path must stay off.
TEST(BitmapIndexReaderTest, ArrayRangeKeepsForwardSemantics) {
    constexpr size_t kRows = 640;
    constexpr int64_t kShared = 100000;
    std::vector<OwnedArrayValue> values;
    values.reserve(kRows);
    for (size_t i = 0; i < kRows; ++i) {
        const std::array<int64_t, 2> row = {static_cast<int64_t>(i), kShared};
        values.push_back(
            OwnedArrayValue::FromFixed<int64_t>(DataType::INT64, row));
    }
    ScalarTestData<ArrayView> data(std::move(values));
    data.validity.reset(3);

    const auto& backend =
        ScalarReaderBackends().Get<ArrayView>("BitmapInt64Array");
    const ScalarTestInput<ArrayView> input(data);
    auto artifact = backend.Build(input.View(), {.row_count = kRows});
    const auto persisted = SerializeV3(*artifact);
    ASSERT_GT(persisted.metadata.at(BITMAP_INDEX_LENGTH).get<size_t>(),
              static_cast<size_t>(DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND));
    auto reader = OpenV3(backend, persisted, {.row_count = kRows});
    ASSERT_NE(reader, nullptr);
    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<int64_t>*>(reader.get());
    ASSERT_NE(predicate, nullptr);

    // Rows outside [320, kShared] hold fewer elements than rows inside, so a
    // complement over the outside postings would drop rows 0..319.
    TargetBitmap expected(kRows, true);
    expected.reset(3);
    EXPECT_TRUE(predicate->Range(int64_t{320}, CompareOp::GreaterEqual) ==
                expected);
    EXPECT_TRUE(predicate->Range(int64_t{320}, true, kShared, true) ==
                expected);
}

TEST(BitmapIndexReaderTest, SingleFinitePostingDoesNotMatchNaN) {
    BitmapRoaringPostingMap<double> postings;
    postings[1.0].add(0);
    TargetBitmap valid(2, false);
    valid.set(0);
    auto reader = CreateBitmapIndexReader<double>(
        std::move(postings),
        BitmapStorageOptions{.valid_bitset = valid.clone(),
                             .total_num_rows = 2,
                             .value_type = DataType::DOUBLE});
    const std::array<double, 2> mixed{std::numeric_limits<double>::quiet_NaN(),
                                      1.0};
    EXPECT_FALSE(reader->SharedPosting(mixed[0]));
    EXPECT_TRUE(reader->SharedPosting(1.0));
    EXPECT_TRUE(reader->In(1, mixed.data()).none());
    EXPECT_TRUE(reader->In(2, mixed.data()) == valid);
    EXPECT_TRUE(reader->NotIn(1, mixed.data()) == valid);
}

TEST(BitmapIndexReaderTest, NaNQueriesSortAboveAllFiniteKeys) {
    constexpr size_t kRows = 4;  // rows 0=1.0, 1=2.0, 2=3.0, 3=NULL
    const double nan = std::numeric_limits<double>::quiet_NaN();
    TargetBitmap empty(kRows, false);
    TargetBitmap row0(kRows, false);
    row0.set(0);
    TargetBitmap valid(kRows, true);
    valid.reset(3);
    TargetBitmap valid_except_row0(kRows, false);
    valid_except_row0.set(1);
    valid_except_row0.set(2);

    auto check_reader = [&](const BitmapIndexReader<double>& reader) {
        const std::array<double, 2> mixed{1.0, nan};
        const std::array<double, 2> all_nan{nan, nan};
        EXPECT_FALSE(reader.SharedPosting(nan));
        EXPECT_TRUE(reader.In(mixed.size(), mixed.data()) == row0);
        EXPECT_TRUE(reader.In(all_nan.size(), all_nan.data()) == empty);
        EXPECT_TRUE(reader.NotIn(mixed.size(), mixed.data()) ==
                    valid_except_row0);
        EXPECT_TRUE(reader.NotIn(all_nan.size(), all_nan.data()) == valid);

        EXPECT_TRUE(reader.Range(nan, CompareOp::Equal) == empty);
        EXPECT_TRUE(reader.Range(nan, CompareOp::NotEqual) == valid);
        EXPECT_TRUE(reader.Range(nan, CompareOp::LessThan) == valid);
        EXPECT_TRUE(reader.Range(nan, CompareOp::LessEqual) == valid);
        EXPECT_TRUE(reader.Range(nan, CompareOp::GreaterThan) == empty);
        EXPECT_TRUE(reader.Range(nan, CompareOp::GreaterEqual) == empty);

        EXPECT_TRUE(reader.Range(1.0, true, nan, true) == valid);
        EXPECT_TRUE(reader.Range(nan, true, 3.0, true) == empty);
        EXPECT_TRUE(reader.Range(nan, true, nan, true) == empty);
    };

    {
        BitmapRoaringPostingMap<double> postings;
        postings[1.0].add(0);
        postings[2.0].add(1);
        postings[3.0].add(2);
        auto reader = CreateBitmapIndexReader<double>(
            std::move(postings),
            BitmapStorageOptions{.valid_bitset = valid.clone(),
                                 .total_num_rows = kRows,
                                 .value_type = DataType::DOUBLE});
        check_reader(*reader);
    }
    {
        BitmapBitsetPostingMap<double> postings;
        for (size_t i = 0; i < 3; ++i) {
            TargetBitmap bm(kRows, false);
            bm.set(i);
            postings.emplace(static_cast<double>(i + 1), std::move(bm));
        }
        auto reader = CreateBitmapIndexReader<double>(
            std::move(postings),
            BitmapStorageOptions{.valid_bitset = valid.clone(),
                                 .total_num_rows = kRows,
                                 .value_type = DataType::DOUBLE});
        check_reader(*reader);
    }
}

}  // namespace
}  // namespace milvus::index::test
