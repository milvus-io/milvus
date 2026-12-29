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

#include "index/scalar/sort/SortedIndexLoader.h"
#include "index/test_utils/StorageTestUtils.h"

#include <array>
#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <sys/mman.h>
#include <unistd.h>
#include <string_view>
#include <variant>
#include <vector>

#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "folly/CancellationToken.h"
#include "folly/ScopeGuard.h"
#include "glog/logging.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/contracts/query/IPkLookupReader.h"
#include "index/scalar/sort/SortedIndexFormat.h"
#include "index/scalar/sort/SortedIndexReader.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "index/test_utils/ScalarReaderFactory.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/ScalarTestData.h"
#include "storage/artifact/LocalDirectory.h"

namespace milvus::index::test {
namespace {

TEST(SortedIndexCacheTest, OperationsSharePinUntilReaderDestruction) {
    const cachinglayer::ResourceUsage limit{16 * 1024 * 1024, 0};
    auto dlist = std::make_shared<cachinglayer::internal::DList>(
        false, limit, limit, limit, cachinglayer::EvictionConfig{});
    std::vector<LoadSchedulingPriority> priorities;
    auto load = [&](OpContext* ctx)
        -> folly::coro::Task<
            std::unique_ptr<SortedIndexStorage<std::string_view>>> {
        priorities.push_back(ctx->runtime_load_priority.value());
        auto built =
            SortedLayout<std::string_view>::Build({"apple"}, {{0}}, 2, {});
        SortedIndexStorage<std::string_view>::OpenArgs args;
        args.state.valid_bitset =
            std::make_shared<TargetBitmap>(std::move(built.validity));
        args.state.total_num_rows = 2;
        args.storage.layout = std::move(built.layout);
        co_return std::make_unique<SortedIndexStorage<std::string_view>>(
            std::move(args));
    };
    IndexCacheConfig cache{
        "sorted-storage-test",
        cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                           cachinglayer::CellIdMappingMode::IDENTICAL,
                           cachinglayer::CellDataType::OTHER,
                           CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                           true},
        {1024 * 1024, 0},
        {},
        128};
    std::weak_ptr<cachinglayer::CacheSlot<SortedIndexStorage<std::string_view>>>
        slot_lifetime;
    auto make_index = [&] {
        auto slot = std::make_shared<
            cachinglayer::CacheSlot<SortedIndexStorage<std::string_view>>>(
            std::make_unique<SingleCellIndexStorageTranslator<
                SortedIndexStorage<std::string_view>>>(cache, false, load),
            dlist.get(),
            true,
            true,
            true,
            std::chrono::seconds(5),
            std::chrono::seconds(5));
        slot_lifetime = slot;
        return std::make_shared<SortedIndex<std::string_view>>(
            slot,
            IndexMetadata{ReaderCaps{.predicate = true,
                                     .pattern_match = true,
                                     .value_lookup = true,
                                     .cheap_value_lookup = true},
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
    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
            first.get());
    ASSERT_NE(predicate, nullptr);
    const std::string_view key = "apple";
    EXPECT_EQ(predicate->Range(key, CompareOp::Equal).count(), 1);
    const auto scanned_bytes =
        first_ctx.storage_usage.scanned_total_bytes.load();
    ASSERT_GT(scanned_bytes, 0);
    EXPECT_EQ(predicate->NotIn(1, &key).count(), 0);
    const int64_t rows[] = {0, 1};
    values->Gather(
        rows, 2, [&](int64_t i, const std::string_view* value, bool valid) {
            EXPECT_EQ(valid, i == 0);
            if (valid)
                EXPECT_EQ(*value, "apple");
        });
    EXPECT_EQ(
        priorities,
        (std::vector<LoadSchedulingPriority>{LoadSchedulingPriority::High}));
    EXPECT_EQ(values->Lookup(0), "apple");
    EXPECT_FALSE(values->Lookup(1).has_value());
    EXPECT_EQ(values->Lookup(0), "apple");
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

TEST(SortedIndexOwnershipTest, ReadersShareLayoutAndPreserveNulls) {
    auto built = SortedLayout<std::string_view>::Build({"apple"}, {{0}}, 2, {});
    std::weak_ptr<const SortedLayout<std::string_view>> lifetime = built.layout;
    SortedIndexStorage<std::string_view>::OpenArgs args;
    args.state.valid_bitset =
        std::make_shared<TargetBitmap>(std::move(built.validity));
    args.state.total_num_rows = 2;
    args.storage.layout = std::move(built.layout);
    auto index =
        std::make_shared<SortedIndex<std::string_view>>(std::move(args));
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
    EXPECT_NE(first.get(), second.get());
    index.reset();
    first.reset();
    EXPECT_FALSE(lifetime.expired());
    const auto* predicates =
        dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
            second.get());
    ASSERT_NE(predicates, nullptr);
    const std::string_view value = "missing";
    const auto hits = predicates->NotIn(1, &value);
    ASSERT_EQ(hits.size(), 2);
    EXPECT_TRUE(hits[0]);
    EXPECT_FALSE(hits[1]);
    second.reset();
    EXPECT_TRUE(lifetime.expired());
}

template <typename T>
void
ExpectPredicateProfiles(std::string_view type_name) {
    for (const auto suffix : {std::string_view{},
                              std::string_view{"Mmap"},
                              std::string_view{"NonNull"},
                              std::string_view{"NonNullMmap"}}) {
        const auto name =
            "Sorted" + std::string(type_name) + std::string(suffix);
        const auto& backend = ScalarReaderBackends().Get<T>(name);
        EXPECT_TRUE(backend.DeriveCaps().predicate) << name;
    }
}

TEST(SortedIndexReaderTest, AdvertisesPrimitivePredicateMatrix) {
    ExpectPredicateProfiles<bool>("Bool");
    ExpectPredicateProfiles<int8_t>("Int8");
    ExpectPredicateProfiles<int16_t>("Int16");
    ExpectPredicateProfiles<int32_t>("Int32");
    ExpectPredicateProfiles<int64_t>("Int64");
    ExpectPredicateProfiles<float>("Float");
    ExpectPredicateProfiles<double>("Double");
    ExpectPredicateProfiles<std::string_view>("Varchar");
}

TEST(SortedIndexReaderTest, ProvidesInt64Queries) {
    // This promise is checked without capability filtering, so a regression
    // cannot silently remove this backend from the shared query suites.
    const auto& backend = ScalarReaderBackends().Get<int64_t>("SortedInt64");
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

TEST(SortedIndexReaderTest, ProvidesVarcharQueries) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarchar");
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

TEST(SortedIndexReaderTest, MmapAccountsValidityWordOnce) {
    constexpr size_t rows = 65;
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("SortedInt64Mmap");
    std::vector<int64_t> values(rows);
    for (size_t row = 0; row < rows; ++row)
        values[row] = static_cast<int64_t>(row);
    ScalarTestData<int64_t> data(std::move(values));
    data.validity.reset(0);
    const ScalarTestInput<int64_t> input(data);
    auto artifact = backend.Build(input.View(), {.row_count = rows});
    auto storage = OpenV3Storage<SortedIndexLoader, int64_t>(
        backend, SerializeV3(*artifact), {.row_count = rows});
    const auto usage = storage->CellByteSize();
    EXPECT_EQ(usage.memory_bytes,
              static_cast<int64_t>(TargetBitmap(rows).size_in_bytes()));
    EXPECT_GT(usage.file_bytes, 0);
    auto index = std::make_shared<SortedIndex<int64_t>>(std::move(storage));
    auto reader = index->CreateReader(nullptr);
    const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
    ASSERT_NE(nulls, nullptr);
    ExpectHits(nulls->IsNull(), rows, {0});
}

template <typename T>
void
ExpectMembershipAfterReload(const std::string& name,
                            const std::vector<ScalarTestValue<T>>& rows,
                            const std::vector<T>& terms) {
    for (const auto& suffix : {std::string{}, std::string{"Mmap"}}) {
        const auto& backend = ScalarReaderBackends().Get<T>(name + suffix);
        for (int null_mode : {0, 1, 2}) {
            SCOPED_TRACE(name + suffix +
                         ":null_mode=" + std::to_string(null_mode));
            ScalarTestData<T> data(rows);
            for (size_t row = 0; row < rows.size(); ++row) {
                if (null_mode == 2 || (null_mode == 1 && row % 3 == 0)) {
                    data.validity.reset(row);
                }
            }
            const ScalarTestInput<T> input(data);
            auto artifact = backend.Build(input.View());
            auto reader = OpenV3(
                backend, SerializeV3(*artifact), {.row_count = rows.size()});
            ASSERT_NE(reader, nullptr);
            const auto* predicate =
                dynamic_cast<const IScalarPredicateReader<T>*>(reader.get());
            ASSERT_NE(predicate, nullptr);
            for (size_t count : {0, 1, 127, 128, 129}) {
                std::vector<T> queries;
                for (size_t i = 0; i < count; ++i) {
                    queries.push_back(terms[i % terms.size()]);
                }
                for (int order : {0, 1, 2}) {
                    if (order == 1) {
                        std::sort(queries.begin(), queries.end());
                    }
                    if (order == 2) {
                        std::reverse(queries.begin(), queries.end());
                    }
                    const auto original = queries;
                    const auto in =
                        predicate->In(queries.size(), queries.data());
                    const auto not_in =
                        predicate->NotIn(queries.size(), queries.data());
                    ASSERT_EQ(in.size(), rows.size());
                    ASSERT_EQ(not_in.size(), rows.size());
                    for (size_t row = 0; row < rows.size(); ++row) {
                        const bool hit = std::find(queries.begin(),
                                                   queries.end(),
                                                   rows[row]) != queries.end();
                        EXPECT_EQ(in[row], data.validity[row] && hit) << row;
                        EXPECT_EQ(not_in[row], data.validity[row] && !hit)
                            << row;
                    }
                    EXPECT_EQ(queries, original);
                }
            }
        }
    }
}

TEST(SortedIndexReaderTest, MembershipMatchesScanAfterHeapAndMmapReload) {
    std::vector<int64_t> integers;
    std::vector<double> reals;
    std::vector<std::string> strings;
    const std::vector<std::string> dictionary{"",
                                              "alpha",
                                              std::string("alpha\0beta", 10),
                                              "中文",
                                              std::string(256, 'x')};
    for (size_t row = 0; row < 129; ++row) {
        integers.push_back(static_cast<int64_t>(row % 17) - 8);
        reals.push_back(row % 5 == 0 ? -0.0
                                     : static_cast<double>(row % 17) - 8.25);
        strings.push_back(dictionary[row % dictionary.size()]);
    }
    ExpectMembershipAfterReload<int64_t>(
        "SortedInt64", integers, {7, -8, 99, 7, 0});
    ExpectMembershipAfterReload<double>(
        "SortedDouble", reals, {0.0, -8.25, 99.0, -0.0, 7.75});
    ExpectMembershipAfterReload<std::string_view>(
        "SortedVarchar",
        strings,
        {dictionary[4], dictionary[2], "missing", "", dictionary[2]});
}

// Range, ==, !=, IN and NOT IN against brute force over `rows`, of which only
// the rows set in `validity` hold their value. `pivots` are comparison and
// range bounds; IN sets are single pivots, pivot prefixes, alternate pivots
// and `sets`.
template <typename T>
void
ExpectPredicatesMatchBruteForce(const IScalarPredicateReader<T>& predicate,
                                const std::vector<ScalarTestValue<T>>& rows,
                                const TargetBitmap& validity,
                                const std::vector<T>& pivots,
                                const std::vector<std::vector<T>>& sets) {
    const auto compare = [](const T& value, const T& pivot, CompareOp op) {
        switch (op) {
            case CompareOp::Equal:
                return value == pivot;
            case CompareOp::NotEqual:
                return value != pivot;
            case CompareOp::LessThan:
                return value < pivot;
            case CompareOp::LessEqual:
                return value <= pivot;
            case CompareOp::GreaterThan:
                return value > pivot;
            case CompareOp::GreaterEqual:
                return value >= pivot;
        }
        return false;
    };
    const std::vector<CompareOp> ops{CompareOp::Equal,
                                     CompareOp::NotEqual,
                                     CompareOp::LessThan,
                                     CompareOp::LessEqual,
                                     CompareOp::GreaterThan,
                                     CompareOp::GreaterEqual};
    const auto expect = [&](const TargetBitmap& actual, auto hit) {
        ASSERT_EQ(actual.size(), rows.size());
        for (size_t row = 0; row < rows.size(); ++row) {
            const T value = rows[row];
            ASSERT_EQ(actual[row], validity[row] && hit(value)) << row;
        }
    };
    const auto expect_membership = [&](const std::vector<T>& set) {
        const auto hit = [&](const T& value) {
            return std::find(set.begin(), set.end(), value) != set.end();
        };
        expect(predicate.In(set.size(), set.data()), hit);
        expect(predicate.NotIn(set.size(), set.data()),
               [&](const T& value) { return !hit(value); });
    };
    for (size_t i = 0; i < pivots.size(); ++i) {
        SCOPED_TRACE("membership=" + std::to_string(i));
        // One value, a prefix of the pivots, and every other pivot from i
        // on: one position range or several, narrow or wide.
        expect_membership({pivots[i]});
        expect_membership(
            std::vector<T>(pivots.begin(), pivots.begin() + i + 1));
        std::vector<T> alternate;
        for (size_t j = i; j < pivots.size(); j += 2) {
            alternate.push_back(pivots[j]);
        }
        expect_membership(alternate);
    }
    for (size_t i = 0; i < sets.size(); ++i) {
        SCOPED_TRACE("set=" + std::to_string(i));
        expect_membership(sets[i]);
    }
    for (size_t i = 0; i < pivots.size(); ++i) {
        const auto& pivot = pivots[i];
        for (auto op : ops) {
            SCOPED_TRACE("pivot=" + std::to_string(i) +
                         " op=" + std::to_string(static_cast<int>(op)));
            expect(predicate.Range(pivot, op),
                   [&](const T& value) { return compare(value, pivot, op); });
        }
        for (size_t j = i; j < pivots.size(); ++j) {
            const auto& hi = pivots[j];
            for (bool lo_inc : {false, true}) {
                for (bool hi_inc : {false, true}) {
                    SCOPED_TRACE("range=" + std::to_string(i) + "," +
                                 std::to_string(j));
                    expect(
                        predicate.Range(pivot, lo_inc, hi, hi_inc),
                        [&](const T& value) {
                            return (lo_inc ? pivot <= value : pivot < value) &&
                                   (hi_inc ? value <= hi : value < hi);
                        });
                }
            }
        }
    }
}

// Range, ==, !=, IN and NOT IN choose between writing matched rows and
// scanning the row -> position map by how many rows they would write. Cover
// selectivities on both sides of that choice, with one matched position range
// and several, with and without nulls, against brute force.
template <typename T>
void
ExpectComparisonsMatchScan(const std::string& name,
                           const std::vector<ScalarTestValue<T>>& rows,
                           const std::vector<T>& pivots,
                           const std::vector<std::vector<T>>& sets) {
    for (const auto& suffix : {std::string{}, std::string{"Mmap"}}) {
        const auto& backend = ScalarReaderBackends().Get<T>(name + suffix);
        for (bool with_nulls : {false, true}) {
            SCOPED_TRACE(name + suffix + (with_nulls ? ":nulls" : ""));
            ScalarTestData<T> data(rows);
            if (with_nulls) {
                for (size_t row = 0; row < rows.size(); row += 5) {
                    data.validity.reset(row);
                }
            }
            const ScalarTestInput<T> input(data);
            auto artifact = backend.Build(input.View());
            auto reader = OpenV3(
                backend, SerializeV3(*artifact), {.row_count = rows.size()});
            ASSERT_NE(reader, nullptr);
            const auto* predicate =
                dynamic_cast<const IScalarPredicateReader<T>*>(reader.get());
            ASSERT_NE(predicate, nullptr);
            ExpectPredicatesMatchBruteForce<T>(
                *predicate, rows, data.validity, pivots, sets);
        }
    }
}

TEST(SortedIndexReaderTest, ComparisonsMatchScanAtEverySelectivity) {
    constexpr size_t kRows = 1024;
    for (size_t distinct : {size_t{4}, size_t{37}, kRows}) {
        SCOPED_TRACE("distinct=" + std::to_string(distinct));
        std::vector<int64_t> integers;
        std::vector<std::string> strings;
        for (size_t row = 0; row < kRows; ++row) {
            // Shuffle values across rows so row order differs from value
            // order.
            const auto value = (row * 389) % kRows % distinct;
            integers.push_back(static_cast<int64_t>(value));
            strings.push_back(fmt::format("v{:05}", value));
        }
        std::vector<int64_t> integer_pivots;
        std::vector<std::string> string_pivots;
        for (size_t percent : {0, 1, 3, 5, 10, 30, 50, 70, 90, 97, 100}) {
            const auto value = distinct * percent / 100;
            integer_pivots.push_back(static_cast<int64_t>(value));
            string_pivots.push_back(fmt::format("v{:05}", value));
        }
        integer_pivots.push_back(-1);
        string_pivots.push_back("a");
        string_pivots.push_back("w");
        // IN sets over the value domain: adjacent values merge into one
        // position range, values with gaps between them do not. Each takes
        // the first `percent` of the domain, plus a missing value.
        std::vector<std::vector<int64_t>> integer_sets;
        std::vector<std::vector<std::string>> string_sets;
        for (size_t percent : {1, 10, 30, 50, 90, 100}) {
            const auto limit = distinct * percent / 100;
            for (size_t step : {1, 2, 3}) {
                integer_sets.emplace_back(1, -1);
                string_sets.emplace_back(1, "a");
                for (size_t value = 0; value < limit; value += step) {
                    integer_sets.back().push_back(static_cast<int64_t>(value));
                    string_sets.back().push_back(fmt::format("v{:05}", value));
                }
            }
        }
        std::vector<std::vector<std::string_view>> string_set_views;
        for (const auto& set : string_sets) {
            string_set_views.emplace_back(set.begin(), set.end());
        }
        ExpectComparisonsMatchScan<int64_t>(
            "SortedInt64", integers, integer_pivots, integer_sets);
        ExpectComparisonsMatchScan<std::string_view>(
            "SortedVarchar",
            strings,
            std::vector<std::string_view>(string_pivots.begin(),
                                          string_pivots.end()),
            string_set_views);
    }
}

TEST(SortedIndexReaderTest, PkLookupContainIsPointMembership) {
    const std::array<int64_t, 5> values{5, 1, 3, 3, 9};
    const std::array<ScalarBuildBatch<int64_t>, 1> batches{
        ScalarBuildBatch<int64_t>{values, {}}};
    const auto& backend = ScalarReaderBackends().Get<int64_t>("SortedInt64");
    auto reader = backend.Create(ScalarBuildInput<int64_t>{batches});
    ASSERT_NE(reader, nullptr);

    // The STL_SORT reader IS a PK lookup reader, and therefore also a scalar
    // predicate reader (IPkLookupReader inherits IScalarPredicateReader).
    const auto* pk =
        dynamic_cast<const IPkLookupReader<int64_t>*>(reader.get());
    ASSERT_NE(pk, nullptr);
    ASSERT_NE(dynamic_cast<const IScalarPredicateReader<int64_t>*>(pk),
              nullptr);

    EXPECT_TRUE(pk->Contain(1));
    EXPECT_TRUE(pk->Contain(3));
    EXPECT_TRUE(pk->Contain(5));
    EXPECT_TRUE(pk->Contain(9));
    EXPECT_FALSE(pk->Contain(7));
    EXPECT_FALSE(pk->Contain(0));
}

TEST(SortedIndexReaderTest, PkLookupContainVarchar) {
    const std::array<std::string_view, 4> values{
        "banana", "apple", "cherry", "apple"};
    const std::array<ScalarBuildBatch<std::string_view>, 1> batches{
        ScalarBuildBatch<std::string_view>{values, {}}};
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarchar");
    auto reader = backend.Create(ScalarBuildInput<std::string_view>{batches});
    ASSERT_NE(reader, nullptr);

    const auto* pk =
        dynamic_cast<const IPkLookupReader<std::string_view>*>(reader.get());
    ASSERT_NE(pk, nullptr);
    EXPECT_TRUE(pk->Contain("apple"));
    EXPECT_TRUE(pk->Contain("banana"));
    EXPECT_TRUE(pk->Contain("cherry"));
    EXPECT_FALSE(pk->Contain("mango"));
}

// Check a single reader across point, bitmap and ordered operations.
// The bitmap addresses physical rows, while the result order depends on T.
template <typename T>
void
CheckUniquePkOffsets(const char* name,
                     const std::array<T, 4>& values,
                     T missing,
                     const std::vector<int64_t>& ordered) {
    const std::array<ScalarBuildBatch<T>, 1> batches{
        ScalarBuildBatch<T>{values, {}}};
    const auto& backend = ScalarReaderBackends().Get<T>(name);
    auto artifact = backend.Build(ScalarBuildInput<T>{batches});
    auto reader =
        OpenV3(backend, SerializeV3(*artifact), {.row_count = values.size()});
    const auto* pk = dynamic_cast<const IPkLookupReader<T>*>(reader.get());
    ASSERT_NE(pk, nullptr);
    const std::array<T, 3> terms{values[3], missing, values[1]};
    const auto in = pk->In(terms.size(), terms.data());
    const auto range = pk->Range(values[1], true, values[0], false);
    ASSERT_EQ(in.size(), values.size());
    ASSERT_EQ(range.size(), values.size());
    EXPECT_FALSE(pk->Contain(missing));
    TargetBitmap excluded(values.size(), false);
    for (size_t i = 0; i < values.size(); ++i) {
        EXPECT_TRUE(pk->Contain(values[i]));
        EXPECT_EQ(in[i], i == 1 || i == 3);
        EXPECT_EQ(range[i], i == 1 || i == 3);
    }
    const auto [all, more] = pk->FindFirstN(0, excluded.view());
    EXPECT_EQ(all, ordered);
    EXPECT_FALSE(more);
    // Exclude both non-matches and then mask the first matching row.
    excluded.set(0);
    excluded.set(2);
    const auto [page, next] = pk->FindFirstN(1, excluded.view());
    EXPECT_EQ(page, (std::vector<int64_t>{1}));
    EXPECT_TRUE(next);
    excluded.set(1);
    const auto [last, done] = pk->FindFirstN(1, excluded.view());
    EXPECT_EQ(last, (std::vector<int64_t>{3}));
    EXPECT_FALSE(done);
}

TEST(SortedIndexReaderTest, PkLookupUniqueOffsetsAfterReload) {
    CheckUniquePkOffsets<int64_t>(
        "SortedInt64", {30, 2, 100, 20}, 99, {1, 3, 0, 2});
    CheckUniquePkOffsets<std::string_view>(
        "SortedVarchar", {"30", "2", "100", "20"}, "99", {2, 1, 3, 0});
}

TEST(SortedIndexReaderTest, PkLookupFindFirstNIsPkOrdered) {
    // Rows are built in input order 0..4; STL_SORT orders the data by value,
    // so the PK-ordered row sequence is (1,row1),(3,row2),(3,row3),(5,row0),
    // (9,row4). FindFirstN dedups by PK: one offset per value — the largest
    // unfiltered row offset for that value (pk2offset's latest-per-key
    // contract, review #4830548202). The deduped PK-ordered sequence is
    // (1,row1),(3,row3),(5,row0),(9,row4).
    const std::array<int64_t, 5> values{5, 1, 3, 3, 9};
    const std::array<ScalarBuildBatch<int64_t>, 1> batches{
        ScalarBuildBatch<int64_t>{values, {}}};
    const auto& backend = ScalarReaderBackends().Get<int64_t>("SortedInt64");
    auto reader = backend.Create(ScalarBuildInput<int64_t>{batches});
    ASSERT_NE(reader, nullptr);
    const auto* pk =
        dynamic_cast<const IPkLookupReader<int64_t>*>(reader.get());
    ASSERT_NE(pk, nullptr);

    const TargetBitmap unfiltered(5, false);
    const BitsetTypeView all = unfiltered.view();
    const auto [all_offsets, all_more] = pk->FindFirstN(5, all);
    EXPECT_FALSE(all_more);
    EXPECT_EQ(all_offsets, (std::vector<int64_t>{1, 3, 0, 4}));

    // limit <= 0 means "no limit" at the index layer (Unlimited/NoLimit map
    // through segcore before reaching the reader).
    const auto [unlimited, unlimited_more] = pk->FindFirstN(-1, all);
    EXPECT_FALSE(unlimited_more);
    EXPECT_EQ(unlimited, all_offsets);

    // A limit below the passing group count reports more groups beyond it.
    const auto [two, two_more] = pk->FindFirstN(2, all);
    EXPECT_EQ(two, (std::vector<int64_t>{1, 3}));
    EXPECT_TRUE(two_more);

    // Filtering: bitset 1 = filtered out. Dropping row 0 (value 5) leaves the
    // deduped PK-ordered sequence 1,3,9 (rows 1,3,4).
    TargetBitmap filtered(5, false);
    filtered.set(0);
    const BitsetTypeView fview = filtered.view();
    const auto [fh, fh_more] = pk->FindFirstN(3, fview);
    EXPECT_EQ(fh, (std::vector<int64_t>{1, 3, 4}));
    EXPECT_FALSE(fh_more);
    const auto [frest, frest_more] = pk->FindFirstN(0, fview);
    EXPECT_EQ(frest, (std::vector<int64_t>{1, 3, 4}));
    EXPECT_FALSE(frest_more);
}

TEST(SortedIndexReaderTest, PkLookupFindFirstNDedupLatestPerPk) {
    // Duplicate PKs at rows 0 and 1. STL_SORT orders by value only, so the
    // group's internal order is unspecified; FindFirstN must scan the whole
    // group and return its largest unfiltered offset (row 1 for value 7).
    const std::array<int64_t, 4> values{7, 7, 3, 9};
    const std::array<ScalarBuildBatch<int64_t>, 1> batches{
        ScalarBuildBatch<int64_t>{values, {}}};
    const auto& backend = ScalarReaderBackends().Get<int64_t>("SortedInt64");
    auto reader = backend.Create(ScalarBuildInput<int64_t>{batches});
    ASSERT_NE(reader, nullptr);
    const auto* pk =
        dynamic_cast<const IPkLookupReader<int64_t>*>(reader.get());
    ASSERT_NE(pk, nullptr);

    const TargetBitmap unfiltered(4, false);
    const BitsetTypeView all = unfiltered.view();
    const auto [all_offsets, all_more] = pk->FindFirstN(4, all);
    EXPECT_FALSE(all_more);
    EXPECT_EQ(all_offsets, (std::vector<int64_t>{2, 1, 3}));

    // Filter one duplicate row (row 1, value 7): the surviving row 0 becomes
    // the group's latest passing offset.
    TargetBitmap filtered(4, false);
    filtered.set(1);
    const BitsetTypeView fview = filtered.view();
    const auto [foffsets, fmore] = pk->FindFirstN(4, fview);
    EXPECT_FALSE(fmore);
    EXPECT_EQ(foffsets, (std::vector<int64_t>{2, 0, 3}));

    // A limit inside the group still reports the group once and marks more.
    const auto [one, one_more] = pk->FindFirstN(1, all);
    EXPECT_EQ(one, (std::vector<int64_t>{2}));
    EXPECT_TRUE(one_more);
}

TEST(SortedIndexReaderTest, PkLookupFindFirstNVarchar) {
    // The string layout stores unique values in PK order; each posting holds
    // that value's rows. PK order: apple (rows 1,3), banana (row 0), cherry
    // (row 2). FindFirstN dedups by PK: one offset per value — the largest
    // unfiltered posting offset (review #4830548202).
    const std::array<std::string_view, 4> values{
        "banana", "apple", "cherry", "apple"};
    const std::array<ScalarBuildBatch<std::string_view>, 1> batches{
        ScalarBuildBatch<std::string_view>{values, {}}};
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarchar");
    auto reader = backend.Create(ScalarBuildInput<std::string_view>{batches});
    ASSERT_NE(reader, nullptr);
    const auto* pk =
        dynamic_cast<const IPkLookupReader<std::string_view>*>(reader.get());
    ASSERT_NE(pk, nullptr);

    const TargetBitmap unfiltered(4, false);
    const BitsetTypeView all = unfiltered.view();
    const auto [all_offsets, all_more] = pk->FindFirstN(4, all);
    EXPECT_FALSE(all_more);
    EXPECT_EQ(all_offsets, (std::vector<int64_t>{3, 0, 2}));

    const auto [two, two_more] = pk->FindFirstN(2, all);
    EXPECT_EQ(two, (std::vector<int64_t>{3, 0}));
    EXPECT_TRUE(two_more);

    // Filtering: dropping banana (row 0) leaves apple (rows 1,3) and cherry
    // (row 2); apple's latest posting is row 3.
    TargetBitmap filtered(4, false);
    filtered.set(0);
    const BitsetTypeView fview = filtered.view();
    const auto [foffsets, fmore] = pk->FindFirstN(4, fview);
    EXPECT_FALSE(fmore);
    EXPECT_EQ(foffsets, (std::vector<int64_t>{3, 2}));
}

TEST(SortedIndexReaderTest, NaNQueriesFollowIEEE754Semantics) {
    constexpr size_t kRows = 4;  // rows 0=1.0, 1=2.0, 2=3.0, 3=NULL
    const double nan = std::numeric_limits<double>::quiet_NaN();
    ScalarTestData<double> data(std::vector<double>{1.0, 2.0, 3.0, 0.0});
    data.validity.reset(3);
    const ScalarTestInput<double> input(data);

    const auto& backend = ScalarReaderBackends().Get<double>("SortedDouble");
    auto reader = backend.Create(input.View());
    ASSERT_NE(reader, nullptr);
    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<double>*>(reader.get());
    ASSERT_NE(predicate, nullptr);

    TargetBitmap empty(kRows, false);
    TargetBitmap row0(kRows, false);
    row0.set(0);
    TargetBitmap valid(kRows, true);
    valid.reset(3);
    TargetBitmap valid_except_row0(kRows, false);
    valid_except_row0.set(1);
    valid_except_row0.set(2);

    const std::array<double, 2> mixed{1.0, nan};
    const std::array<double, 2> all_nan{nan, nan};
    EXPECT_TRUE(predicate->In(mixed.size(), mixed.data()) == row0);
    EXPECT_TRUE(predicate->In(all_nan.size(), all_nan.data()) == empty);
    EXPECT_TRUE(predicate->NotIn(mixed.size(), mixed.data()) ==
                valid_except_row0);
    EXPECT_TRUE(predicate->NotIn(all_nan.size(), all_nan.data()) == valid);

    EXPECT_TRUE(predicate->Range(nan, CompareOp::Equal) == empty);
    EXPECT_TRUE(predicate->Range(nan, CompareOp::NotEqual) == valid);
    EXPECT_TRUE(predicate->Range(nan, CompareOp::LessThan) == empty);
    EXPECT_TRUE(predicate->Range(nan, CompareOp::LessEqual) == empty);
    EXPECT_TRUE(predicate->Range(nan, CompareOp::GreaterThan) == empty);
    EXPECT_TRUE(predicate->Range(nan, CompareOp::GreaterEqual) == empty);

    const auto* pk = dynamic_cast<const IPkLookupReader<double>*>(reader.get());
    ASSERT_NE(pk, nullptr);
    EXPECT_FALSE(pk->Contain(nan));
    EXPECT_TRUE(pk->Contain(1.0));

    EXPECT_TRUE(predicate->Range(1.0, true, nan, true) == empty);
    EXPECT_TRUE(predicate->Range(nan, true, 3.0, true) == empty);
    EXPECT_TRUE(predicate->Range(nan, true, nan, true) == empty);

    // Wide match (> count / 16) exercises the position-scan path with NaN
    // present in IN/NOT IN lists and equality Range queries.
    constexpr size_t kWideRows = 128;
    std::vector<double> wide_values(kWideRows, 1.0);
    TargetBitmap wide_expected_one(kWideRows, false);
    TargetBitmap wide_valid(kWideRows, true);
    TargetBitmap wide_valid_except_one(kWideRows, false);
    for (size_t i = 0; i < kWideRows; ++i) {
        if (i < 100) {
            wide_values[i] = 1.0;
            wide_expected_one.set(i);
        } else if (i < 120) {
            wide_values[i] = 2.0;
            wide_valid_except_one.set(i);
        } else {
            wide_values[i] = 0.0;
            wide_valid.reset(i);
        }
    }
    ScalarTestData<double> wide_data(wide_values);
    wide_data.validity = wide_valid.clone();
    const ScalarTestInput<double> wide_input(wide_data);
    auto wide_reader = backend.Create(wide_input.View());
    ASSERT_NE(wide_reader, nullptr);
    const auto* wide_pred =
        dynamic_cast<const IScalarPredicateReader<double>*>(wide_reader.get());
    ASSERT_NE(wide_pred, nullptr);

    TargetBitmap wide_empty(kWideRows, false);
    EXPECT_TRUE(wide_pred->In(mixed.size(), mixed.data()) == wide_expected_one);
    EXPECT_TRUE(wide_pred->In(all_nan.size(), all_nan.data()) == wide_empty);
    EXPECT_TRUE(wide_pred->NotIn(mixed.size(), mixed.data()) ==
                wide_valid_except_one);
    EXPECT_TRUE(wide_pred->NotIn(all_nan.size(), all_nan.data()) == wide_valid);
    EXPECT_TRUE(wide_pred->Range(nan, CompareOp::Equal) == wide_empty);
    EXPECT_TRUE(wide_pred->Range(nan, CompareOp::NotEqual) == wide_valid);
}

// Older numeric builders (ScalarIndexSort on 3.0, and on master before the
// scalar/sort builder) persisted reverse-offset maps that the current builder
// does not write. They left null rows at position 0. When field data
// under-reported its nulls, their offset loop also ran past the sorted
// entries and wrote positions at or past the index length over some rows,
// valid or null (issue #57291).
enum class PersistedOffsets {
    // As the current builder writes them: null rows hold -1.
    Current,
    // Null rows at position 0.
    NullsAtZero,
    // Null rows at positions inside and past the sorted entries.
    NullsAnywhere,
    // Null rows at 0, and an overrun past the sorted entries over some valid
    // and some null rows.
    Overrun,
};

std::string
PersistedOffsetsName(PersistedOffsets kind) {
    switch (kind) {
        case PersistedOffsets::Current:
            return "current";
        case PersistedOffsets::NullsAtZero:
            return "nulls_at_zero";
        case PersistedOffsets::NullsAnywhere:
            return "nulls_anywhere";
        case PersistedOffsets::Overrun:
            return "overrun";
    }
    return "unknown";
}

std::vector<int32_t>
DecodeOffsets(const std::vector<uint8_t>& bytes) {
    std::vector<int32_t> offsets(bytes.size() / sizeof(int32_t));
    std::memcpy(offsets.data(), bytes.data(), offsets.size() * sizeof(int32_t));
    return offsets;
}

// Rewrite a map from the current builder into `kind`.
std::vector<int32_t>
RewriteOffsets(const std::vector<int32_t>& current,
               const TargetBitmap& validity,
               PersistedOffsets kind) {
    const auto index_length = static_cast<int32_t>(validity.count());
    auto offsets = current;
    int32_t past_end = index_length;
    size_t valid_rows = 0;
    size_t null_rows = 0;
    for (size_t row = 0; row < offsets.size(); ++row) {
        if (validity[row]) {
            if (kind == PersistedOffsets::Overrun && valid_rows++ % 7 == 3) {
                offsets[row] = past_end++;
            }
            continue;
        }
        switch (kind) {
            case PersistedOffsets::Current:
                break;
            case PersistedOffsets::NullsAtZero:
                offsets[row] = 0;
                break;
            case PersistedOffsets::NullsAnywhere:
                offsets[row] = static_cast<int32_t>(
                    null_rows * 7 % static_cast<size_t>(index_length + 3));
                break;
            case PersistedOffsets::Overrun:
                offsets[row] = null_rows % 5 == 4 ? past_end++ : 0;
                break;
        }
        ++null_rows;
    }
    return offsets;
}

struct LegacyOffsetsData {
    std::vector<int64_t> values;
    TargetBitmap validity;
    std::vector<int64_t> pivots;
    std::vector<std::vector<int64_t>> sets;
};

// 1024 rows of 37 values, shuffled so row order differs from value order. With
// 1024 rows a position scan pays once a query matches more than 64 entries:
// single values match fewer, wide ranges and IN sets more, so queries take
// both paths. Pivot 0 is the smallest value, so ranges from it start at
// position 0; pivot -1 lies below every value.
LegacyOffsetsData
MakeLegacyOffsetsData(bool majority_null) {
    constexpr size_t kRows = 1024;
    constexpr size_t kDistinct = 37;
    LegacyOffsetsData data;
    data.validity = TargetBitmap(kRows, true);
    for (size_t row = 0; row < kRows; ++row) {
        data.values.push_back(
            static_cast<int64_t>((row * 389) % kRows % kDistinct));
        if ((row % 5 == 0) != majority_null) {
            data.validity.reset(row);
        }
    }
    for (size_t percent : {0, 1, 3, 5, 10, 30, 50, 70, 90, 97, 100}) {
        data.pivots.push_back(static_cast<int64_t>(kDistinct * percent / 100));
    }
    data.pivots.push_back(-1);
    for (size_t percent : {1, 10, 30, 50, 90, 100}) {
        const auto limit = kDistinct * percent / 100;
        for (size_t step : {1, 2, 3}) {
            data.sets.emplace_back(1, -1);
            for (size_t value = 0; value < limit; value += step) {
                data.sets.back().push_back(static_cast<int64_t>(value));
            }
        }
    }
    return data;
}

// Every predicate, null test and reverse lookup against brute force.
void
ExpectReaderMatchesBruteForce(const IIndexReaderBase& reader,
                              const LegacyOffsetsData& data) {
    const auto rows = data.values.size();
    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<int64_t>*>(&reader);
    ASSERT_NE(predicate, nullptr);
    ExpectPredicatesMatchBruteForce<int64_t>(
        *predicate, data.values, data.validity, data.pivots, data.sets);

    const auto* nulls = dynamic_cast<const INullReader*>(&reader);
    ASSERT_NE(nulls, nullptr);
    const auto null_rows = [&] {
        auto bits = data.validity.clone();
        bits.flip();
        return bits;
    }();
    EXPECT_TRUE(nulls->IsNull() == null_rows);
    EXPECT_TRUE(nulls->IsNotNull() == data.validity);

    const auto* values =
        dynamic_cast<const IScalarValueReader<int64_t>*>(&reader);
    ASSERT_NE(values, nullptr);
    std::vector<int64_t> offsets(rows);
    for (size_t row = 0; row < rows; ++row) {
        offsets[row] = static_cast<int64_t>(row);
        const auto value = values->Lookup(static_cast<int64_t>(row));
        ASSERT_EQ(value.has_value(), data.validity[row]) << row;
        if (value.has_value()) {
            ASSERT_EQ(*value, data.values[row]) << row;
        }
    }
    size_t gathered = 0;
    values->Gather(offsets.data(),
                   static_cast<int64_t>(rows),
                   [&](int64_t i, const int64_t* value, bool valid) {
                       ++gathered;
                       const auto row = static_cast<size_t>(i);
                       ASSERT_EQ(valid, data.validity[row]) << row;
                       if (valid) {
                           ASSERT_EQ(*value, data.values[row]) << row;
                       }
                   });
    EXPECT_EQ(gathered, rows);
}

// A packed artifact of `values` built by `backend`, and the reverse-offset map
// the current builder persisted in it.
struct LegacyOffsetsArtifact {
    TestArtifactData persisted;
    std::vector<int32_t> current;
};

// Remove the exact-map marker the current builder writes, so that `artifact`
// stands for one an older builder wrote.
void
RemoveExactMarker(TestArtifactData& artifact) {
    ASSERT_EQ(
        artifact.metadata.erase(std::string(sort_format::kIdxToOffsetsExact)),
        1);
}

// Unless `marked`, the artifact lacks the exact-map marker, as older builders
// wrote it, and its map is checked at load.
LegacyOffsetsArtifact
BuildLegacyOffsetsArtifact(const ReaderBackend& backend,
                           const std::vector<int64_t>& values,
                           const TargetBitmap& validity,
                           bool marked = false) {
    ScalarTestData<int64_t> input_data(values);
    input_data.validity = validity.clone();
    const ScalarTestInput<int64_t> input(input_data);
    LegacyOffsetsArtifact result{
        SerializeV3(*backend.Build(input.View(), {.row_count = values.size()})),
        {}};
    result.current = DecodeOffsets(
        result.persisted.entries.at(std::string(sort_format::kIdxToOffsets)));
    EXPECT_EQ(result.persisted.metadata.at(
                  std::string(sort_format::kIdxToOffsetsExact)),
              true);
    if (!marked) {
        RemoveExactMarker(result.persisted);
    }
    return result;
}

// Replace the persisted map of `artifact` with `offsets`.
void
PersistOffsets(LegacyOffsetsArtifact& artifact,
               const std::vector<int32_t>& offsets) {
    auto& bytes =
        artifact.persisted.entries.at(std::string(sort_format::kIdxToOffsets));
    ASSERT_EQ(bytes.size(), offsets.size() * sizeof(int32_t));
    std::memcpy(bytes.data(), offsets.data(), bytes.size());
}

// The layout maps rows from index_data and never reads the persisted map,
// so a map of any shape, with or without the exact-map marker, loads on the
// heap and through mmap, synchronously and asynchronously, and answers every
// query like the current builder's.
TEST(SortedIndexLegacyOffsetsTest, PersistedMapNeverAffectsQueries) {
    for (const auto kind : {PersistedOffsets::Current,
                            PersistedOffsets::NullsAtZero,
                            PersistedOffsets::NullsAnywhere,
                            PersistedOffsets::Overrun}) {
        for (bool majority_null : {false, true}) {
            const auto data = MakeLegacyOffsetsData(majority_null);
            const auto rows = data.values.size();
            for (bool marked : {false, true}) {
                for (const std::string name :
                     {"SortedInt64", "SortedInt64Mmap"}) {
                    SCOPED_TRACE(
                        name + ":" + PersistedOffsetsName(kind) +
                        (majority_null ? ":majority_null" : ":minority_null") +
                        (marked ? ":marked" : ":unmarked"));
                    const auto& backend =
                        ScalarReaderBackends().Get<int64_t>(name);
                    auto artifact = BuildLegacyOffsetsArtifact(
                        backend, data.values, data.validity, marked);
                    PersistOffsets(
                        artifact,
                        RewriteOffsets(artifact.current, data.validity, kind));
                    for (bool async : {false, true}) {
                        SCOPED_TRACE(async ? "async" : "sync");
                        auto reader = OpenV3(backend,
                                             artifact.persisted,
                                             {.row_count = rows},
                                             async);
                        ASSERT_NE(reader, nullptr);
                        ExpectReaderMatchesBruteForce(*reader, data);
                    }
                }
            }
        }
    }
}

}  // namespace
}  // namespace milvus::index::test
