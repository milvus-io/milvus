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
#include <functional>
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
#ifdef __linux__
#include <sys/inotify.h>
#endif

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
        auto layout = SortedStringLayout::FromHeap({"apple"}, {{0}}, 2);
        auto offsets = std::make_shared<const std::vector<int32_t>>(
            std::initializer_list<int32_t>{0, -1});
        auto validity = std::make_shared<TargetBitmap>(2, false);
        validity->set(0);
        SortedIndexStorage<std::string_view>::OpenArgs args;
        args.state.valid_bitset = std::move(validity);
        args.state.idx_to_offsets = offsets->data();
        args.state.idx_to_offsets_size = offsets->size();
        args.state.idx_to_offsets_owner = std::move(offsets);
        args.state.total_num_rows = 2;
        args.storage.layout = std::move(layout);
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
    auto layout = SortedStringLayout::FromHeap({"apple"}, {{0}}, 2);
    std::weak_ptr<const SortedStringLayout> lifetime = layout;
    auto offsets = std::make_shared<const std::vector<int32_t>>(
        std::initializer_list<int32_t>{0, -1});
    auto validity = std::make_shared<TargetBitmap>(2, false);
    validity->set(0);
    SortedIndexStorage<std::string_view>::OpenArgs args;
    args.state.valid_bitset = std::move(validity);
    args.state.idx_to_offsets = offsets->data();
    args.state.idx_to_offsets_size = offsets->size();
    args.state.idx_to_offsets_owner = std::move(offsets);
    args.state.total_num_rows = 2;
    args.storage.layout = std::move(layout);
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

std::vector<uint8_t>
OffsetTable(const std::vector<uint32_t>& offsets) {
    std::vector<uint8_t> bytes(offsets.size() * sizeof(uint32_t));
    if (!offsets.empty()) {
        std::memcpy(bytes.data(), offsets.data(), bytes.size());
    }
    return bytes;
}

TEST(SortedStringOffsetTableTest, TableWithoutWrapKeepsStoredOffsets) {
    const auto bytes = OffsetTable({0, 5, 100, 0xFFFFFFF0U});
    const auto table = SortedStringOffsetTable::Scan(bytes.data(), 4);
    EXPECT_EQ(table.WrapCount(), 0);
    EXPECT_EQ(table.Unwrap(0, 0), 0);
    EXPECT_EQ(table.Unwrap(3, 0xFFFFFFF0U), 0xFFFFFFF0ULL);
    EXPECT_EQ(SortedStringOffsetTable::Scan(nullptr, 0).WrapCount(), 0);
}

TEST(SortedStringOffsetTableTest, SingleWrapAddsHighBitsFromWrapIndex) {
    // True offsets: 0, 0xFFFFFF00, 0x100000010, 0x100000020.
    const auto bytes = OffsetTable({0, 0xFFFFFF00U, 0x10, 0x20});
    const auto table = SortedStringOffsetTable::Scan(bytes.data(), 4);
    EXPECT_EQ(table.WrapCount(), 1);
    EXPECT_EQ(table.Unwrap(1, 0xFFFFFF00U), 0xFFFFFF00ULL);
    EXPECT_EQ(table.Unwrap(2, 0x10), 0x100000010ULL);
    EXPECT_EQ(table.Unwrap(3, 0x20), 0x100000020ULL);
}

TEST(SortedStringOffsetTableTest, MultipleWrapsAccumulate) {
    // Each step is 0xC0000000 bytes, so offsets wrap at indexes 2, 3 and 4
    // (true offsets 0x180000000, 0x240000000 and 0x300000000).
    const auto bytes = OffsetTable(
        {0, 0xC0000000U, 0x80000000U, 0x40000000U, 0x00000000U, 0xC0000000U});
    const auto table = SortedStringOffsetTable::Scan(bytes.data(), 6);
    EXPECT_EQ(table.WrapCount(), 3);
    EXPECT_EQ(table.Unwrap(1, 0xC0000000U), 0xC0000000ULL);
    EXPECT_EQ(table.Unwrap(2, 0x80000000U), 0x180000000ULL);
    EXPECT_EQ(table.Unwrap(3, 0x40000000U), 0x240000000ULL);
    EXPECT_EQ(table.Unwrap(4, 0), 0x300000000ULL);
    EXPECT_EQ(table.Unwrap(5, 0xC0000000U), 0x3C0000000ULL);
}

TEST(SortedStringOffsetTableTest, WrapLandingOnExactMultipleOf4GiB) {
    // The third entry starts exactly at 2^32, so its stored offset is 0.
    const auto bytes = OffsetTable({0, 0xFFFFFFF0U, 0, 8});
    const auto table = SortedStringOffsetTable::Scan(bytes.data(), 4);
    EXPECT_EQ(table.WrapCount(), 1);
    EXPECT_EQ(table.Unwrap(2, 0), 0x100000000ULL);
    EXPECT_EQ(table.Unwrap(3, 8), 0x100000008ULL);
}

TEST(SortedStringOffsetTableTest, FirstOffsetMustBeZero) {
    const auto bytes = OffsetTable({4, 8});
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(SortedStringOffsetTable::Scan(bytes.data(), 2));
    });
}

TEST(SortedStringOffsetTableTest, AdjacentOffsetsCloserThanLengthPrefix) {
    for (const auto& offsets : std::vector<std::vector<uint32_t>>{
             {0, 3}, {0, 8, 8}, {0, 0xFFFFFFFEU, 1}}) {
        const auto bytes = OffsetTable(offsets);
        ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
            static_cast<void>(
                SortedStringOffsetTable::Scan(bytes.data(), offsets.size()));
        });
    }
}

struct SparseValue {
    size_t length;
    char first;
    char last;
};

// Writes a packed sorted-string payload to a sparse file. Only the section
// headers, the first and last byte of each value and the posting section are
// written; value bodies stay as holes. Value i is held by row i.
size_t
WriteSparsePackedStrings(int fd, const std::vector<SparseValue>& values) {
    auto write_at = [&](size_t offset, const void* data, size_t size) {
        ASSERT_EQ(::pwrite(fd, data, size, static_cast<off_t>(offset)),
                  static_cast<ssize_t>(size));
    };
    auto write_u32 = [&](size_t offset, uint32_t value) {
        write_at(offset, &value, sizeof(value));
    };
    const auto count = static_cast<uint32_t>(values.size());
    const size_t string_offsets = sizeof(uint32_t);
    const size_t string_data = string_offsets + count * sizeof(uint32_t);
    write_u32(0, count);
    size_t section = 0;
    for (size_t i = 0; i < values.size(); ++i) {
        write_u32(string_offsets + i * sizeof(uint32_t),
                  static_cast<uint32_t>(section));
        const auto at = string_data + section;
        write_u32(at, static_cast<uint32_t>(values[i].length));
        write_at(at + sizeof(uint32_t), &values[i].first, 1);
        write_at(
            at + sizeof(uint32_t) + values[i].length - 1, &values[i].last, 1);
        section += sizeof(uint32_t) + values[i].length;
    }
    const size_t posting_offsets = string_data + section;
    const size_t posting_data = posting_offsets + count * sizeof(uint32_t);
    for (uint32_t i = 0; i < count; ++i) {
        const auto entry = i * 2 * sizeof(uint32_t);
        write_u32(posting_offsets + i * sizeof(uint32_t), entry);
        write_u32(posting_data + entry, 1);
        write_u32(posting_data + entry + sizeof(uint32_t), i);
    }
    const size_t magic_at = posting_data + count * 2 * sizeof(uint32_t);
    write_at(magic_at, &sort_format::kStringMagic, sizeof(uint64_t));
    return magic_at + sizeof(uint64_t);
}

TEST(SortedIndexReaderTest, PackedStringSectionOver4GiBReadsWrappedOffsets) {
    constexpr size_t kBig = size_t{3} << 30;
    // True string offsets: 0, 5, 3G+9, 6G+13, 6G+18, 9G+22. Entries 3 and 5
    // cross 4 GiB and 8 GiB, so the stored offset table wraps twice.
    const std::vector<SparseValue> values{{1, 'a', 'a'},
                                          {kBig, 'b', 'y'},
                                          {kBig, 'c', 'y'},
                                          {1, 'd', 'd'},
                                          {kBig, 'e', 'z'},
                                          {2, 'f', 'g'}};
    constexpr size_t kRows = 7;  // Row 6 is null.
    const auto path = (std::filesystem::temp_directory_path() /
                       ("sorted-sparse-" + std::to_string(::getpid())))
                          .string();
    const int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0600);
    ASSERT_GE(fd, 0);
    size_t size = 0;
    {
        // Unlink the file even if writing fails; the owner unlinks it after a
        // successful mapping.
        bool mapped = false;
        auto cleanup = [&] {
            ::close(fd);
            if (!mapped) {
                ::unlink(path.c_str());
            }
        };
        size = WriteSparsePackedStrings(fd, values);
        if (::testing::Test::HasFatalFailure()) {
            cleanup();
            return;
        }
        ASSERT_GT(size, size_t{9} << 30);
        void* data = ::mmap(nullptr, size, PROT_READ, MAP_SHARED, fd, 0);
        if (data == MAP_FAILED) {
            cleanup();
            FAIL() << "mmap failed: " << std::strerror(errno);
        }
        mapped = true;
        cleanup();
        auto owner = std::make_shared<SortedMmapOwner>(
            static_cast<char*>(data), size, size, path);
        auto layout = SortedStringLayout::FromPackedMmap(std::move(owner));
        ASSERT_EQ(layout->UniqueCount(), values.size());
        EXPECT_EQ(layout->Value(3), "d");
        EXPECT_EQ(layout->Value(5), "fg");
        EXPECT_EQ(layout->Value(4).size(), kBig);
        EXPECT_EQ(layout->Value(4).front(), 'e');
        EXPECT_EQ(layout->Value(4).back(), 'z');
        EXPECT_EQ(layout->Posting(5).size, 1);
        EXPECT_EQ(layout->Posting(5).At(0), 5);
        for (size_t begin = 0; begin <= values.size(); ++begin) {
            size_t expected = 0;
            for (size_t end = begin; end <= values.size(); ++end) {
                EXPECT_EQ(layout->PostingRows(begin, end), expected)
                    << "[" << begin << ", " << end << ")";
                if (end < values.size()) {
                    expected += layout->Posting(end).size;
                }
            }
        }

        auto offsets = std::make_shared<const std::vector<int32_t>>(
            layout->BuildOffsets(kRows));
        EXPECT_EQ(*offsets, (std::vector<int32_t>{0, 1, 2, 3, 4, 5, -1}));
        auto validity = std::make_shared<TargetBitmap>(kRows, true);
        validity->reset(6);
        SortedIndexStorage<std::string_view>::OpenArgs args;
        args.state.valid_bitset = std::move(validity);
        args.state.idx_to_offsets = offsets->data();
        args.state.idx_to_offsets_size = offsets->size();
        args.state.idx_to_offsets_owner = std::move(offsets);
        args.state.total_num_rows = kRows;
        args.storage.layout = std::move(layout);
        auto index =
            std::make_shared<SortedIndex<std::string_view>>(std::move(args));
        auto reader = index->CreateReader(nullptr);
        const auto* predicate =
            dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                reader.get());
        const auto* pattern =
            dynamic_cast<const IPatternMatchReader*>(reader.get());
        const auto* lookup =
            dynamic_cast<const IScalarValueReader<std::string_view>*>(
                reader.get());
        const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
        ASSERT_NE(predicate, nullptr);
        ASSERT_NE(pattern, nullptr);
        ASSERT_NE(lookup, nullptr);
        ASSERT_NE(nulls, nullptr);

        auto rows = [](const TargetBitmap& bitmap) {
            std::vector<size_t> result;
            for (size_t i = 0; i < bitmap.size(); ++i) {
                if (bitmap[i]) {
                    result.push_back(i);
                }
            }
            return result;
        };
        using Rows = std::vector<size_t>;
        const std::array<std::string_view, 3> in_values{"d", "fg", "zz"};
        EXPECT_EQ(rows(predicate->In(in_values.size(), in_values.data())),
                  (Rows{3, 5}));
        const std::string_view d = "d";
        EXPECT_EQ(rows(predicate->NotIn(1, &d)), (Rows{0, 1, 2, 4, 5}));
        EXPECT_EQ(rows(predicate->Range(d, CompareOp::Equal)), (Rows{3}));
        EXPECT_EQ(rows(predicate->Range("c", CompareOp::GreaterThan)),
                  (Rows{2, 3, 4, 5}));
        EXPECT_EQ(rows(predicate->Range("b", true, "d", true)),
                  (Rows{1, 2, 3}));
        EXPECT_EQ(rows(pattern->PatternMatch("e", PatternOp::PrefixMatch)),
                  (Rows{4}));
        EXPECT_EQ(rows(pattern->PatternMatch("f", PatternOp::PrefixMatch)),
                  (Rows{5}));
        EXPECT_EQ(rows(pattern->PatternMatch("z", PatternOp::PostfixMatch)),
                  (Rows{4}));
        EXPECT_EQ(rows(pattern->PatternMatch("g", PatternOp::PostfixMatch)),
                  (Rows{5}));
        EXPECT_EQ(lookup->Lookup(3), std::optional<std::string>("d"));
        EXPECT_EQ(lookup->Lookup(5), std::optional<std::string>("fg"));
        EXPECT_EQ(lookup->Lookup(6), std::nullopt);
        EXPECT_EQ(rows(nulls->IsNull()), (Rows{6}));
    }
    EXPECT_FALSE(std::filesystem::exists(path));
}

// Forwards every call to another layout. String queries cannot resolve it to
// a layout type the reader knows, so they read it through the virtual
// interface.
class ForwardingStringLayout final : public SortedStringLayout {
 public:
    explicit ForwardingStringLayout(
        std::shared_ptr<const SortedStringLayout> inner)
        : inner_(std::move(inner)) {
    }

    size_t
    UniqueCount() const override {
        return inner_->UniqueCount();
    }

    std::string_view
    Value(size_t index) const override {
        return inner_->Value(index);
    }

    SortedStringPostingView
    Posting(size_t index) const override {
        return inner_->Posting(index);
    }

    int64_t
    MemoryUsage() const override {
        return inner_->MemoryUsage();
    }

    int64_t
    FileUsage() const override {
        return inner_->FileUsage();
    }

 private:
    std::shared_ptr<const SortedStringLayout> inner_;
};

// Without the row -> position map every query writes posting rows.
IIndexReaderBasePtr
OpenStringReader(std::shared_ptr<const SortedStringLayout> layout,
                 const TargetBitmap& validity,
                 bool positions) {
    SortedIndexStorage<std::string_view>::OpenArgs args;
    args.state.valid_bitset = std::make_shared<TargetBitmap>(validity.clone());
    args.state.total_num_rows = validity.size();
    args.state.value_lookup = positions;
    if (positions) {
        auto offsets = std::make_shared<const std::vector<int32_t>>(
            layout->BuildOffsets(validity.size()));
        args.state.idx_to_offsets = offsets->data();
        args.state.idx_to_offsets_size = offsets->size();
        args.state.idx_to_offsets_owner = std::move(offsets);
    }
    args.storage.layout = std::move(layout);
    return std::make_shared<SortedIndex<std::string_view>>(std::move(args))
        ->CreateReader(nullptr);
}

// String queries run on the concrete layout. Check every query on the packed
// layout that loading creates, the heap layout that building creates and a
// layout of another type, with and without the row -> position map.
TEST(SortedIndexReaderTest, StringQueriesAgreeAcrossLayouts) {
    constexpr size_t kRows = 256;
    std::vector<std::string> values;
    for (size_t row = 0; row < kRows; ++row) {
        values.push_back(fmt::format("k{:02}", row * 7 % 12 * 3));
    }
    ScalarTestData<std::string_view> data(values);
    for (size_t row = 9; row < kRows; row += 10) {
        data.validity.reset(row);
    }
    std::map<std::string, SortedStringPostingList> postings;
    for (size_t row = 0; row < kRows; ++row) {
        if (data.validity[row]) {
            postings[values[row]].push_back(static_cast<uint32_t>(row));
        }
    }
    std::vector<std::string> heap_values;
    std::vector<SortedStringPostingList> heap_postings;
    for (const auto& [value, rows] : postings) {
        heap_values.push_back(value);
        heap_postings.push_back(rows);
    }
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarchar");
    const ScalarTestInput<std::string_view> input(data);
    const auto persisted = SerializeV3(*backend.Build(input.View()));
    const auto packed = SortedStringLayout::FromPackedHeap(
        persisted.entries.at(std::string(sort_format::kIndexData)));
    const std::pair<const char*, std::shared_ptr<const SortedStringLayout>>
        layouts[] = {
            {"packed", packed},
            {"heap",
             SortedStringLayout::FromHeap(
                 std::move(heap_values), std::move(heap_postings), kRows)},
            {"other", std::make_shared<ForwardingStringLayout>(packed)}};

    for (const auto& [name, layout] : layouts) {
        for (bool positions : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << name << (positions ? ":positions" : ""));
            auto reader = OpenStringReader(layout, data.validity, positions);
            const auto* predicate =
                dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                    reader.get());
            const auto* pattern =
                dynamic_cast<const IPatternMatchReader*>(reader.get());
            const auto* pk =
                dynamic_cast<const IPkLookupReader<std::string_view>*>(
                    reader.get());
            ASSERT_NE(predicate, nullptr);
            ASSERT_NE(pattern, nullptr);
            ASSERT_NE(pk, nullptr);
            const auto expect = [&](const TargetBitmap& actual, auto hit) {
                ASSERT_EQ(actual.size(), kRows);
                for (size_t row = 0; row < kRows; ++row) {
                    ASSERT_EQ(actual[row],
                              data.validity[row] &&
                                  hit(std::string_view(values[row])))
                        << row;
                }
            };

            const std::vector<std::string_view> set{
                "k33", "k03", "missing", "k15"};
            const auto in_set = [&](std::string_view value) {
                return std::find(set.begin(), set.end(), value) != set.end();
            };
            expect(predicate->In(set.size(), set.data()), in_set);
            expect(predicate->NotIn(set.size(), set.data()),
                   [&](std::string_view value) { return !in_set(value); });
            for (const std::string_view pivot : {"a", "k00", "k15", "k33"}) {
                SCOPED_TRACE(pivot);
                expect(predicate->Range(pivot, CompareOp::Equal),
                       [&](std::string_view value) { return value == pivot; });
                expect(predicate->Range(pivot, CompareOp::NotEqual),
                       [&](std::string_view value) { return value != pivot; });
                expect(predicate->Range(pivot, CompareOp::LessThan),
                       [&](std::string_view value) { return value < pivot; });
                expect(predicate->Range(pivot, CompareOp::LessEqual),
                       [&](std::string_view value) { return value <= pivot; });
                expect(predicate->Range(pivot, CompareOp::GreaterThan),
                       [&](std::string_view value) { return value > pivot; });
                expect(predicate->Range(pivot, CompareOp::GreaterEqual),
                       [&](std::string_view value) { return value >= pivot; });
            }
            expect(predicate->Range("k03", true, "k21", false),
                   [](std::string_view value) {
                       return "k03" <= value && value < "k21";
                   });
            expect(pattern->PatternMatch("k1", PatternOp::PrefixMatch),
                   [](std::string_view value) {
                       return value.substr(0, 2) == "k1";
                   });
            expect(pattern->PatternMatch("k%5", PatternOp::Match),
                   [](std::string_view value) { return value.back() == '5'; });
            expect(pattern->PatternMatch("[12]", PatternOp::RegexMatch),
                   [](std::string_view value) {
                       return value.find_first_of("12") !=
                              std::string_view::npos;
                   });
            expect(pattern->PatternMatch("3", PatternOp::PostfixMatch),
                   [](std::string_view value) { return value.back() == '3'; });
            expect(pattern->PatternMatch("0", PatternOp::InnerMatch),
                   [](std::string_view value) {
                       return value.find('0') != std::string_view::npos;
                   });
            ExpectSegcoreError(ErrorCode::OpTypeInvalid, [&] {
                static_cast<void>(
                    pattern->PatternMatch("k1", static_cast<PatternOp>(-1)));
            });
            EXPECT_TRUE(pk->Contain("k15"));
            EXPECT_FALSE(pk->Contain("k16"));

            // One offset per value in value order: the largest row of the
            // value that the bitset does not filter out.
            TargetBitmap filtered(kRows, false);
            std::map<std::string_view, int64_t> latest;
            for (size_t row = 0; row < kRows; ++row) {
                if (row % 3 == 0) {
                    filtered.set(row);
                } else if (data.validity[row]) {
                    latest[values[row]] = static_cast<int64_t>(row);
                }
            }
            std::vector<int64_t> expected;
            for (const auto& [value, row] : latest) {
                expected.push_back(row);
            }
            ASSERT_GT(expected.size(), 5);
            expected.resize(5);
            const auto [offsets, more] = pk->FindFirstN(5, filtered.view());
            EXPECT_EQ(offsets, expected);
            EXPECT_TRUE(more);

            // Rows past the end of the bitset are skipped.
            const TargetBitmap head(kRows / 2, false);
            std::map<std::string_view, int64_t> head_latest;
            for (size_t row = 0; row < head.size(); ++row) {
                if (data.validity[row]) {
                    head_latest[values[row]] = static_cast<int64_t>(row);
                }
            }
            std::vector<int64_t> head_expected;
            for (const auto& [value, row] : head_latest) {
                head_expected.push_back(row);
            }
            const auto [head_offsets, head_more] =
                pk->FindFirstN(-1, head.view());
            EXPECT_EQ(head_offsets, head_expected);
            EXPECT_FALSE(head_more);
        }
    }
}

// Partial loading calls these methods once per pinned dictionary block, with
// a result that covers every row of the segment. Each call may change only the
// rows of the postings it addresses. Check them on the packed layout that
// loading creates, the heap layout and a layout of another type.
TEST(SortedIndexReaderTest, StringBlockOperationsAgreeAcrossLayouts) {
    constexpr size_t kRows = 300;
    constexpr size_t kValues = 20;
    constexpr size_t kPeriod = 23;
    // Value i holds the rows r with r % kPeriod == i. The other rows are null.
    std::vector<std::string> sorted;
    for (size_t i = 0; i < kValues; ++i) {
        sorted.push_back(fmt::format("b{:02}", i * 5));
    }
    std::vector<std::string> values;
    std::vector<SortedStringPostingList> postings(kValues);
    for (size_t row = 0; row < kRows; ++row) {
        const auto i = row % kPeriod;
        values.push_back(i < kValues ? sorted[i] : std::string("null"));
        if (i < kValues) {
            postings[i].push_back(static_cast<uint32_t>(row));
        }
    }
    ScalarTestData<std::string_view> data(values);
    for (size_t row = 0; row < kRows; ++row) {
        if (row % kPeriod >= kValues) {
            data.validity.reset(row);
        }
    }
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarchar");
    const ScalarTestInput<std::string_view> input(data);
    const auto persisted = SerializeV3(*backend.Build(input.View()));
    const auto packed = SortedStringLayout::FromPackedHeap(
        persisted.entries.at(std::string(sort_format::kIndexData)));
    ASSERT_EQ(packed->UniqueCount(), kValues);
    const std::pair<const char*, std::shared_ptr<const SortedStringLayout>>
        layouts[] = {
            {"packed", packed},
            {"heap", SortedStringLayout::FromHeap(sorted, postings, kRows)},
            {"other", std::make_shared<ForwardingStringLayout>(packed)}};

    // Rows holding a value whose ordinal satisfies `hit`.
    const auto rows_of = [&](auto hit) {
        TargetBitmap rows(kRows, false);
        for (size_t i = 0; i < kValues; ++i) {
            if (hit(i)) {
                for (size_t j = 0; j < postings[i].size(); ++j) {
                    rows.set(postings[i][j]);
                }
            }
        }
        return rows;
    };
    // Every call starts from rows that no posting decides alone.
    TargetBitmap initial(kRows, false);
    for (size_t row = 0; row < kRows; row += 7) {
        initial.set(row);
    }
    const auto expect_marked =
        [&](const TargetBitmap& actual, const TargetBitmap& rows, bool set) {
            ASSERT_EQ(actual.size(), kRows);
            for (size_t row = 0; row < kRows; ++row) {
                const bool expected = set ? initial[row] || rows[row]
                                          : initial[row] && !rows[row];
                ASSERT_EQ(actual[row], expected) << row;
            }
        };

    struct PatternCase {
        std::string_view pattern;
        PatternOp op;
        bool (*hit)(std::string_view);
    };
    const PatternCase patterns[] = {
        {"b1",
         PatternOp::PrefixMatch,
         [](std::string_view v) { return v.substr(0, 2) == "b1"; }},
        {"", PatternOp::PrefixMatch, [](std::string_view) { return true; }},
        {"c", PatternOp::PrefixMatch, [](std::string_view) { return false; }},
        {"b%5",
         PatternOp::Match,
         [](std::string_view v) { return v.back() == '5'; }},
        {"b_0",
         PatternOp::Match,
         [](std::string_view v) { return v[2] == '0'; }},
        {"[13]5",
         PatternOp::RegexMatch,
         [](std::string_view v) { return v == "b15" || v == "b35"; }},
        {"5",
         PatternOp::PostfixMatch,
         [](std::string_view v) { return v.back() == '5'; }},
        {"9",
         PatternOp::InnerMatch,
         [](std::string_view v) {
             return v.find('9') != std::string_view::npos;
         }},
    };

    for (const auto& [name, layout] : layouts) {
        SCOPED_TRACE(name);
        const sorted_reader_detail::SortedStorageView<std::string_view> view(
            sorted_reader_detail::SortedStorageView<std::string_view>::OpenArgs{
                layout});

        for (const auto& c : patterns) {
            SCOPED_TRACE(c.pattern);
            auto result = initial.clone();
            view.MarkPattern(result, c.pattern, c.op);
            expect_marked(result,
                          rows_of([&](size_t i) { return c.hit(sorted[i]); }),
                          true);
        }
        ExpectSegcoreError(ErrorCode::OpTypeInvalid, [&] {
            auto result = initial.clone();
            view.MarkPattern(result, "b1", static_cast<PatternOp>(-1));
        });

        // Duplicate and missing keys; ordinals 0, 9 and 19 match.
        const std::vector<std::string_view> keys{
            "b45", "b00", "missing", "b45", "b95", ""};
        const auto key_rows =
            rows_of([](size_t i) { return i == 0 || i == 9 || i == 19; });
        for (bool match : {true, false}) {
            SCOPED_TRACE(match);
            auto result = initial.clone();
            view.MarkMembership(result, keys.size(), keys.data(), match);
            expect_marked(result, key_rows, match);
        }

        const std::pair<size_t, size_t> ranges[] = {
            {0, kValues}, {0, 1}, {kValues - 1, kValues}, {5, 12}, {7, 7}};
        for (const auto& range : ranges) {
            for (bool set : {true, false}) {
                SCOPED_TRACE(::testing::Message()
                             << range.first << "," << range.second << set);
                auto result = initial.clone();
                view.MarkRange(result, range.first, range.second, set);
                expect_marked(result,
                              rows_of([&](size_t i) {
                                  return range.first <= i && i < range.second;
                              }),
                              set);
            }
        }

        for (const std::string_view key :
             {"", "a", "b00", "b02", "b45", "b95", "b96", "c"}) {
            SCOPED_TRACE(key);
            const auto lower = static_cast<size_t>(
                std::lower_bound(sorted.begin(), sorted.end(), key) -
                sorted.begin());
            const auto upper = static_cast<size_t>(
                std::upper_bound(sorted.begin(), sorted.end(), key) -
                sorted.begin());
            EXPECT_EQ(view.Bound(key, false), lower);
            EXPECT_EQ(view.Bound(key, true), upper);
            EXPECT_EQ(view.Contain(key), lower != upper);
        }

        // Row 299 belongs to ordinal 0 and is past a result of 299 rows.
        // Every write path rejects it; postings within the result still
        // write.
        static_assert((kRows - 1) % kPeriod == 0);
        const std::string_view first = sorted.front();
        ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
            TargetBitmap result(kRows - 1, false);
            view.MarkRange(result, 0, 1, true);
        });
        ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
            TargetBitmap result(kRows - 1, true);
            view.MarkMembership(result, 1, &first, false);
        });
        ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
            TargetBitmap result(kRows - 1, false);
            view.MarkPattern(result, first, PatternOp::PrefixMatch);
        });
        TargetBitmap short_result(kRows - 1, false);
        view.MarkRange(short_result, 1, kValues, true);
        EXPECT_EQ(short_result.count(),
                  rows_of([](size_t i) { return i != 0; }).count());

        // An earlier block already emitted one offset. Each value appends the
        // largest row that the mask passes, until `cap` offsets.
        TargetBitmap filtered(kRows, false);
        for (size_t row = 0; row < kRows; row += 3) {
            filtered.set(row);
        }
        for (size_t mask_size : {kRows, size_t{150}}) {
            std::vector<int64_t> latest;
            for (size_t i = 0; i < kValues; ++i) {
                int64_t row = -1;
                for (size_t j = 0; j < postings[i].size(); ++j) {
                    const auto candidate = postings[i][j];
                    if (candidate < mask_size && !filtered[candidate]) {
                        row = std::max<int64_t>(row, candidate);
                    }
                }
                if (row >= 0) {
                    latest.push_back(row);
                }
            }
            ASSERT_GT(latest.size(), 5);
            for (size_t cap : {size_t{1},
                               size_t{2},
                               size_t{6},
                               latest.size(),
                               latest.size() + 1,
                               latest.size() + 2,
                               SIZE_MAX}) {
                SCOPED_TRACE(::testing::Message() << mask_size << "/" << cap);
                std::vector<int64_t> rows{7};
                std::optional<std::string> tail;
                const bool more = view.AppendPkOffsets(
                    filtered.view(0, mask_size), cap, rows, tail);
                const auto taken = std::min(cap - 1, latest.size());
                std::vector<int64_t> expected{7};
                expected.insert(
                    expected.end(), latest.begin(), latest.begin() + taken);
                EXPECT_EQ(rows, expected);
                EXPECT_EQ(more, taken < latest.size());
            }
        }
    }
}

// VisitMatches, which the blocked reader calls per key block with the keys
// between the block's first and last value, and MarkMembership, which it calls
// per key block when a row can hold several values, against brute force on
// the packed layout that loading creates, the heap layout and a layout of
// another type; then IN and NOT IN of the loaded index, in memory and in a
// mapped file, with each list and its reverse. The lists lie on both sides of
// the thresholds of the lockstep string search, two values and four
// dictionary values per value, which only the packed layout applies; the
// results do not show which search ran.
TEST(SortedIndexReaderTest, StringVisitMatchesAgreeAcrossLayouts) {
    constexpr size_t kValues = 600;
    // Short values, and values after a prefix longer than the inline
    // comparison.
    std::vector<std::string> sorted;
    for (size_t i = 0; i < kValues; ++i) {
        sorted.push_back(i % 3 ? fmt::format("v{:04}", i)
                               : std::string(20, 'p') + std::to_string(i));
    }
    std::sort(sorted.begin(), sorted.end());
    std::vector<SortedStringPostingList> postings(kValues);
    std::vector<std::string> values(kValues);
    for (size_t i = 0; i < kValues; ++i) {
        // Value i holds row (7 * i) % kValues.
        const size_t row = 7 * i % kValues;
        values[row] = sorted[i];
        postings[i].push_back(static_cast<uint32_t>(row));
    }
    ScalarTestData<std::string_view> data(values);
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarchar");
    const auto& mmap_backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarcharMmap");
    const ScalarTestInput<std::string_view> input(data);
    const auto persisted = SerializeV3(*backend.Build(input.View()));
    const auto packed = SortedStringLayout::FromPackedHeap(
        persisted.entries.at(std::string(sort_format::kIndexData)));
    ASSERT_EQ(packed->UniqueCount(), kValues);
    const std::pair<const char*, std::shared_ptr<const SortedStringLayout>>
        layouts[] = {
            {"packed", packed},
            {"heap", SortedStringLayout::FromHeap(sorted, postings, kValues)},
            {"other", std::make_shared<ForwardingStringLayout>(packed)}};

    // Ordinals of the sorted values; absent(i) lies between values i and
    // i + 1.
    const auto absent = [&](size_t i) { return sorted[i] + '\x01'; };
    const auto ordinals =
        [](std::initializer_list<std::pair<size_t, size_t>> ranges,
           size_t step = 1) {
            std::vector<size_t> picked;
            for (const auto& [first, end] : ranges) {
                for (size_t i = first; i < end; i += step) {
                    picked.push_back(i);
                }
            }
            return picked;
        };
    std::vector<std::pair<std::string, std::vector<std::string>>> lists;
    const auto add = [&](std::string name,
                         const std::vector<size_t>& present,
                         const std::vector<size_t>& missing = {}) {
        std::vector<std::string> list;
        for (const auto i : present) {
            list.push_back(sorted[i]);
        }
        for (const auto i : missing) {
            list.push_back(absent(i));
        }
        std::sort(list.begin(), list.end());
        lists.emplace_back(std::move(name), std::move(list));
    };
    add("every value", ordinals({{0, kValues}}));
    add("first", {0});
    add("last", {kValues - 1});
    add("first and last", {0, kValues - 1});
    // kLockstepMinStringQueries, written out.
    const size_t threshold = 2;
    for (size_t count = 1; count <= threshold + 2; ++count) {
        add("near the start " + std::to_string(count),
            ordinals({{1, 1 + 3 * count}}, 3));
        add("spread " + std::to_string(count),
            ordinals({{5, kValues}}, kValues / count));
        add("absent " + std::to_string(count), {}, ordinals({{2, 2 + count}}));
    }
    // Four dictionary values per key, kLockstepMinValuesPerQuery written out,
    // and one key more.
    const size_t dense = kValues / 4;
    add("density boundary", ordinals({{1, 1 + 4 * dense}}, 4));
    add("dense", ordinals({{1, 2 + 3 * dense}}, 3));
    add("every other value", ordinals({{0, kValues}}, 2));
    add("mostly absent",
        ordinals({{3, kValues}}, 97),
        ordinals({{0, kValues - 1}}, 5));
    TargetBitmap initial(kValues, false);
    for (size_t row = 0; row < kValues; row += 7) {
        initial.set(row);
    }

    for (const auto& [name, layout] : layouts) {
        SCOPED_TRACE(name);
        const sorted_reader_detail::SortedStorageView<std::string_view> view(
            sorted_reader_detail::SortedStorageView<std::string_view>::OpenArgs{
                layout});
        for (const auto& [list_name, list] : lists) {
            SCOPED_TRACE(list_name);
            ASSERT_TRUE(std::adjacent_find(
                            list.begin(), list.end(), std::greater_equal<>()) ==
                        list.end());
            ASSERT_FALSE(list.empty());
            ASSERT_GE(list.front(), sorted.front());
            ASSERT_LE(list.back(), sorted.back());
            const std::vector<std::string_view> keys(list.begin(), list.end());
            std::vector<size_t> visited;
            view.VisitMatches(keys, [&](size_t first, size_t end) {
                EXPECT_EQ(end, first + 1);
                visited.push_back(first);
            });
            std::vector<size_t> expected;
            for (size_t i = 0; i < kValues; ++i) {
                if (std::binary_search(list.begin(), list.end(), sorted[i])) {
                    expected.push_back(i);
                }
            }
            EXPECT_EQ(visited, expected);
            for (bool match : {true, false}) {
                SCOPED_TRACE(::testing::Message() << "mark=" << match);
                auto result = initial.clone();
                view.MarkMembership(result, keys.size(), keys.data(), match);
                for (size_t row = 0; row < kValues; ++row) {
                    const bool hit = std::binary_search(
                        list.begin(), list.end(), values[row]);
                    ASSERT_EQ(
                        result[row],
                        match ? initial[row] || hit : initial[row] && !hit)
                        << row;
                }
            }
        }
    }
    const std::pair<const char*, IIndexReaderBasePtr> readers[] = {
        {"loaded", OpenV3(backend, persisted, {.row_count = kValues})},
        {"loaded_mmap",
         OpenV3(mmap_backend,
                SerializeV3(*mmap_backend.Build(input.View())),
                {.row_count = kValues})}};
    for (const auto& [name, reader] : readers) {
        SCOPED_TRACE(name);
        ASSERT_NE(reader, nullptr);
        const auto* predicate =
            dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                reader.get());
        ASSERT_NE(predicate, nullptr);
        for (const auto& [list_name, list] : lists) {
            SCOPED_TRACE(list_name);
            std::vector<std::string_view> keys(list.begin(), list.end());
            for (const bool reversed : {false, true}) {
                SCOPED_TRACE(::testing::Message() << "reversed=" << reversed);
                if (reversed) {
                    std::reverse(keys.begin(), keys.end());
                }
                const auto in = predicate->In(keys.size(), keys.data());
                const auto not_in = predicate->NotIn(keys.size(), keys.data());
                ASSERT_EQ(in.size(), kValues);
                ASSERT_EQ(not_in.size(), kValues);
                for (size_t row = 0; row < kValues; ++row) {
                    const bool hit = std::binary_search(
                        list.begin(), list.end(), values[row]);
                    ASSERT_EQ(in[row], hit) << row;
                    ASSERT_EQ(not_in[row], !hit) << row;
                }
            }
        }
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

void
ExpectPublishedOffsets(const SortedIndexStorage<int64_t>& storage,
                       const std::vector<int32_t>& expected) {
    ASSERT_EQ(storage.state.idx_to_offsets_size, expected.size());
    ASSERT_NE(storage.state.idx_to_offsets, nullptr);
    const auto differ = std::mismatch(
        expected.begin(), expected.end(), storage.state.idx_to_offsets);
    EXPECT_EQ(static_cast<size_t>(differ.first - expected.begin()),
              expected.size())
        << "first row whose published position differs";
}

size_t
CountDirectoryEntries(const std::string& path) {
    return static_cast<size_t>(
        std::distance(std::filesystem::directory_iterator(path),
                      std::filesystem::directory_iterator{}));
}

#ifdef __linux__
size_t
CountMappingsUnder(const std::string& path) {
    std::ifstream maps("/proc/self/maps");
    std::string line;
    size_t count = 0;
    while (std::getline(maps, line)) {
        count += line.find(path) != std::string::npos ? 1 : 0;
    }
    return count;
}

// The opens and closes of one file, in order, read through inotify. A close
// arrives once the last descriptor or mapping of an open goes away, as
// "close_write" if that open allowed writing and "close_nowrite" otherwise.
class FileAccessLog {
 public:
    explicit FileAccessLog(const std::string& path)
        : fd_(::inotify_init1(IN_NONBLOCK | IN_CLOEXEC)) {
        EXPECT_GE(fd_, 0) << std::strerror(errno);
        EXPECT_GE(
            ::inotify_add_watch(
                fd_, path.c_str(), IN_OPEN | IN_CLOSE_WRITE | IN_CLOSE_NOWRITE),
            0)
            << std::strerror(errno);
    }

    ~FileAccessLog() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }

    FileAccessLog(const FileAccessLog&) = delete;
    FileAccessLog&
    operator=(const FileAccessLog&) = delete;

    std::vector<std::string>
    Events() const {
        std::vector<std::string> events;
        alignas(inotify_event) char buffer[4096];
        ssize_t bytes = 0;
        while ((bytes = ::read(fd_, buffer, sizeof(buffer))) > 0) {
            for (ssize_t at = 0; at < bytes;) {
                const auto* event =
                    reinterpret_cast<const inotify_event*>(buffer + at);
                if (event->mask & IN_OPEN) {
                    events.emplace_back("open");
                }
                if (event->mask & IN_CLOSE_WRITE) {
                    events.emplace_back("close_write");
                }
                if (event->mask & IN_CLOSE_NOWRITE) {
                    events.emplace_back("close_nowrite");
                }
                at += static_cast<ssize_t>(sizeof(inotify_event) + event->len);
            }
        }
        return events;
    }

 private:
    int fd_;
};

// A packed finish callback is a plain function pointer, so the log it starts
// reaches the test through this slot.
std::optional<FileAccessLog>&
OffsetsAccessLog() {
    static std::optional<FileAccessLog> log;
    return log;
}
#endif

// The sorted int64 finisher. On Linux it first starts logging accesses to the
// staged reverse-offset file when the plan maps one, so the log covers every
// open of that file after its payload is written.
folly::coro::Task<std::unique_ptr<SortedIndexStorage<int64_t>>>
FinishLoggingOffsetsAccess(IndexLoadPlan& plan,
                           const storage::LoadOptions& options,
                           bool use_async) {
#ifdef __linux__
    OffsetsAccessLog().reset();
    for (const auto& entry : plan.entries) {
        const auto* file = std::get_if<storage::FileEntryTarget>(&entry.target);
        if (file != nullptr && entry.name == sort_format::kIdxToOffsets) {
            OffsetsAccessLog().emplace(file->staging->path);
        }
    }
#endif
    const auto finish =
        LoaderTestAccess::StorageFinisher<SortedIndexLoader, int64_t>();
    co_return co_await finish(plan, options, use_async);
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

// Load an artifact without the exact-map marker whose persisted map has
// `kind`'s shape on the heap and through mmap, synchronously and
// asynchronously, and check what the loader publishes and every query.
void
ExpectPersistedOffsetsLoad(PersistedOffsets kind, bool majority_null) {
    const auto data = MakeLegacyOffsetsData(majority_null);
    const auto rows = data.values.size();
    for (const std::string name : {"SortedInt64", "SortedInt64Mmap"}) {
        SCOPED_TRACE(name + ":" + PersistedOffsetsName(kind) +
                     (majority_null ? ":majority_null" : ":minority_null"));
        const auto& backend = ScalarReaderBackends().Get<int64_t>(name);
        auto artifact =
            BuildLegacyOffsetsArtifact(backend, data.values, data.validity);
        const auto& persisted = artifact.persisted;
        const auto& current = artifact.current;
        const auto written = RewriteOffsets(current, data.validity, kind);
        PersistOffsets(artifact, written);

        // A map with a misplaced valid row is rebuilt; the rebuilt map is the
        // current builder's. In a heap map whose only difference is where
        // null rows point, those rows are reset to -1, which also gives the
        // current builder's map. A mapped one is kept as persisted and
        // flagged, and the reader masks its position scans with validity.
        const bool rebuilt = kind == PersistedOffsets::Overrun;
        const bool masked = backend.MmapRequested() &&
                            (kind == PersistedOffsets::NullsAtZero ||
                             kind == PersistedOffsets::NullsAnywhere);
        auto staging = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "sorted-legacy-offsets-XXXXXX",
            "sorted legacy offsets test");
        auto storage =
            OpenV3StorageWith<SortedIndexLoader>(backend,
                                                 persisted,
                                                 {.row_count = rows},
                                                 staging->Path(),
                                                 &FinishLoggingOffsetsAccess);
#ifdef __linux__
        ASSERT_EQ(OffsetsAccessLog().has_value(), backend.MmapRequested());
#endif
        EXPECT_EQ(storage->state.nulls_hold_positions, masked);
        EXPECT_TRUE(storage->state.valid_bitset->clone() == data.validity);
        ExpectPublishedOffsets(
            *storage, rebuilt || !backend.MmapRequested() ? current : written);
        const auto map_bytes = rows * sizeof(int32_t);
        if (backend.MmapRequested()) {
            // A rebuilt map stays in its file; nothing else is left behind.
            EXPECT_EQ(storage->state.idx_to_offsets_file_bytes, map_bytes);
            EXPECT_EQ(storage->state.idx_to_offsets_heap_bytes, 0);
            EXPECT_EQ(CountDirectoryEntries(staging->Path()), 2);
#ifdef __linux__
            EXPECT_EQ(CountMappingsUnder(staging->Path()), 2);
#endif
        } else {
            EXPECT_EQ(storage->state.idx_to_offsets_heap_bytes, map_bytes);
            EXPECT_EQ(storage->state.idx_to_offsets_file_bytes, 0);
        }
        auto index = std::make_shared<SortedIndex<int64_t>>(std::move(storage));
        auto reader = index->CreateReader(nullptr);
        ASSERT_NE(reader, nullptr);
        ExpectReaderMatchesBruteForce(*reader, data);
        reader.reset();
        index.reset();
        if (backend.MmapRequested()) {
            EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
#ifdef __linux__
            EXPECT_EQ(CountMappingsUnder(staging->Path()), 0);
            // Once written, a map that needs no rebuild is opened only by
            // its published read-only mapping, which the check reads. A
            // rebuilt map is opened for writing once, after its checked
            // mapping is removed and before its published one is created.
            const std::vector<std::string> expected =
                rebuilt ? std::vector<std::string>{"open",
                                                   "close_nowrite",
                                                   "open",
                                                   "close_write",
                                                   "open",
                                                   "close_nowrite"}
                        : std::vector<std::string>{"open", "close_nowrite"};
            EXPECT_EQ(OffsetsAccessLog()->Events(), expected);
            OffsetsAccessLog().reset();
#endif
        }

        SCOPED_TRACE("async");
        auto async_reader =
            OpenV3(backend, persisted, {.row_count = rows}, true);
        ASSERT_NE(async_reader, nullptr);
        ExpectReaderMatchesBruteForce(*async_reader, data);
    }
}

// The current builder wrote this map before it marked its maps exact. Such a
// map is checked like any unmarked one, passes, and is published unchanged
// and unflagged. CancelledCheckFailsLoad shows that the check runs.
TEST(SortedIndexLegacyOffsetsTest, UnmarkedCurrentBuilderMapIsKeptUnmasked) {
    for (bool majority_null : {false, true}) {
        ExpectPersistedOffsetsLoad(PersistedOffsets::Current, majority_null);
    }
}

// Null rows that hold positions are reset to -1 in a heap map, and kept and
// masked in a mapped one.
TEST(SortedIndexLegacyOffsetsTest, NullRowsAtZeroAreResetOrMasked) {
    for (bool majority_null : {false, true}) {
        ExpectPersistedOffsetsLoad(PersistedOffsets::NullsAtZero,
                                   majority_null);
    }
}

TEST(SortedIndexLegacyOffsetsTest, NullRowsAtAnyPositionAreResetOrMasked) {
    for (bool majority_null : {false, true}) {
        ExpectPersistedOffsetsLoad(PersistedOffsets::NullsAnywhere,
                                   majority_null);
    }
}

TEST(SortedIndexLegacyOffsetsTest, OverrunMapIsRebuilt) {
    for (bool majority_null : {false, true}) {
        ExpectPersistedOffsetsLoad(PersistedOffsets::Overrun, majority_null);
    }
}

// Older builders misplace positions only when a null row exists, so a map
// without null rows is published without being read, even without the
// exact-map marker. No builder writes the map below, a valid row past the
// sorted entries; it is published as persisted, which shows the loader did
// not read it.
TEST(SortedIndexLegacyOffsetsTest, AllValidMapIsPublishedUnread) {
    constexpr size_t kRows = 100;
    std::vector<int64_t> values;
    for (size_t row = 0; row < kRows; ++row) {
        values.push_back(static_cast<int64_t>(row * 7 % kRows));
    }
    for (const std::string name : {"SortedInt64", "SortedInt64Mmap"}) {
        SCOPED_TRACE(name);
        const auto& backend = ScalarReaderBackends().Get<int64_t>(name);
        ScalarTestData<int64_t> data(values);
        const ScalarTestInput<int64_t> input(data);
        auto persisted =
            SerializeV3(*backend.Build(input.View(), {.row_count = kRows}));
        RemoveExactMarker(persisted);
        auto& bytes =
            persisted.entries.at(std::string(sort_format::kIdxToOffsets));
        auto offsets = DecodeOffsets(bytes);
        offsets[5] = static_cast<int32_t>(kRows) + 1;
        std::memcpy(bytes.data(), offsets.data(), bytes.size());
        auto storage =
            OpenV3StorageWith<SortedIndexLoader>(backend,
                                                 persisted,
                                                 {.row_count = kRows},
                                                 {},
                                                 &FinishLoggingOffsetsAccess);
        EXPECT_FALSE(storage->state.nulls_hold_positions);
        EXPECT_TRUE(storage->state.valid_bitset->all());
        ExpectPublishedOffsets(*storage, offsets);
        storage.reset();
#ifdef __linux__
        ASSERT_EQ(OffsetsAccessLog().has_value(), backend.MmapRequested());
        if (backend.MmapRequested()) {
            const std::vector<std::string> expected{"open", "close_nowrite"};
            EXPECT_EQ(OffsetsAccessLog()->Events(), expected);
            OffsetsAccessLog().reset();
        }
#endif
    }
}

// The map of a file with the exact-map marker is published as persisted,
// without being read, on the heap and through mmap. No builder marks the maps
// below: null rows at 0, and an overrun over valid and null rows. Without the
// marker, the first would be reset on the heap and flagged through mmap, and
// the second rebuilt. With it, each is published as written and unflagged,
// and a mapped one is opened only by its published read-only mapping.
TEST(SortedIndexLegacyOffsetsTest, MarkedMapIsPublishedUnread) {
    const auto data = MakeLegacyOffsetsData(false);
    const auto rows = data.values.size();
    for (const auto kind :
         {PersistedOffsets::NullsAtZero, PersistedOffsets::Overrun}) {
        for (const std::string name : {"SortedInt64", "SortedInt64Mmap"}) {
            SCOPED_TRACE(name + ":" + PersistedOffsetsName(kind));
            const auto& backend = ScalarReaderBackends().Get<int64_t>(name);
            auto artifact = BuildLegacyOffsetsArtifact(
                backend, data.values, data.validity, true);
            const auto written =
                RewriteOffsets(artifact.current, data.validity, kind);
            ASSERT_NE(written, artifact.current);
            PersistOffsets(artifact, written);
            auto storage = OpenV3StorageWith<SortedIndexLoader>(
                backend,
                artifact.persisted,
                {.row_count = rows},
                {},
                &FinishLoggingOffsetsAccess);
            EXPECT_FALSE(storage->state.nulls_hold_positions);
            EXPECT_TRUE(storage->state.valid_bitset->clone() == data.validity);
            ExpectPublishedOffsets(*storage, written);
            storage.reset();
#ifdef __linux__
            ASSERT_EQ(OffsetsAccessLog().has_value(), backend.MmapRequested());
            if (backend.MmapRequested()) {
                const std::vector<std::string> expected{"open",
                                                        "close_nowrite"};
                EXPECT_EQ(OffsetsAccessLog()->Events(), expected);
                OffsetsAccessLog().reset();
            }
#endif
        }
    }
}

// An ARRAY row holds any number of values, so readers never consult its map,
// and a valid empty row holds -1 like a misplaced row would. The builder does
// not mark such a map exact, and the loader must leave it alone: a rebuild
// would turn the empty rows into nulls.
TEST(SortedIndexLegacyOffsetsTest, ArrayMapIsNotChecked) {
    constexpr size_t kRows = 64;
    std::vector<OwnedArrayValue> values;
    for (size_t row = 0; row < kRows; ++row) {
        std::vector<int64_t> elements;
        if (row % 4 != 0) {
            elements = {static_cast<int64_t>(row),
                        static_cast<int64_t>(row + 1)};
        }
        values.push_back(OwnedArrayValue::FromFixed<int64_t>(
            DataType::INT64, std::span<const int64_t>(elements)));
    }
    for (const std::string name :
         {"SortedInt64Array", "SortedInt64ArrayMmap"}) {
        SCOPED_TRACE(name);
        const auto& backend = ScalarReaderBackends().Get<ArrayView>(name);
        ScalarTestData<ArrayView> data(values);
        for (size_t row = 1; row < kRows; row += 5) {
            data.validity.reset(row);
        }
        const ScalarTestInput<ArrayView> input(data);
        auto persisted =
            SerializeV3(*backend.Build(input.View(), {.row_count = kRows}));
        const auto offsets = DecodeOffsets(
            persisted.entries.at(std::string(sort_format::kIdxToOffsets)));
        ASSERT_TRUE(data.validity[4]);
        ASSERT_EQ(offsets[4], -1);
        EXPECT_FALSE(persisted.metadata.contains(
            std::string(sort_format::kIdxToOffsetsExact)));
        auto storage = OpenV3Storage<SortedIndexLoader, int64_t>(
            backend, persisted, {.row_count = kRows});
        EXPECT_FALSE(storage->state.nulls_hold_positions);
        EXPECT_TRUE(storage->state.valid_bitset->clone() == data.validity);
        ExpectPublishedOffsets(*storage, offsets);
    }
}

// A mapped map whose null rows hold positions is flagged, and only results
// scanned from it are masked. Value 0 fills every fourth row and values 1-37
// the others; every fifth row is null. The persisted map puts null rows at
// the first entry of value 0 and of value 1, so the entries of either value
// cover a null row's position. With 1024 rows, a query that matches at most
// 512 entries scans the map when it matches more than 64 of them
// (kNumericScanDivisor) and is written from the sorted entries otherwise:
// value 1 alone is answered from the sorted entries, value 0 alone and values
// 0-1 by a position scan. On the heap the same map loads with -1 in its null
// rows and is not flagged.
TEST(SortedIndexLegacyOffsetsTest, FlaggedMapMasksOnlyPositionScans) {
    constexpr size_t kRows = 1024;
    constexpr int64_t kWide = 0;
    constexpr int64_t kNarrow = 1;
    std::vector<int64_t> values;
    TargetBitmap validity(kRows, true);
    for (size_t row = 0; row < kRows; ++row) {
        values.push_back(row % 4 == 0 ? kWide
                                      : static_cast<int64_t>(row % 37) + 1);
        if (row % 5 == 0) {
            validity.reset(row);
        }
    }
    size_t wide = 0;
    size_t narrow = 0;
    for (size_t row = 0; row < kRows; ++row) {
        wide += validity[row] && values[row] == kWide;
        narrow += validity[row] && values[row] == kNarrow;
    }
    ASSERT_GT(wide, kRows / 16);
    ASSERT_LE(wide + narrow, kRows / 2);
    ASSERT_GT(narrow, 0);
    ASSERT_LE(narrow, kRows / 16);
    const auto expect = [&](const TargetBitmap& actual, auto hit) {
        ASSERT_EQ(actual.size(), kRows);
        for (size_t row = 0; row < kRows; ++row) {
            ASSERT_EQ(actual[row], validity[row] && hit(values[row])) << row;
        }
    };
    const auto is_wide = [](int64_t value) { return value == kWide; };
    const auto is_narrow = [](int64_t value) { return value == kNarrow; };
    const auto is_either = [](int64_t value) { return value <= kNarrow; };
    for (const std::string name : {"SortedInt64Mmap", "SortedInt64"}) {
        SCOPED_TRACE(name);
        const auto& backend = ScalarReaderBackends().Get<int64_t>(name);
        auto artifact = BuildLegacyOffsetsArtifact(backend, values, validity);
        // Value 0 is the smallest, so its entries are [0, wide) and those of
        // value 1 start at `wide`.
        auto written = artifact.current;
        size_t nulls = 0;
        for (size_t row = 0; row < kRows; ++row) {
            if (!validity[row]) {
                written[row] =
                    nulls++ % 2 == 0 ? 0 : static_cast<int32_t>(wide);
            }
        }
        PersistOffsets(artifact, written);
        auto storage = OpenV3Storage<SortedIndexLoader, int64_t>(
            backend, artifact.persisted, {.row_count = kRows});
        EXPECT_EQ(storage->state.nulls_hold_positions, backend.MmapRequested());
        ExpectPublishedOffsets(
            *storage, backend.MmapRequested() ? written : artifact.current);
        auto index = std::make_shared<SortedIndex<int64_t>>(std::move(storage));
        auto reader = index->CreateReader(nullptr);
        ASSERT_NE(reader, nullptr);
        const auto* predicate =
            dynamic_cast<const IScalarPredicateReader<int64_t>*>(reader.get());
        ASSERT_NE(predicate, nullptr);
        // Written from the sorted entries.
        expect(predicate->Range(kNarrow, CompareOp::Equal), is_narrow);
        expect(predicate->In(1, &kNarrow), is_narrow);
        expect(predicate->Range(kNarrow, true, kNarrow, true), is_narrow);
        // Scanned from the map.
        expect(predicate->Range(kWide, CompareOp::Equal), is_wide);
        expect(predicate->In(1, &kWide), is_wide);
        expect(predicate->Range(kWide, true, kNarrow, true), is_either);
        expect(predicate->Range(kNarrow, CompareOp::LessEqual), is_either);
    }
}

// Expect `load` to fail with the cancellation error raised at `operation`.
template <typename Load>
void
ExpectCancelledAt(std::string_view operation, Load&& load) {
    try {
        load();
        ADD_FAILURE() << "load was not cancelled at " << operation;
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel)
            << error.what();
        EXPECT_NE(std::string_view(error.what()).find(operation),
                  std::string_view::npos)
            << error.what();
    }
}

// The sorted int64 finisher, run as part of a load whose op context is
// already cancelled. The packed load checks its own token, which stays live,
// before and after the finisher, so only checks inside the finisher can fail
// the load.
folly::coro::Task<std::unique_ptr<SortedIndexStorage<int64_t>>>
FinishCancelled(IndexLoadPlan& plan,
                const storage::LoadOptions& options,
                bool use_async) {
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    OpContext context(cancel.getToken());
    auto cancelled = options;
    cancelled.op_ctx = &context;
    co_return co_await FinishLoggingOffsetsAccess(plan, cancelled, use_async);
}

// Requests cancellation when the sorted loader logs that it rebuilds a map,
// after the map was checked and before it is written.
class CancelOnOffsetsRebuild final : public google::LogSink {
 public:
    explicit CancelOnOffsetsRebuild(folly::CancellationSource cancel)
        : cancel_(std::move(cancel)) {
    }

    void
    send(google::LogSeverity,
         const char*,
         const char*,
         int,
         const std::tm*,
         const char* message,
         size_t length) override {
        if (std::string_view(message, length)
                .find("rebuilding offsets and validity") !=
            std::string_view::npos) {
            cancel_.requestCancellation();
        }
    }

 private:
    folly::CancellationSource cancel_;
};

// The sorted int64 finisher, run as part of a load whose op context is
// cancelled once the loader starts to rebuild a map.
folly::coro::Task<std::unique_ptr<SortedIndexStorage<int64_t>>>
FinishCancelledAtRebuild(IndexLoadPlan& plan,
                         const storage::LoadOptions& options,
                         bool use_async) {
    folly::CancellationSource cancel;
    OpContext context(cancel.getToken());
    auto cancelled = options;
    cancelled.op_ctx = &context;
    CancelOnOffsetsRebuild sink(cancel);
    google::AddLogSink(&sink);
    auto remove = folly::makeGuard([&] { google::RemoveLogSink(&sink); });
    co_return co_await FinishLoggingOffsetsAccess(plan, cancelled, use_async);
}

// After a cancelled load of a mapped map, nothing the load staged is left,
// and the offsets file was never opened for writing.
void
ExpectCancelledMmapLoadLeftNothing(const std::string& staging) {
    EXPECT_EQ(CountDirectoryEntries(staging), 0);
#ifdef __linux__
    EXPECT_EQ(CountMappingsUnder(staging), 0);
    ASSERT_TRUE(OffsetsAccessLog().has_value());
    const std::vector<std::string> expected{"open", "close_nowrite"};
    EXPECT_EQ(OffsetsAccessLog()->Events(), expected);
    OffsetsAccessLog().reset();
#endif
}

// A cancelled load fails at the check of a persisted map without the
// exact-map marker, before the map is read, whether the map would then be
// kept, as the current builder's map is, or rebuilt.
TEST(SortedIndexLegacyOffsetsTest, CancelledCheckFailsLoad) {
    const auto data = MakeLegacyOffsetsData(false);
    const auto rows = data.values.size();
    for (const auto kind : {PersistedOffsets::Current,
                            PersistedOffsets::NullsAtZero,
                            PersistedOffsets::Overrun}) {
        for (const std::string name : {"SortedInt64", "SortedInt64Mmap"}) {
            SCOPED_TRACE(name + ":" + PersistedOffsetsName(kind));
            const auto& backend = ScalarReaderBackends().Get<int64_t>(name);
            auto artifact =
                BuildLegacyOffsetsArtifact(backend, data.values, data.validity);
            PersistOffsets(
                artifact,
                RewriteOffsets(artifact.current, data.validity, kind));
            auto staging = storage::LocalDirectory::CreateOwned(
                std::filesystem::temp_directory_path().string(),
                "sorted-cancelled-check-XXXXXX",
                "sorted cancelled check test");
            ExpectCancelledAt("check sorted reverse offsets", [&] {
                static_cast<void>(
                    OpenV3StorageWith<SortedIndexLoader>(backend,
                                                         artifact.persisted,
                                                         {.row_count = rows},
                                                         staging->Path(),
                                                         &FinishCancelled));
            });
            if (backend.MmapRequested()) {
                ExpectCancelledMmapLoadLeftNothing(staging->Path());
            }
        }
    }
}

// A load cancelled after the check found misplaced valid rows fails before
// the map is written; on mmap, before its file is opened for writing. A next
// load of the same artifact with a live token rebuilds the map and answers
// every query.
TEST(SortedIndexLegacyOffsetsTest,
     CancelledRebuildFailsLoadAndNextLoadRebuilds) {
    const auto data = MakeLegacyOffsetsData(false);
    const auto rows = data.values.size();
    for (const std::string name : {"SortedInt64", "SortedInt64Mmap"}) {
        SCOPED_TRACE(name);
        const auto& backend = ScalarReaderBackends().Get<int64_t>(name);
        auto artifact =
            BuildLegacyOffsetsArtifact(backend, data.values, data.validity);
        PersistOffsets(
            artifact,
            RewriteOffsets(
                artifact.current, data.validity, PersistedOffsets::Overrun));
        auto staging = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "sorted-cancelled-rebuild-XXXXXX",
            "sorted cancelled rebuild test");
        ExpectCancelledAt("rebuild sorted reverse offsets", [&] {
            static_cast<void>(OpenV3StorageWith<SortedIndexLoader>(
                backend,
                artifact.persisted,
                {.row_count = rows},
                staging->Path(),
                &FinishCancelledAtRebuild));
        });
        if (backend.MmapRequested()) {
            ExpectCancelledMmapLoadLeftNothing(staging->Path());
        }

        auto storage =
            OpenV3StorageWith<SortedIndexLoader>(backend,
                                                 artifact.persisted,
                                                 {.row_count = rows},
                                                 staging->Path(),
                                                 &FinishLoggingOffsetsAccess);
        EXPECT_FALSE(storage->state.nulls_hold_positions);
        EXPECT_TRUE(storage->state.valid_bitset->clone() == data.validity);
        ExpectPublishedOffsets(*storage, artifact.current);
        auto index = std::make_shared<SortedIndex<int64_t>>(std::move(storage));
        auto reader = index->CreateReader(nullptr);
        ASSERT_NE(reader, nullptr);
        ExpectReaderMatchesBruteForce(*reader, data);
        reader.reset();
        index.reset();
        if (backend.MmapRequested()) {
            EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
#ifdef __linux__
            const std::vector<std::string> expected{"open",
                                                    "close_nowrite",
                                                    "open",
                                                    "close_write",
                                                    "open",
                                                    "close_nowrite"};
            EXPECT_EQ(OffsetsAccessLog()->Events(), expected);
            OffsetsAccessLog().reset();
#endif
        }
    }
}

}  // namespace
}  // namespace milvus::index::test
