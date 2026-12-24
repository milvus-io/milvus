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

// Compares STL_SORT and BITMAP query latency on the same int64 column:
// 2^20 rows, no nulls, values uniform over U distinct values. Both readers
// are built as their heap loaders build them: STL_SORT converts sorted pairs
// into a SortedLayout; BITMAP keeps dense bitsets up to
// DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND values and Roaring postings above.
// Timings are only meaningful in a Release (NDEBUG) build, so main() refuses
// to run otherwise.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <map>
#include <memory>
#include <random>
#include <utility>
#include <vector>

#include <benchmark/benchmark.h>
#include <roaring/roaring.hh>

#include "common/Consts.h"
#include "common/Types.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "index/scalar/bitmap/BitmapIndexReader.h"
#include "index/scalar/sort/SortedIndexReader.h"
#include "index/scalar/sort/SortedLayout.h"

namespace milvus::index {
namespace {

constexpr size_t kRows = size_t{1} << 20;
constexpr size_t kGatherRows = 100'000;

enum Layout : int64_t { kSort = 0, kBitmap = 1 };
enum Op : int64_t { kEq, kIn5, kNe, kLt10, kLt50, kRng5 };

const std::vector<int64_t> kUniques{
    2, 16, 64, 128, 129, 256, 257, 1000, 100000};
// BITMAP has no row -> value map without its offset cache, so a gather
// probes every posting per row; above 256 values one gather takes seconds.
const std::vector<int64_t> kBitmapGatherUniques{2, 16, 64, 128, 256};

struct Column {
    std::vector<int64_t> values;
    std::vector<int64_t> gather_rows;
};

Column
MakeColumn(int64_t unique) {
    std::mt19937_64 rng(static_cast<uint64_t>(unique));
    std::uniform_int_distribution<int64_t> pick(0, unique - 1);
    Column column;
    column.values.resize(kRows);
    for (auto& value : column.values) {
        value = pick(rng);
    }
    std::uniform_int_distribution<int64_t> any_row(0, kRows - 1);
    column.gather_rows.resize(kGatherRows);
    for (auto& row : column.gather_rows) {
        row = any_row(rng);
    }
    return column;
}

std::vector<IndexStructure<int64_t>>
SortedPairs(const std::vector<int64_t>& values) {
    std::vector<IndexStructure<int64_t>> pairs;
    pairs.reserve(values.size());
    for (size_t row = 0; row < values.size(); ++row) {
        pairs.emplace_back(values[row], static_cast<int32_t>(row));
    }
    std::stable_sort(pairs.begin(), pairs.end());
    return pairs;
}

SortedLayout<int64_t>::BuildResult
BuildLayout(const std::vector<IndexStructure<int64_t>>& pairs) {
    SortedLayout<int64_t>::BuildOptions options;
    return SortedLayout<int64_t>::Build(
        pairs.data(), pairs.size(), kRows, options);
}

struct Fixture {
    Column column;
    std::shared_ptr<void> owner;
    const IScalarPredicateReader<int64_t>* predicate{nullptr};
    const IScalarValueReader<int64_t>* lookup{nullptr};
    // STL_SORT only: resident bytes per row, layout plus validity.
    double bytes_per_row{0};
};

void
MakeSort(Fixture& fixture) {
    auto built = BuildLayout(SortedPairs(fixture.column.values));
    fixture.bytes_per_row =
        static_cast<double>(built.layout->MemoryUsage() +
                            built.validity.size_in_bytes()) /
        kRows;
    SortedIndexStorage<int64_t>::OpenArgs args;
    args.state.valid_bitset =
        std::make_shared<TargetBitmap>(std::move(built.validity));
    args.state.total_num_rows = kRows;
    args.state.value_type = DataType::INT64;
    args.storage.layout = std::move(built.layout);
    auto reader = std::make_shared<SortedIndexReader<int64_t>>(std::move(args));
    fixture.predicate = reader.get();
    fixture.lookup = reader.get();
    fixture.owner = std::move(reader);
}

void
MakeBitmap(Fixture& fixture, int64_t unique) {
    BitmapRoaringPostingMap<int64_t> postings;
    for (size_t row = 0; row < kRows; ++row) {
        postings[fixture.column.values[row]].add(static_cast<uint32_t>(row));
    }
    BitmapStorageOptions options{.valid_bitset = TargetBitmap(kRows, true),
                                 .total_num_rows = kRows,
                                 .value_type = DataType::INT64};
    std::shared_ptr<BitmapIndexReader<int64_t>> reader;
    if (unique <= DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND) {
        BitmapBitsetPostingMap<int64_t> bitsets;
        for (const auto& [key, posting] : postings) {
            TargetBitmap bits(kRows, false);
            for (const auto row : posting) {
                bits.set(row);
            }
            bitsets.emplace(key, std::move(bits));
        }
        reader = CreateBitmapIndexReader<int64_t>(std::move(bitsets),
                                                  std::move(options));
    } else {
        reader = CreateBitmapIndexReader<int64_t>(std::move(postings),
                                                  std::move(options));
    }
    fixture.predicate = reader.get();
    fixture.lookup = reader.get();
    fixture.owner = std::move(reader);
}

// Builds each (layout, U) reader once and keeps it for later benchmarks.
const Fixture&
GetFixture(int64_t layout, int64_t unique) {
    static std::map<std::pair<int64_t, int64_t>, Fixture> cache;
    const auto key = std::make_pair(layout, unique);
    auto it = cache.find(key);
    if (it == cache.end()) {
        Fixture fixture;
        fixture.column = MakeColumn(unique);
        if (layout == kSort) {
            MakeSort(fixture);
        } else {
            MakeBitmap(fixture, unique);
        }
        it = cache.emplace(key, std::move(fixture)).first;
    }
    return it->second;
}

TargetBitmap
RunFilter(const IScalarPredicateReader<int64_t>& reader,
          int64_t unique,
          int64_t op) {
    const int64_t mid = unique / 2;
    switch (op) {
        case kEq:
            return reader.In(1, &mid);
        case kIn5: {
            std::vector<int64_t> values;
            for (int64_t i = 0; i < 5; ++i) {
                values.push_back((mid + i * std::max<int64_t>(1, unique / 7)) %
                                 unique);
            }
            return reader.In(values.size(), values.data());
        }
        case kNe:
            return reader.Range(mid, CompareOp::NotEqual);
        case kLt10:
            return reader.Range(std::max<int64_t>(1, unique / 10),
                                CompareOp::LessThan);
        case kLt50:
            return reader.Range(mid, CompareOp::LessThan);
        default: {
            const int64_t lo = unique / 4;
            const int64_t hi = lo + std::max<int64_t>(1, unique / 20);
            return reader.Range(lo, true, hi, false);
        }
    }
}

// Arguments: layout, distinct values U, op. Ops: eq, IN of 5 values, !=,
// < over 10% and 50% of values, [lo, hi) over 5% of values.
void
Filter(benchmark::State& state) {
    const auto unique = state.range(1);
    const auto op = state.range(2);
    const auto& fixture = GetFixture(state.range(0), unique);
    state.counters["matched"] =
        static_cast<double>(RunFilter(*fixture.predicate, unique, op).count());
    if (fixture.bytes_per_row != 0) {
        state.counters["B/row"] = fixture.bytes_per_row;
    }
    for (auto _ : state) {
        auto result = RunFilter(*fixture.predicate, unique, op);
        benchmark::DoNotOptimize(result);
    }
}

// Arguments: layout, distinct values U. Reads back 100,000 random rows.
void
Gather(benchmark::State& state) {
    const auto& fixture = GetFixture(state.range(0), state.range(1));
    const auto& rows = fixture.column.gather_rows;
    for (auto _ : state) {
        int64_t sink = 0;
        fixture.lookup->Gather(rows.data(),
                               static_cast<int64_t>(rows.size()),
                               [&](int64_t, const int64_t* value, bool valid) {
                                   sink += valid ? *value : 0;
                               });
        benchmark::DoNotOptimize(sink);
    }
}

// Argument: distinct values U. Time to convert sorted pairs into the
// STL_SORT layout, the work each load adds.
void
BuildSortLayout(benchmark::State& state) {
    const auto pairs = SortedPairs(MakeColumn(state.range(0)).values);
    for (auto _ : state) {
        auto built = BuildLayout(pairs);
        benchmark::DoNotOptimize(built);
    }
}

}  // namespace
}  // namespace milvus::index

BENCHMARK(milvus::index::Filter)
    ->ArgsProduct({{milvus::index::kSort, milvus::index::kBitmap},
                   milvus::index::kUniques,
                   {milvus::index::kEq,
                    milvus::index::kIn5,
                    milvus::index::kNe,
                    milvus::index::kLt10,
                    milvus::index::kLt50,
                    milvus::index::kRng5}})
    ->Unit(benchmark::kMicrosecond);
BENCHMARK(milvus::index::Gather)
    ->ArgsProduct({{milvus::index::kSort}, milvus::index::kUniques})
    ->Unit(benchmark::kMicrosecond);
BENCHMARK(milvus::index::Gather)
    ->ArgsProduct({{milvus::index::kBitmap},
                   milvus::index::kBitmapGatherUniques})
    ->Unit(benchmark::kMicrosecond);
BENCHMARK(milvus::index::BuildSortLayout)
    ->ArgsProduct({milvus::index::kUniques})
    ->Unit(benchmark::kMillisecond);

int
main(int argc, char** argv) {
#ifndef NDEBUG
    std::fprintf(stderr,
                 "sorted_bitmap_benchmark: built without NDEBUG; timings from "
                 "a Debug build are not comparable. Build with "
                 "CMAKE_BUILD_TYPE=Release.\n");
    return 1;
#endif
    benchmark::AddCustomContext("milvus_build", "release (NDEBUG)");
    benchmark::Initialize(&argc, argv);
    if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
        return 1;
    }
    benchmark::RunSpecifiedBenchmarks();
    benchmark::Shutdown();
    return 0;
}
