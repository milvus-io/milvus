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

// Times ScalarIndexSort and StringIndexSort (STL_SORT) range, ==, !=, IN and
// NOT IN at selectivities from 1% to 90%, next to a raw int64 column scan on
// the same rows. Run before and after a change to compare. Timings are only
// meaningful in a Release (NDEBUG) build, so main() refuses to run otherwise.
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <string>
#include <vector>

#include <benchmark/benchmark.h>
#include <fmt/format.h>

#include "common/Types.h"
#include "index/ScalarIndexSort.h"
#include "index/StringIndexSort.h"

namespace milvus::index {
namespace {

constexpr size_t kRows = 1'000'000;
// Coprime with kRows, so row -> rank is a permutation and row order differs
// from value order.
constexpr size_t kStride = 999'983;

// Rank of each row in value order, a permutation of [0, kRows).
size_t
RankOf(size_t row) {
    return row * kStride % kRows;
}

// Value per row. distinct == 0 makes every value unique; otherwise rows share
// `distinct` values evenly.
int64_t
ValueOf(size_t row, int64_t distinct) {
    const auto rank = static_cast<int64_t>(RankOf(row));
    return distinct == 0 ? rank : rank * distinct / static_cast<int64_t>(kRows);
}

// The value v such that `< v` matches `percent` of the rows.
int64_t
Threshold(int64_t distinct, int64_t percent) {
    const auto domain = distinct == 0 ? static_cast<int64_t>(kRows) : distinct;
    return domain * percent / 100;
}

std::string
StringOf(int64_t value) {
    return fmt::format("value-{:010}", value);
}

// In-memory indexes, as built; heap loads keep the same layouts.
std::unique_ptr<ScalarIndexSort<int64_t>>
MakeInt64Reader(const std::vector<int64_t>& values) {
    auto index = std::make_unique<ScalarIndexSort<int64_t>>();
    index->Build(values.size(), values.data());
    return index;
}

std::unique_ptr<StringIndexSort>
MakeVarcharReader(const std::vector<int64_t>& values) {
    std::vector<std::string> texts;
    texts.reserve(values.size());
    for (auto value : values) {
        texts.push_back(StringOf(value));
    }
    auto index = std::make_unique<StringIndexSort>();
    index->Build(texts.size(), texts.data());
    return index;
}

std::vector<int64_t>
MakeValues(int64_t distinct) {
    std::vector<int64_t> values(kRows);
    for (size_t row = 0; row < kRows; ++row) {
        values[row] = ValueOf(row, distinct);
    }
    return values;
}

// One hot value (-1) covers `percent` of the rows; every other row is unique.
std::vector<int64_t>
MakeHotValues(int64_t percent) {
    std::vector<int64_t> values(kRows);
    const auto hot = kRows * static_cast<size_t>(percent) / 100;
    for (size_t row = 0; row < kRows; ++row) {
        const auto rank = RankOf(row);
        values[row] = rank < hot ? -1 : static_cast<int64_t>(rank);
    }
    return values;
}

void
Report(benchmark::State& state, const TargetBitmap& result) {
    state.counters["matched"] = static_cast<double>(result.count());
    state.counters["rows/s"] =
        benchmark::Counter(static_cast<double>(kRows),
                           benchmark::Counter::kIsIterationInvariantRate);
}

// Arguments: distinct values (0 = unique), percent of rows matched.
void
Int64LessThan(benchmark::State& state) {
    const auto reader = MakeInt64Reader(MakeValues(state.range(0)));
    const auto pivot = Threshold(state.range(0), state.range(1));
    Report(state, reader->Range(pivot, OpType::LessThan));
    for (auto _ : state) {
        auto result = reader->Range(pivot, OpType::LessThan);
        benchmark::DoNotOptimize(result);
    }
}

void
VarcharLessThan(benchmark::State& state) {
    const auto reader = MakeVarcharReader(MakeValues(state.range(0)));
    const auto pivot = StringOf(Threshold(state.range(0), state.range(1)));
    Report(state, reader->Range(pivot, OpType::LessThan));
    for (auto _ : state) {
        auto result = reader->Range(pivot, OpType::LessThan);
        benchmark::DoNotOptimize(result);
    }
}

// Arguments: OpType (Equal or NotEqual), percent of rows holding the value.
// Filter expressions send == and != to the index as one-value IN / NOT IN.
template <typename Reader, typename Value>
auto
Equality(const Reader& reader, OpType op, const Value& pivot) {
    return op == OpType::Equal ? reader->In(1, &pivot)
                               : reader->NotIn(1, &pivot);
}

void
Int64Equality(benchmark::State& state) {
    const auto reader = MakeInt64Reader(MakeHotValues(state.range(1)));
    const auto op = static_cast<OpType>(state.range(0));
    const int64_t pivot = -1;
    Report(state, Equality(reader, op, pivot));
    for (auto _ : state) {
        auto result = Equality(reader, op, pivot);
        benchmark::DoNotOptimize(result);
    }
}

void
VarcharEquality(benchmark::State& state) {
    const auto reader = MakeVarcharReader(MakeHotValues(state.range(1)));
    const auto op = static_cast<OpType>(state.range(0));
    const auto pivot = StringOf(-1);
    Report(state, Equality(reader, op, pivot));
    for (auto _ : state) {
        auto result = Equality(reader, op, pivot);
        benchmark::DoNotOptimize(result);
    }
}

// The IN list: every `step`-th value from the bottom of the domain, as many
// as match `percent` of the rows. step 1 takes adjacent values, which merge
// into one sorted range; a larger step leaves gaps between them.
std::vector<int64_t>
InValues(int64_t distinct, int64_t percent, int64_t step) {
    std::vector<int64_t> values;
    const auto wanted = distinct * percent / 100;
    for (int64_t value = 0;
         static_cast<int64_t>(values.size()) < wanted && value < distinct;
         value += step) {
        values.push_back(value);
    }
    return values;
}

// Arguments: distinct values, percent of rows matched, step between values,
// IN (1) or NOT IN (0).
void
Int64In(benchmark::State& state) {
    const auto reader = MakeInt64Reader(MakeValues(state.range(0)));
    const auto values =
        InValues(state.range(0), state.range(1), state.range(2));
    const bool in = state.range(3) != 0;
    const auto run = [&] {
        return in ? reader->In(values.size(), values.data())
                  : reader->NotIn(values.size(), values.data());
    };
    Report(state, run());
    for (auto _ : state) {
        auto result = run();
        benchmark::DoNotOptimize(result);
    }
}

void
VarcharIn(benchmark::State& state) {
    const auto reader = MakeVarcharReader(MakeValues(state.range(0)));
    std::vector<std::string> values;
    for (auto value :
         InValues(state.range(0), state.range(1), state.range(2))) {
        values.push_back(StringOf(value));
    }
    const bool in = state.range(3) != 0;
    const auto run = [&] {
        return in ? reader->In(values.size(), values.data())
                  : reader->NotIn(values.size(), values.data());
    };
    Report(state, run());
    for (auto _ : state) {
        auto result = run();
        benchmark::DoNotOptimize(result);
    }
}

// Baseline: the raw column scan a query falls back to without the index.
// Arguments: distinct values (0 = unique), percent of rows matched.
void
RawInt64LessThan(benchmark::State& state) {
    const auto values = MakeValues(state.range(0));
    const auto pivot = Threshold(state.range(0), state.range(1));
    TargetBitmap result(kRows);
    result.inplace_compare_val<int64_t, bitset::CompareOpType::LT>(
        values.data(), kRows, pivot);
    Report(state, result);
    for (auto _ : state) {
        TargetBitmap scan(kRows);
        scan.inplace_compare_val<int64_t, bitset::CompareOpType::LT>(
            values.data(), kRows, pivot);
        benchmark::DoNotOptimize(scan);
    }
}

const std::vector<int64_t> kPercents{1, 5, 10, 30, 50, 70, 90};
const std::vector<int64_t> kEqualityOps{static_cast<int64_t>(OpType::Equal),
                                        static_cast<int64_t>(OpType::NotEqual)};

}  // namespace
}  // namespace milvus::index

BENCHMARK(milvus::index::Int64LessThan)
    ->ArgsProduct({{0, 100}, milvus::index::kPercents})
    ->Unit(benchmark::kMicrosecond);
BENCHMARK(milvus::index::VarcharLessThan)
    ->ArgsProduct({{0, 100}, milvus::index::kPercents})
    ->Unit(benchmark::kMicrosecond);
BENCHMARK(milvus::index::Int64Equality)
    ->ArgsProduct({milvus::index::kEqualityOps, {1, 10, 50}})
    ->Unit(benchmark::kMicrosecond);
BENCHMARK(milvus::index::VarcharEquality)
    ->ArgsProduct({milvus::index::kEqualityOps, {1, 10, 50}})
    ->Unit(benchmark::kMicrosecond);
BENCHMARK(milvus::index::Int64In)
    ->ArgsProduct({{100, 10000}, {1, 3, 5, 10, 30, 50}, {1, 2}, {1, 0}})
    ->Unit(benchmark::kMicrosecond);
BENCHMARK(milvus::index::VarcharIn)
    ->ArgsProduct({{100, 10000}, {1, 3, 5, 10, 30, 50}, {1, 2}, {1, 0}})
    ->Unit(benchmark::kMicrosecond);
// A few values with gaps between them: one scan per value pays once the match
// is wide enough.
BENCHMARK(milvus::index::Int64In)
    ->ArgsProduct({{10}, {20, 40}, {2}, {1, 0}})
    ->Unit(benchmark::kMicrosecond);
BENCHMARK(milvus::index::VarcharIn)
    ->ArgsProduct({{10}, {20, 40}, {2}, {1, 0}})
    ->Unit(benchmark::kMicrosecond);
BENCHMARK(milvus::index::RawInt64LessThan)
    ->ArgsProduct({{0}, milvus::index::kPercents})
    ->Unit(benchmark::kMicrosecond);

int
main(int argc, char** argv) {
#ifndef NDEBUG
    std::fprintf(stderr,
                 "sorted_range_benchmark: built without NDEBUG; timings from a "
                 "Debug build are not comparable. Build with "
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
