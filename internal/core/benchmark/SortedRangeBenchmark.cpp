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

// Times SortedIndexReader (STL_SORT) range, ==, !=, IN and NOT IN at
// selectivities from 1% to 90%, next to a raw int64 column scan on the same
// rows. Built with the unit tests; run before and after a change to compare.
// Timings are only meaningful in a Release (NDEBUG) build, so main() refuses
// to run otherwise.
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <benchmark/benchmark.h>
#include <fmt/format.h>

#include "common/Types.h"
#include "index/scalar/sort/SortedIndexFormat.h"
#include "index/scalar/sort/SortedIndexReader.h"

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

template <typename T>
using Reader = std::unique_ptr<SortedIndexReader<T>>;

template <typename T>
Reader<T>
MakeReader(typename SortedIndexStorage<T>::OpenArgs args) {
    return std::make_unique<SortedIndexReader<T>>(std::move(args));
}

void
SetState(sorted_reader_detail::SortedReaderState& state,
         std::vector<int32_t> offsets) {
    auto owner = std::make_shared<std::vector<int32_t>>(std::move(offsets));
    state.valid_bitset = std::make_shared<TargetBitmap>(kRows, true);
    state.idx_to_offsets = owner->data();
    state.idx_to_offsets_size = owner->size();
    state.idx_to_offsets_heap_bytes = owner->capacity() * sizeof(int32_t);
    state.idx_to_offsets_owner = std::move(owner);
    state.total_num_rows = kRows;
}

// Heap numeric layout, as loaded without mmap.
Reader<int64_t>
MakeInt64Reader(const std::vector<int64_t>& values) {
    auto data = std::make_shared<std::vector<IndexStructure<int64_t>>>();
    data->reserve(values.size());
    for (size_t row = 0; row < values.size(); ++row) {
        data->emplace_back(values[row], static_cast<int32_t>(row));
    }
    std::stable_sort(data->begin(), data->end());
    std::vector<int32_t> offsets(values.size(), -1);
    for (size_t i = 0; i < data->size(); ++i) {
        offsets[static_cast<size_t>((*data)[i].idx_)] = static_cast<int32_t>(i);
    }
    SortedIndexStorage<int64_t>::OpenArgs args;
    SetState(args.state, std::move(offsets));
    args.storage.data = data->data();
    args.storage.size = data->size();
    args.storage.data_heap_bytes =
        data->capacity() * sizeof(IndexStructure<int64_t>);
    args.storage.data_owner = std::move(data);
    return MakeReader<int64_t>(std::move(args));
}

template <typename U>
void
Append(std::vector<uint8_t>& out, const U& value) {
    const auto at = out.size();
    out.resize(at + sizeof(U));
    std::memcpy(out.data() + at, &value, sizeof(U));
}

// The packed string payload the loader reads (SerializeStrings in
// SortedIndexArtifact.cpp); ParsePacked validates it on load.
std::vector<uint8_t>
PackStrings(const std::vector<std::string>& values,
            const std::vector<std::vector<uint32_t>>& postings) {
    std::vector<uint8_t> out;
    Append(out, static_cast<uint32_t>(values.size()));
    std::vector<uint8_t> strings;
    std::vector<uint32_t> string_offsets;
    for (const auto& value : values) {
        string_offsets.push_back(static_cast<uint32_t>(strings.size()));
        Append(strings, static_cast<uint32_t>(value.size()));
        strings.insert(strings.end(), value.begin(), value.end());
    }
    std::vector<uint8_t> rows;
    std::vector<uint32_t> posting_offsets;
    for (const auto& posting : postings) {
        posting_offsets.push_back(static_cast<uint32_t>(rows.size()));
        Append(rows, static_cast<uint32_t>(posting.size()));
        for (auto row : posting) {
            Append(rows, row);
        }
    }
    for (auto offset : string_offsets) {
        Append(out, offset);
    }
    out.insert(out.end(), strings.begin(), strings.end());
    for (auto offset : posting_offsets) {
        Append(out, offset);
    }
    out.insert(out.end(), rows.begin(), rows.end());
    Append(out, sort_format::kStringMagic);
    return out;
}

// Packed heap string layout, as loaded without mmap.
Reader<std::string_view>
MakeVarcharReader(const std::vector<int64_t>& values) {
    std::vector<std::pair<int64_t, uint32_t>> sorted;
    sorted.reserve(values.size());
    for (size_t row = 0; row < values.size(); ++row) {
        sorted.emplace_back(values[row], static_cast<uint32_t>(row));
    }
    std::sort(sorted.begin(), sorted.end());
    std::vector<std::string> unique;
    std::vector<std::vector<uint32_t>> postings;
    for (const auto& [value, row] : sorted) {
        auto text = StringOf(value);
        if (unique.empty() || unique.back() != text) {
            unique.push_back(std::move(text));
            postings.emplace_back();
        }
        postings.back().push_back(row);
    }
    auto layout =
        SortedStringLayout::FromPackedHeap(PackStrings(unique, postings));
    SortedIndexStorage<std::string_view>::OpenArgs args;
    SetState(args.state, layout->BuildOffsets(kRows));
    args.storage.layout = std::move(layout);
    return MakeReader<std::string_view>(std::move(args));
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
    Report(state, reader->Range(pivot, CompareOp::LessThan));
    for (auto _ : state) {
        auto result = reader->Range(pivot, CompareOp::LessThan);
        benchmark::DoNotOptimize(result);
    }
}

void
VarcharLessThan(benchmark::State& state) {
    const auto reader = MakeVarcharReader(MakeValues(state.range(0)));
    const auto text = StringOf(Threshold(state.range(0), state.range(1)));
    const std::string_view pivot = text;
    Report(state, reader->Range(pivot, CompareOp::LessThan));
    for (auto _ : state) {
        auto result = reader->Range(pivot, CompareOp::LessThan);
        benchmark::DoNotOptimize(result);
    }
}

// Arguments: CompareOp (Equal or NotEqual), percent of rows holding the value.
// Filter expressions send == and != to the index as one-value IN / NOT IN.
template <typename Reader, typename Value>
auto
Equality(const Reader& reader, CompareOp op, const Value& pivot) {
    return op == CompareOp::Equal ? reader->In(1, &pivot)
                                  : reader->NotIn(1, &pivot);
}

void
Int64Equality(benchmark::State& state) {
    const auto reader = MakeInt64Reader(MakeHotValues(state.range(1)));
    const auto op = static_cast<CompareOp>(state.range(0));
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
    const auto op = static_cast<CompareOp>(state.range(0));
    const auto text = StringOf(-1);
    const std::string_view pivot = text;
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
    std::vector<std::string> texts;
    for (auto value :
         InValues(state.range(0), state.range(1), state.range(2))) {
        texts.push_back(StringOf(value));
    }
    const std::vector<std::string_view> values(texts.begin(), texts.end());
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
const std::vector<int64_t> kEqualityOps{
    static_cast<int64_t>(CompareOp::Equal),
    static_cast<int64_t>(CompareOp::NotEqual)};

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
