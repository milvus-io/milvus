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

// Times MarisaIndexReader (Trie) filters. Dimensions: operator, distinct keys
// and null ratio. Run before and after a change to compare. Timings are only
// meaningful in a Release (NDEBUG) build, so main() refuses to run otherwise.
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <benchmark/benchmark.h>
#include <fmt/format.h>
#include <marisa.h>

#include "common/BitmapValidity.h"
#include "common/Types.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/scalar/marisa/MarisaIndexReader.h"

namespace milvus::index {
namespace {

constexpr size_t kRows = 1'000'000;
// Coprime with kRows, so row -> rank is a permutation: nulls and keys are
// scattered over the segment.
constexpr size_t kStride = 999'983;

std::string
KeyOf(size_t key) {
    return fmt::format("value-{:010}", key);
}

// Heap layout, as loaded without mmap. The first null_percent of the ranks are
// null; the other rows share `distinct` keys evenly. Validity is not cached.
std::shared_ptr<MarisaIndexStorage>
MakeStorage(size_t distinct, size_t null_percent) {
    marisa::Keyset keys;
    for (size_t key = 0; key < distinct; ++key) {
        keys.push_back(KeyOf(key).c_str());
    }
    auto trie = std::make_shared<marisa::Trie>();
    trie->build(keys);

    const size_t nulls = kRows * null_percent / 100;
    std::vector<int64_t> str_ids(kRows, -1);
    std::vector<uint32_t> csr_index(distinct + 1, 0);
    for (size_t row = 0; row < kRows; ++row) {
        const size_t rank = row * kStride % kRows;
        if (rank >= nulls) {
            const auto id = keys[rank % distinct].id();
            str_ids[row] = static_cast<int64_t>(id);
            ++csr_index[id + 1];
        }
    }
    for (size_t id = 0; id < distinct; ++id) {
        csr_index[id + 1] += csr_index[id];
    }
    std::vector<uint32_t> csr_offsets(csr_index.back());
    auto next = csr_index;
    for (size_t row = 0; row < kRows; ++row) {
        if (str_ids[row] >= 0) {
            csr_offsets[next[str_ids[row]]++] = static_cast<uint32_t>(row);
        }
    }

    auto storage = std::make_shared<MarisaIndexStorage>();
    storage->trie = std::move(trie);
    storage->str_ids_owner =
        std::make_shared<const std::vector<int64_t>>(std::move(str_ids));
    storage->csr_index_owner =
        std::make_shared<const std::vector<uint32_t>>(std::move(csr_index));
    storage->csr_offsets_owner =
        std::make_shared<const std::vector<uint32_t>>(std::move(csr_offsets));
    storage->str_ids = storage->str_ids_owner->data();
    storage->str_ids_size = storage->str_ids_owner->size();
    storage->csr_index = storage->csr_index_owner->data();
    storage->csr_offsets = storage->csr_offsets_owner->data();
    storage->csr_num_keys = distinct;
    return storage;
}

// Built once per shape: benchmark calls each function several times.
const MarisaIndexReader&
GetReader(size_t distinct, size_t null_percent) {
    static std::map<std::pair<size_t, size_t>,
                    std::unique_ptr<MarisaIndexReader>>
        readers;
    auto& reader = readers[{distinct, null_percent}];
    if (!reader) {
        auto storage = MakeStorage(distinct, null_percent);
        storage->CacheValidity();
        reader = std::make_unique<MarisaIndexReader>(std::move(storage));
    }
    return *reader;
}

enum class Op { In, NotIn, LessThan, PrefixMatch };

TargetBitmap
Evaluate(const MarisaIndexReader& reader, Op op, size_t distinct) {
    // IN and NOT IN probe one key, as == and != do; < matches half of the
    // keys, and the prefix ten of them.
    const auto key = KeyOf(op == Op::LessThan ? distinct / 2 : 0);
    const std::string_view value = key;
    switch (op) {
        case Op::In:
            return reader.In(1, &value);
        case Op::NotIn:
            return reader.NotIn(1, &value);
        case Op::LessThan:
            return reader.Range(value, CompareOp::LessThan);
        case Op::PrefixMatch:
            return reader.PatternMatch(value.substr(0, value.size() - 1),
                                       PatternOp::PrefixMatch);
    }
    return {};
}

// Arguments: distinct keys, percent of null rows. A filter needs the row
// validity next to the matches; it is obtained the way
// SegmentExpr::ProcessIndexChunksImpl does for a whole segment.
void
Filter(benchmark::State& state, Op op) {
    const auto& reader = GetReader(state.range(0), state.range(1));
    for (auto _ : state) {
        auto shared = reader.SharedValidity();
        auto result = Evaluate(reader, op, state.range(0));
        benchmark::DoNotOptimize(result);
        if (!shared) {
            auto valid = reader.IsNotNull();
            benchmark::DoNotOptimize(valid);
        }
        benchmark::DoNotOptimize(shared);
    }
    state.counters["matched"] =
        static_cast<double>(Evaluate(reader, op, state.range(0)).count());
}

// Arguments: distinct keys, percent of null rows.
void
IsNull(benchmark::State& state) {
    const auto& reader = GetReader(state.range(0), state.range(1));
    for (auto _ : state) {
        auto result = reader.IsNull();
        benchmark::DoNotOptimize(result);
    }
}

void
IsNotNull(benchmark::State& state) {
    const auto& reader = GetReader(state.range(0), state.range(1));
    for (auto _ : state) {
        auto result = reader.IsNotNull();
        benchmark::DoNotOptimize(result);
    }
}

// Arguments: percent of null rows. The one-off cost added to each load.
void
CacheValidity(benchmark::State& state) {
    const auto storage = MakeStorage(100, state.range(0));
    for (auto _ : state) {
        storage->CacheValidity();
        benchmark::DoNotOptimize(storage->valid_bitmap);
    }
}

}  // namespace
}  // namespace milvus::index

#define MARISA_FILTER_BENCHMARK(op)                                     \
    BENCHMARK_CAPTURE(milvus::index::Filter, op, milvus::index::Op::op) \
        ->ArgsProduct({{100, 100000}, {0, 10, 50, 100}})                \
        ->Unit(benchmark::kMicrosecond)

MARISA_FILTER_BENCHMARK(In);
MARISA_FILTER_BENCHMARK(NotIn);
MARISA_FILTER_BENCHMARK(LessThan);
MARISA_FILTER_BENCHMARK(PrefixMatch);
BENCHMARK(milvus::index::IsNull)
    ->ArgsProduct({{100}, {0, 10, 50, 100}})
    ->Unit(benchmark::kMicrosecond);
BENCHMARK(milvus::index::IsNotNull)
    ->ArgsProduct({{100}, {0, 10, 50, 100}})
    ->Unit(benchmark::kMicrosecond);
BENCHMARK(milvus::index::CacheValidity)
    ->ArgsProduct({{0, 10, 50, 100}})
    ->Unit(benchmark::kMicrosecond);

int
main(int argc, char** argv) {
#ifndef NDEBUG
    std::fprintf(stderr,
                 "marisa_benchmark: built without NDEBUG; timings from "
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
