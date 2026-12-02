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

// Static INT64 kernel benchmark; this does not measure Growing integration.
// Raw baselines use the same bitmap range primitive and small-IN SIMD helper
// as BinaryRangeExpr and TermExpr. Both sides allocate result and validity
// bitmaps; index construction, oracle checks and term creation are untimed.
// Sorted In() includes the membership helper's per-call term copy/sort/unique;
// raw IN receives pre-sorted terms, as TermExpr does after plan preparation.
// Usage: growing_scalar_index_benchmark [--check-only]
// CSV: 4 row counts x 2 cardinalities x 3 predicates. Times are microseconds.

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <functional>
#include <iomanip>
#include <iostream>
#include <limits>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "exec/expression/SimdFilter.h"
#include "index/growing/SortedArrayGrowingIndex.h"

namespace {
using Bitmap = milvus::CustomBitset;
using Kernel = milvus::index::SortedArraySnapshot;
using Op = milvus::bitset::CompareOpType;
using Batch = milvus::index::ScalarBuildBatch<int64_t>;
using Input = milvus::index::ScalarBuildInput<int64_t>;
using Clock = std::chrono::steady_clock;

void
Check(bool ok, const char* message) {
    if (!ok) {
        std::cerr << "FAIL: " << message << '\n';
        std::exit(1);
    }
}

template <typename Predicate>
void
CheckRows(const Bitmap& result,
          std::span<const int64_t> values,
          const Bitmap& valid,
          Predicate predicate) {
    Check(result.size() == values.size(), "bitmap length");
    for (size_t i = 0; i < values.size(); ++i) {
        Check(result[i] == (valid[i] && predicate(values[i])),
              "bitmap differs from scalar oracle");
    }
}

void
CheckDataset(const std::vector<int64_t>& values, const Bitmap& valid) {
    // Splitting at an unaligned row verifies batch-local validity offsets.
    const size_t split = std::min(size_t{3}, values.size());
    const auto view = milvus::ValidityView::FromPacked(
        reinterpret_cast<const uint8_t*>(valid.data()));
    const std::span<const int64_t> all(values);
    const std::array<Batch, 3> batches{
        {{all.first(split), view},
         {{}, {}},
         {all.subspan(split), view.Subview(split)}}};
    Kernel index(Input{batches});
    Check(index.Count() == values.size(), "row count");
    const auto not_null = index.IsNotNull();
    const auto is_null = index.IsNull();
    for (size_t i = 0; i < values.size(); ++i) {
        Check(not_null[i] == valid[i] && is_null[i] != valid[i],
              "NULL validity");
    }
    const std::vector<int64_t> keys{std::numeric_limits<int64_t>::min(),
                                    -2,
                                    -1,
                                    0,
                                    1,
                                    2,
                                    std::numeric_limits<int64_t>::max()};
    for (const auto value : keys) {
        for (auto op : {Op::EQ, Op::NE, Op::LT, Op::LE, Op::GT, Op::GE}) {
            CheckRows(index.Range(value, op), values, valid, [&](int64_t v) {
                switch (op) {
                    case Op::EQ:
                        return v == value;
                    case Op::NE:
                        return v != value;
                    case Op::LT:
                        return v < value;
                    case Op::LE:
                        return v <= value;
                    case Op::GT:
                        return v > value;
                    case Op::GE:
                        return v >= value;
                }
                return false;
            });
        }
        for (const auto hi : keys) {
            for (bool lo_inc : {false, true}) {
                for (bool hi_inc : {false, true}) {
                    CheckRows(index.Range(value, lo_inc, hi, hi_inc),
                              values,
                              valid,
                              [&](int64_t v) {
                                  return (lo_inc ? v >= value : v > value) &&
                                         (hi_inc ? v <= hi : v < hi);
                              });
                }
            }
        }
    }
    for (auto terms :
         {std::vector<int64_t>{}, std::vector<int64_t>{2, -1, 2, 0}, keys}) {
        const auto contains = [&](int64_t v) {
            return std::find(terms.begin(), terms.end(), v) != terms.end();
        };
        CheckRows(
            index.In(terms.size(), terms.data()), values, valid, contains);
        CheckRows(index.NotIn(terms.size(), terms.data()),
                  values,
                  valid,
                  [&](int64_t v) { return !contains(v); });
    }
}

void
CheckCorrectness() {
    for (const size_t rows : {0, 1, 2, 63, 64, 65, 127, 129, 1001}) {
        std::vector<int64_t> values(rows);
        for (size_t i = 0; i < rows; ++i) {
            values[i] = static_cast<int64_t>(i % 7) - 3;
        }
        if (rows > 1) {
            values[0] = std::numeric_limits<int64_t>::min();
            values[1] = std::numeric_limits<int64_t>::max();
        }
        for (int mode = 0; mode < 3; ++mode) {
            Bitmap valid(rows, mode != 0);
            if (mode == 2) {
                for (size_t i = 0; i < rows; i += 3) valid.reset(i);
            }
            CheckDataset(values, valid);
        }
    }
    std::cerr << "PASS: NULL, empty, duplicate IN, signed extremes, range "
                 "boundaries, split batches and bitmap tails\n";
}

struct Evaluation {
    Bitmap result;
    Bitmap validity;
};

// Escape the actual bitmap memory, not only its size. No counting or hashing
// of results in the timing loop and no per-call clock reads.
void
Consume(const Evaluation& value) {
    asm volatile(""
                 :
                 : "r"(value.result.data()), "r"(value.validity.data())
                 : "memory");
}

struct Timing {
    double wall_us;
    double cpu_us;
};

template <typename F>
Timing
Measure(F& fn, size_t iterations) {
    const auto cpu_start = std::clock();
    const auto start = Clock::now();
    for (size_t i = 0; i < iterations; ++i) Consume(fn());
    const auto end = Clock::now();
    const auto cpu_end = std::clock();
    return {std::chrono::duration<double, std::micro>(end - start).count() /
                iterations,
            1e6 * (cpu_end - cpu_start) / CLOCKS_PER_SEC / iterations};
}

template <typename F>
size_t
Calibrate(F& fn) {
    for (int i = 0; i < 128; ++i) Consume(fn());
    size_t iterations = 1;
    while (Measure(fn, iterations).wall_us * iterations < 20000) {
        iterations *= 2;
    }
    return iterations;
}

double
Median(std::vector<double> values) {
    std::sort(values.begin(), values.end());
    return values[values.size() / 2];
}

template <typename A, typename B>
std::pair<Timing, Timing>
MeasurePair(A sorted, B raw) {
    const size_t sorted_n = Calibrate(sorted), raw_n = Calibrate(raw);
    std::vector<double> sorted_wall, sorted_cpu, raw_wall, raw_cpu;
    for (int trial = 0; trial < 9; ++trial) {
        Timing a, b;
        if (trial % 2 == 0) {
            a = Measure(sorted, sorted_n);
            b = Measure(raw, raw_n);
        } else {
            b = Measure(raw, raw_n);
            a = Measure(sorted, sorted_n);
        }
        sorted_wall.push_back(a.wall_us);
        sorted_cpu.push_back(a.cpu_us);
        raw_wall.push_back(b.wall_us);
        raw_cpu.push_back(b.cpu_us);
    }
    return {{Median(sorted_wall), Median(sorted_cpu)},
            {Median(raw_wall), Median(raw_cpu)}};
}

void
Run(size_t rows, size_t distinct) {
    std::vector<int64_t> values(rows);
    for (size_t i = 0; i < rows; ++i) values[i] = i % distinct;
    std::mt19937_64 rng(20261201 + rows + distinct);
    std::shuffle(values.begin(), values.end(), rng);
    const Batch batch{values, {}};
    const Input input{{&batch, 1}};
    std::vector<double> build_us;
    for (int trial = 0; trial < 10; ++trial) {
        const auto start = Clock::now();
        Kernel built(input);
        const auto end = Clock::now();
        if (trial != 0) {
            build_us.push_back(
                std::chrono::duration<double, std::micro>(end - start).count());
        }
        Check(built.Count() == rows, "build row count");
    }
    Kernel index(input);
    Bitmap valid(rows, true);
    std::vector<int64_t> terms;
    for (int64_t i = 0; i < 8; ++i) terms.push_back(i * distinct / 8);
    Check(terms.size() <= milvus::exec::simdLaneCount<int64_t>() * 8,
          "IN8 must use production SIMD path");
    for (int query = 0; query < 3; ++query) {
        const char* name = query == 0   ? "in8"
                           : query == 1 ? "range10"
                                        : "range90";
        const int64_t hi = distinct * (query == 1 ? 1 : 9) / 10;
        auto sorted = [&]() -> Evaluation {
            auto result = query == 0 ? index.In(terms.size(), terms.data())
                                     : index.Range(0, true, hi, false);
            return {std::move(result), index.IsNotNull()};
        };
        auto raw = [&]() -> Evaluation {
            Bitmap result(rows, false);
            if (query == 0) {
                milvus::exec::simdFilterChunk<int64_t>(
                    values.data(),
                    static_cast<int>(rows),
                    reinterpret_cast<uint8_t*>(result.data()),
                    terms.data(),
                    static_cast<int>(terms.size()));
            } else {
                result.inplace_within_range_val(
                    int64_t{0},
                    hi,
                    values.data(),
                    rows,
                    milvus::bitset::RangeType::IncExc);
            }
            return {std::move(result), valid.clone()};
        };
        const auto predicate = [&](int64_t v) {
            return query == 0
                       ? std::binary_search(terms.begin(), terms.end(), v)
                       : v >= 0 && v < hi;
        };
        auto a = sorted(), b = raw();
        CheckRows(a.result, values, valid, predicate);
        CheckRows(b.result, values, valid, predicate);
        for (size_t i = 0; i < rows; ++i) {
            Check(a.validity[i] && b.validity[i], "benchmark validity");
        }
        auto [s, r] = MeasurePair(sorted, raw);
        std::cout << rows << ',' << distinct << ',' << name << ','
                  << a.result.count() << ',' << Median(build_us) << ','
                  << Kernel::EntryBytes() << ',' << index.MemoryUsage() << ','
                  << values.capacity() * sizeof(int64_t) << ',' << r.wall_us
                  << ',' << s.wall_us << ',' << r.wall_us / s.wall_us << ','
                  << r.cpu_us << ',' << s.cpu_us << '\n';
    }
}
}  // namespace

int
main(int argc, char** argv) {
    CheckCorrectness();
    if (argc == 2 && std::string(argv[1]) == "--check-only")
        return 0;
    Check(argc == 1, "usage: growing_scalar_index_benchmark [--check-only]");
    std::cerr << "INT64 SIMD lanes: " << milvus::exec::simdLaneCount<int64_t>()
              << "; 9 alternating warmed trials; process CPU time\n";
    std::cout << std::fixed << std::setprecision(3)
              << "rows,distinct,query,matches,build_us,entry_bytes,index_bytes,"
                 "raw_value_bytes,raw_us,sorted_us,speedup,raw_cpu_us,sorted_"
                 "cpu_us\n";
    for (size_t rows : {5000, 10000, 50000, 100000}) {
        for (size_t distinct : {size_t{1000}, rows}) Run(rows, distinct);
    }
}
