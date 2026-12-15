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

#include <atomic>
#include <chrono>
#include <future>
#include <gtest/gtest.h>
#include <map>
#include <random>
#include <stdexcept>

#include "exec/operator/query-agg/RowHistogramCache.h"

namespace milvus::exec::histogram {
namespace {

TEST(RowHistogram, ChangedSelectionsAndOwnedStrings) {
    Builder builder(3);
    const std::string embedded("A\0B", 3);
    for (int row = 0; row < 3; ++row) {
        if (row != 1) {
            for (int i = 0; i < 20; ++i) {
                ASSERT_TRUE(builder.Add(std::string(i % 2 ? "" : embedded)));
                ASSERT_TRUE(builder.Add(std::to_string(row)));
            }
        }
        ASSERT_TRUE(builder.EndRow());
    }
    auto h = builder.Finish();
    ASSERT_TRUE(h);
    ASSERT_EQ(h->keys.size(), 4);
    EXPECT_EQ(h->keys[0], embedded);
    std::vector<int64_t> c(4);
    h->AddRow(1, c);
    EXPECT_EQ(c, (std::vector<int64_t>{0, 0, 0, 0}));
    h->AddRow(2, c);
    EXPECT_EQ(c, (std::vector<int64_t>{10, 0, 10, 20}));
    h->AddRow(0, c);
    EXPECT_EQ(c, (std::vector<int64_t>{20, 20, 20, 20}));
}

TEST(RowHistogram, CompareWithUncompressedCounts) {
    std::mt19937 rng(101);
    std::vector<std::vector<std::string>> input(400);
    Builder b(input.size());
    for (auto& row : input) {
        auto first = rng() % 100;
        int size = rng() % 200;
        for (int j = 0; j < size; ++j) {
            auto label = std::to_string(first + rng() % 5);
            row.push_back(label);
            ASSERT_TRUE(b.Add(label));
        }
        ASSERT_TRUE(b.EndRow());
    }
    auto h = b.Finish();
    ASSERT_TRUE(h);
    for (int filter = 0; filter < 25; ++filter) {
        std::map<std::string, int64_t> reference, actual;
        std::vector<bool> excluded(input.size(), true);
        for (size_t row = 0; row < input.size(); ++row) {
            if (rng() % 25 < static_cast<unsigned>(filter)) {
                for (const auto& v : input[row]) {
                    ++reference[v];
                }
                excluded[row] = false;
            }
        }
        auto counts = SumRows(*h, excluded, [] {});
        for (size_t i = 0; i < counts.size(); ++i) {
            if (counts[i]) {
                actual[h->keys[i]] = counts[i];
            }
        }
        EXPECT_EQ(actual, reference);
    }
}

TEST(RowHistogram, DenseRowsAndOverflow) {
    constexpr size_t rows = 180000;
    Builder b(rows);
    for (size_t i = 0; i < rows; ++i) {
        for (int j = 0; j < 4; ++j) {
            for (const auto* s : {"a", "b", "c", "d", "e"}) {
                ASSERT_TRUE(b.Add(s));
            }
        }
        ASSERT_TRUE(b.EndRow());
    }
    auto h = b.Finish();
    ASSERT_TRUE(h);
    ASSERT_LT(h->Bytes(), Builder::kMaxBytes);
    std::vector<int64_t> counts(5);
    h->AddRow(rows - 1, counts);
    EXPECT_EQ(counts, (std::vector<int64_t>{4, 4, 4, 4, 4}));

    Builder big(2);
    for (int i = 0; i < 150000; ++i) {
        ASSERT_TRUE(big.Add("same"));
    }
    ASSERT_TRUE(big.EndRow());
    ASSERT_TRUE(big.Add("same"));
    ASSERT_TRUE(big.EndRow());
    auto overflow = big.Finish();
    ASSERT_TRUE(overflow);
    std::vector<int64_t> total(1);
    overflow->AddRow(0, total);
    EXPECT_EQ(total[0], 150000);
    overflow->AddRow(1, total);
    EXPECT_EQ(total[0], 150001);
}

TEST(RowHistogram, RejectedRowIsNotCountedTwice) {
    Builder b(3);
    ASSERT_TRUE(b.Add("0"));
    ASSERT_TRUE(b.EndRow());
    ASSERT_TRUE(b.EndRow());
    for (size_t i = 0; i < Builder::kMaxKeys; ++i) {
        ASSERT_TRUE(b.Add(std::to_string(i)));
    }
    ASSERT_FALSE(b.Add("over"));
    auto prefix = b.TakeCompletedRows();
    ASSERT_EQ(prefix->ends.size(), 2);
    ASSERT_EQ(prefix->entries.size(), 1);
    std::vector<int64_t> counts(prefix->keys.size());
    prefix->AddRow(0, counts);
    prefix->AddRow(1, counts);
    EXPECT_EQ(counts[0], 1);
}

TEST(RowHistogram, RejectLargeOrUnhelpfulSummaries) {
    Builder empty(2);
    ASSERT_TRUE(empty.EndRow());
    ASSERT_TRUE(empty.EndRow());
    EXPECT_FALSE(empty.Finish());
    Builder sparse(1);
    ASSERT_TRUE(sparse.Add("x"));
    ASSERT_TRUE(sparse.EndRow());
    EXPECT_FALSE(sparse.Finish());
    Builder many(1);
    for (size_t i = 0; i < Builder::kMaxKeys; ++i) {
        ASSERT_TRUE(many.Add(std::to_string(i)));
    }
    EXPECT_FALSE(many.Add("over"));
}

TEST(RowHistogram, RepeatedKeysDoNotConsumeDictionaryBudget) {
    Builder builder(2);
    // Leave less than one additional key's worth of space.
    std::string key(60000, 'x');
    for (int i = 0; i < 34; ++i) {
        key[0] = static_cast<char>(i);
        ASSERT_TRUE(builder.Add(key));
    }
    for (int i = 0; i < 128; ++i) {
        ASSERT_TRUE(builder.Add(key));
    }
    ASSERT_TRUE(builder.EndRow());
    key[0] = 'z';
    EXPECT_FALSE(builder.Add(key));
    auto prefix = builder.TakeCompletedRows();
    ASSERT_EQ(prefix->keys.size(), 34);
    EXPECT_EQ(prefix->entries.back().count, 129);
}

TEST(RowHistogram, SamplesMultipleRegions) {
    auto probe = [](bool skew, int labels, int rows) {
        return WorthBuilding(rows, [&](int64_t begin, int64_t end, Builder& b) {
            for (auto i = begin; i < end; ++i) {
                const auto unique = skew && i >= rows * 2 / 3 ? 256 : labels;
                for (int j = 0; j < 256; ++j) {
                    if (!b.Add(std::to_string(j % unique))) {
                        return false;
                    }
                }
                if (!b.EndRow()) {
                    return false;
                }
            }
            return true;
        });
    };
    EXPECT_TRUE(probe(false, 5, 180000));
    EXPECT_TRUE(probe(false, 5, 16));
    EXPECT_FALSE(probe(false, 256, 16));
    EXPECT_FALSE(probe(false, 5, 0));
    EXPECT_FALSE(probe(false, 256, 8192));
    EXPECT_FALSE(probe(true, 5, 8192));
    EXPECT_FALSE(probe(false, 48, 180000));
}

struct TestMemory final : Memory {
    std::atomic<int64_t> loading{0};
    std::atomic<int64_t> loaded{0};
    std::atomic<int> attempts{0};
    bool allow = true;

    bool
    Reserve(size_t bytes) override {
        ++attempts;
        if (allow) {
            loading += bytes;
        }
        return allow;
    }
    void
    Release(size_t bytes) override {
        loading -= bytes;
    }
    void
    Charge(size_t bytes) override {
        loaded += bytes;
    }
    void
    Refund(size_t bytes) override {
        loaded -= bytes;
    }
};

using Path = Cache::Path;

bool
Admit() {
    return true;
}

Cache::Build
BuildRows() {
    Builder b(2);
    for (int row = 0; row < 2; ++row) {
        for (int i = 0; i < 16; ++i) {
            b.Add(row ? "x" : "y");
        }
        b.EndRow();
    }
    return {b.Finish(), true};
}

TEST(RowHistogram, FailedProbePreservesResidentEntryUnderPressure) {
    auto memory = std::make_shared<TestMemory>();
    // There is only enough space for a single build. Even one additional
    // reservation would evict the first value.
    Cache cache(Cache::kReservation, memory);
    auto owner = std::make_shared<int>(1);
    Cache::Key resident{owner, owner, 1, 2};
    Cache::Key distinct{owner, owner, 2, 8192};
    auto check = [] {};
    ASSERT_EQ(cache.Get(resident, true, Admit, BuildRows, check).path,
              Path::Built);
    const auto bytes = memory->loaded.load();
    ASSERT_GT(bytes, 0);

    int probes = 0;
    auto probe = [&] {
        ++probes;
        return WorthBuilding(
            distinct.rows, [](int64_t first, int64_t end, Builder& b) {
                for (auto row = first; row < end; ++row) {
                    for (int i = 0; i < 400; i += SampleStride(400)) {
                        if (!b.Add(std::to_string((row + i) % 400))) {
                            return false;
                        }
                    }
                    if (!b.EndRow()) {
                        return false;
                    }
                }
                return true;
            });
    };
    EXPECT_EQ(cache.Get(distinct, true, probe, BuildRows, check).path,
              Path::Rejected);
    EXPECT_EQ(cache.Get(distinct, true, probe, BuildRows, check).path,
              Path::Skip);
    EXPECT_EQ(probes, 1);
    EXPECT_EQ(memory->attempts.load(), 1);
    EXPECT_EQ(memory->loaded.load(), bytes);
    EXPECT_EQ(cache.Get(resident, false, Admit, BuildRows, check).path,
              Path::Hit);
}

TEST(RowHistogram, NegativeEntriesNeverDisplaceAResidentHistogram) {
    auto memory = std::make_shared<TestMemory>();
    Cache cache(Cache::kReservation, memory);
    auto owner = std::make_shared<int>(1);
    Cache::Key active{owner, owner, 1, 2};
    auto check = [] {};
    auto reject = [] { return false; };
    ASSERT_EQ(cache.Get(active, true, Admit, BuildRows, check).path,
              Path::Built);
    for (int i = 2; i <= 600; ++i) {
        EXPECT_EQ(
            cache.Get({owner, owner, i, 2}, true, reject, BuildRows, check)
                .path,
            Path::Rejected);
    }
    EXPECT_EQ(cache.Get(active, false, Admit, BuildRows, check).path,
              Path::Hit);
    EXPECT_EQ(memory->attempts.load(), 1);
}

TEST(RowHistogram, CancelledProbeCanRetry) {
    auto memory = std::make_shared<TestMemory>();
    Cache cache(Cache::kReservation, memory);
    auto owner = std::make_shared<int>(1);
    Cache::Key key{owner, owner, 1, 2};
    auto fail = []() -> bool { throw std::runtime_error("cancelled"); };
    EXPECT_THROW(cache.Get(key, true, fail, BuildRows, [] {}),
                 std::runtime_error);
    EXPECT_EQ(memory->attempts.load(), 0);
    EXPECT_EQ(cache.Get(key, true, Admit, BuildRows, [] {}).path, Path::Built);
}

TEST(RowHistogram, RejectedPrefixResumesAtFirstUnfinishedParent) {
    Builder builder(4);
    ASSERT_TRUE(builder.Add("hidden"));
    ASSERT_TRUE(builder.EndRow());
    ASSERT_TRUE(builder.Add("a"));
    ASSERT_TRUE(builder.Add("a"));
    ASSERT_TRUE(builder.EndRow());
    ASSERT_TRUE(builder.Add("a"));
    ASSERT_FALSE(builder.Add(std::string(Builder::kMaxBytes / 4 + 1, 'x')));
    auto prefix = builder.TakeCompletedRows();
    ASSERT_EQ(prefix->ends.size(), 2);
    std::vector<bool> excluded{true, false, false, false};
    Counts counts;
    counts.Merge(prefix->keys, SumRows(*prefix, excluded, [] {}));
    // Re-read the *entire* unfinished parent, followed by a new group.
    EXPECT_FALSE(counts.Add("a"));
    EXPECT_TRUE(counts.Add("b"));
    EXPECT_FALSE(counts.Add("b"));
    EXPECT_EQ(counts.dict.keys, (std::deque<std::string>{"a", "b"}));
    EXPECT_EQ(counts.values, (std::vector<int64_t>{3, 2}));
}

TEST(RowHistogram, RejectionIsSpecificToTheGenerationAndPrefixIsPrivate) {
    auto memory = std::make_shared<TestMemory>();
    Cache cache(Cache::kReservation, memory);
    auto a = std::make_shared<int>(1);
    auto b = std::make_shared<int>(2);
    Cache::Key key{a, b, 1, 2};
    auto check = []() {};
    {
        auto r = cache.Get(
            key,
            true,
            Admit,
            []() {
                return Cache::Build{BuildRows().rows, false};
            },
            check);
        EXPECT_EQ(r.path, Path::Rejected);
        ASSERT_TRUE(r.rows);
        EXPECT_GT(memory->loaded.load(), 0);
        for (int i = 0; i < 30; ++i) {
            auto next = cache.Get(key, true, Admit, BuildRows, check);
            EXPECT_EQ(next.path, Path::Skip);
            EXPECT_FALSE(next.rows);
        }
        EXPECT_EQ(memory->attempts.load(), 1);
    }
    EXPECT_EQ(memory->loaded.load(), 0);
    EXPECT_EQ(cache.Get({a, b, 2, 2}, false, Admit, BuildRows, check).path,
              Path::Scan);
    EXPECT_EQ(cache.Get({a, b, 2, 2}, true, Admit, BuildRows, check).path,
              Path::Built);
    EXPECT_EQ(cache.Get({b, a, 1, 2}, true, Admit, BuildRows, check).path,
              Path::Built);
    EXPECT_EQ(cache.Get({a, b, 1, 3}, true, Admit, BuildRows, check).path,
              Path::Built);
}

TEST(RowHistogram, PressureAndExceptionsDoNotPoisonCache) {
    auto memory = std::make_shared<TestMemory>();
    auto a = std::make_shared<int>(0);
    Cache::Key key{a, a, 1, 2};
    Cache cache(Cache::kReservation, memory);
    auto check = []() {};
    memory->allow = false;
    EXPECT_EQ(cache.Get(key, true, Admit, BuildRows, check).path,
              Path::Pressure);
    EXPECT_EQ(memory->loading.load(), 0);
    memory->allow = true;
    auto fail = []() -> Cache::Build { throw std::runtime_error("cancelled"); };
    EXPECT_THROW(cache.Get(key, true, Admit, fail, check), std::runtime_error);
    EXPECT_EQ(memory->loading.load(), 0);
    EXPECT_EQ(memory->loaded.load(), 0);
    auto built = cache.Get(key, true, Admit, BuildRows, check);
    ASSERT_TRUE(built.rows);
    EXPECT_EQ(built.path, Path::Built);
    EXPECT_EQ(memory->attempts.load(), 3);
    EXPECT_EQ(memory->loading.load(), 0);
    EXPECT_EQ(memory->loaded.load(), built.rows->Bytes());
    EXPECT_EQ(cache.Get(key, false, Admit, BuildRows, check).path, Path::Hit);
}

TEST(RowHistogram, PinnedReadersHoldBudgetUntilFinalRelease) {
    auto memory = std::make_shared<TestMemory>();
    auto a = std::make_shared<int>(1), b = std::make_shared<int>(2);
    Cache::Summary reader;
    auto check = []() {};
    {
        Cache cache(Cache::kReservation, memory);
        reader = cache.Get({a, a, 1, 2}, true, Admit, BuildRows, check).rows;
        ASSERT_TRUE(reader);
        EXPECT_EQ(cache.Get({b, b, 1, 2}, true, Admit, BuildRows, check).path,
                  Path::Pressure);
        a.reset();
        EXPECT_EQ(cache.Get({b, b, 1, 2}, true, Admit, BuildRows, check).path,
                  Path::Pressure);
        EXPECT_EQ(memory->loaded.load(), reader->Bytes());
        reader.reset();
        EXPECT_EQ(memory->loaded.load(), 0);
        reader = cache.Get({b, b, 1, 2}, true, Admit, BuildRows, check).rows;
        ASSERT_TRUE(reader);
    }
    EXPECT_EQ(memory->loaded.load(), reader->Bytes());
    reader.reset();
    EXPECT_EQ(memory->loaded.load(), 0);
}

TEST(RowHistogram, EvictionSkipsPinnedEntries) {
    auto memory = std::make_shared<TestMemory>();
    auto owner = std::make_shared<int>(1);
    const auto bytes = BuildRows().rows->Bytes();
    Cache cache(Cache::kReservation + bytes, memory);
    Cache::Key first{owner, owner, 1, 2};
    Cache::Key second{owner, owner, 2, 2};
    auto check = [] {};
    auto pinned = cache.Get(first, true, Admit, BuildRows, check).rows;
    ASSERT_TRUE(pinned);
    ASSERT_EQ(cache.Get(second, true, Admit, BuildRows, check).path,
              Path::Built);
    auto third = [&] {
        return cache.Get({owner, owner, 3, 2}, true, Admit, BuildRows, check);
    };
    // Both values are pinned, so no reservation can be made.
    auto reader = cache.Get(second, false, Admit, BuildRows, check).rows;
    ASSERT_TRUE(reader);
    EXPECT_EQ(third().path, Path::Pressure);
    EXPECT_EQ(memory->loading.load(), 0);
    EXPECT_EQ(memory->loaded.load(), 2 * static_cast<int64_t>(bytes));
    reader.reset();
    EXPECT_EQ(third().path, Path::Built);
    EXPECT_EQ(cache.Get(first, false, Admit, BuildRows, check).path, Path::Hit);
}

TEST(RowHistogram, ConcurrentReadersShareOneBuildAndCanCancel) {
    auto memory = std::make_shared<TestMemory>();
    Cache cache(Cache::kReservation, memory);
    auto a = std::make_shared<int>(1);
    Cache::Key key{a, a, 1, 2};
    std::promise<void> entered, release;
    auto proceed = release.get_future().share();
    auto builder = std::async(std::launch::async, [&]() {
        return cache.Get(
            key,
            true,
            Admit,
            [&]() {
                entered.set_value();
                EXPECT_EQ(proceed.wait_for(std::chrono::seconds(30)),
                          std::future_status::ready);
                return BuildRows();
            },
            []() {});
    });
    ASSERT_EQ(entered.get_future().wait_for(std::chrono::seconds(10)),
              std::future_status::ready);
    EXPECT_EQ(memory->loading.load(), Cache::kReservation);
    EXPECT_EQ(cache.Get(key, false, Admit, BuildRows, []() {}).path,
              Path::Scan);
    EXPECT_THROW(cache.Get(key,
                           true,
                           Admit,
                           BuildRows,
                           []() { throw std::runtime_error("cancelled"); }),
                 std::runtime_error);
    std::vector<std::future<Cache::Result>> readers;
    std::atomic<int> waiting{0};
    std::promise<void> joined;
    for (int i = 0; i < 7; ++i) {
        readers.push_back(std::async(std::launch::async, [&]() {
            bool ready = false;
            return cache.Get(key, true, Admit, BuildRows, [&]() {
                if (!ready) {
                    ready = true;
                    if (++waiting == 7) {
                        joined.set_value();
                    }
                }
            });
        }));
    }
    EXPECT_EQ(joined.get_future().wait_for(std::chrono::seconds(10)),
              std::future_status::ready);
    release.set_value();
    auto first = builder.get();
    EXPECT_EQ(first.path, Path::Built);
    for (auto& f : readers) {
        auto result = f.get();
        EXPECT_EQ(result.path, Path::Joined);
        EXPECT_EQ(result.rows, first.rows);
    }
    EXPECT_EQ(memory->attempts.load(), 1);
    EXPECT_EQ(memory->loading.load(), 0);
}

}  // namespace
}  // namespace milvus::exec::histogram
