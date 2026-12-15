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

#include "exec/expression/GrowingJsonPathCache.h"
#include <gtest/gtest.h>
#include "common/Json.h"
#include <array>
#include <thread>
#include <vector>

namespace milvus::exec {
TEST(GrowingJsonPathCacheTest, HolesAndDuplicateOffsets) {
    GrowingJsonPathCache cache;
    cache.Configure(true, 1 << 20, std::chrono::seconds(300));
    auto path = cache.Acquire(1, 100, "/age");
    ASSERT_NE(path, nullptr);
    std::array<int32_t, 4> offsets{4097, 2, 4097, 0};
    std::array<CachedJsonNumber, 4> values{
        CachedJsonNumber::Signed(42),
        CachedJsonNumber{0, CachedJsonNumber::Kind::Invalid},
        CachedJsonNumber::Signed(42),
        CachedJsonNumber{}};
    GrowingJsonPathCache::PutBatch(path, 0, offsets.data(), values);
    std::array<CachedJsonNumber, 4> read{};
    GrowingJsonPathCache::GetBatch(path, 0, offsets.data(), read);
    EXPECT_EQ(read[0].get_int64(), 42);
    EXPECT_EQ(read[1].kind, CachedJsonNumber::Kind::Invalid);
    EXPECT_EQ(read[2].get_int64(), 42);
    EXPECT_EQ(read[3].kind, CachedJsonNumber::Kind::Unknown);
    std::array<CachedJsonNumber, 1> absent{};
    GrowingJsonPathCache::GetBatch(path, 4096, nullptr, absent);
    EXPECT_EQ(absent[0].kind, CachedJsonNumber::Kind::Unknown);
}

TEST(GrowingJsonPathCacheTest, PreservesNumericKindsAndPublishedCells) {
    GrowingJsonPathCache cache;
    cache.Configure(true, 1 << 20, std::chrono::seconds(300));
    auto path = cache.Acquire(1, 100, "/age");
    std::array<CachedJsonNumber, 4> values{
        CachedJsonNumber::Signed(9007199254740993LL),
        CachedJsonNumber::Unsigned(UINT64_MAX),
        CachedJsonNumber::Floating(1.5),
        CachedJsonNumber::Signed(INT64_MIN)};
    GrowingJsonPathCache::PutBatch(path, 0, nullptr, values);
    auto overwrite = values;
    overwrite[0] = CachedJsonNumber::Signed(0);
    GrowingJsonPathCache::PutBatch(path, 0, nullptr, overwrite);
    std::array<CachedJsonNumber, 4> read{};
    GrowingJsonPathCache::GetBatch(path, 0, nullptr, read);
    EXPECT_EQ(read[0].get_int64(), 9007199254740993LL);
    EXPECT_EQ(read[1].kind, CachedJsonNumber::Kind::Uint64);
    EXPECT_EQ(read[1].get_uint64(), UINT64_MAX);
    EXPECT_EQ(read[2].kind, CachedJsonNumber::Kind::Double);
    EXPECT_EQ(read[2].get_double(), 1.5);
    EXPECT_EQ(read[3].get_int64(), INT64_MIN);
}

TEST(GrowingJsonPathCacheTest, IdentityAndPinnedRetirement) {
    GrowingJsonPathCache cache;
    cache.Configure(true, 1 << 20, std::chrono::seconds(300));
    auto old = cache.Acquire(1, 100, "/age");
    std::array<CachedJsonNumber, 1> value{CachedJsonNumber::Signed(15)};
    GrowingJsonPathCache::PutBatch(old, 0, nullptr, value);
    auto read = [&](const auto& path, int64_t start = 0) {
        std::array<CachedJsonNumber, 1> result{};
        GrowingJsonPathCache::GetBatch(path, start, nullptr, result);
        return result[0];
    };
    EXPECT_EQ(read(cache.Acquire(2, 100, "/age")).kind,
              CachedJsonNumber::Kind::Unknown);
    EXPECT_EQ(read(cache.Acquire(1, 101, "/age")).kind,
              CachedJsonNumber::Kind::Unknown);
    EXPECT_EQ(read(cache.Acquire(1, 100, "/other")).kind,
              CachedJsonNumber::Kind::Unknown);
    cache.RemoveSegment(1);
    EXPECT_GT(cache.MemoryUsage(), 0);
    EXPECT_EQ(read(old).get_int64(), 15);
    GrowingJsonPathCache::PutBatch(old, 4096, nullptr, value);
    EXPECT_EQ(read(old, 4096).kind, CachedJsonNumber::Kind::Unknown);
    EXPECT_EQ(read(cache.Acquire(1, 100, "/age")).kind,
              CachedJsonNumber::Kind::Unknown);
    cache.Configure(false, 1 << 20, std::chrono::seconds(300));
    EXPECT_GT(cache.MemoryUsage(), 0);  // Old pin still owns its allocation.
    old.reset();
    EXPECT_EQ(cache.MemoryUsage(), 0);
    EXPECT_EQ(cache.Acquire(1, 100, "/age"), nullptr);
}

TEST(GrowingJsonPathCacheTest, BudgetRejectsBlocksAndRefunds) {
    GrowingJsonPathCache cache;
    cache.Configure(true, 4096, std::chrono::seconds(300));
    auto path = cache.Acquire(1, 100, "/age");
    ASSERT_NE(path, nullptr);
    const auto metadata = cache.MemoryUsage();
    std::array<CachedJsonNumber, 1> value{CachedJsonNumber::Signed(15)};
    GrowingJsonPathCache::PutBatch(path, 1000000000, nullptr, value);
    std::array<CachedJsonNumber, 1> result{};
    GrowingJsonPathCache::GetBatch(path, 1000000000, nullptr, result);
    EXPECT_EQ(result[0].kind, CachedJsonNumber::Kind::Unknown);
    EXPECT_EQ(cache.MemoryUsage(), metadata);
    cache.RemoveSegment(1);
    path.reset();
    EXPECT_EQ(cache.MemoryUsage(), 0);
}

TEST(GrowingJsonPathCacheTest, ConcurrentSameAndDifferentSlots) {
    GrowingJsonPathCache cache;
    cache.Configure(true, 1 << 20, std::chrono::seconds(300));
    auto path = cache.Acquire(1, 100, "/age");
    std::vector<std::thread> writers;
    for (int t = 0; t < 4; ++t) {
        writers.emplace_back([&, t] {
            for (int i = 0; i < 200; ++i) {
                std::array<int32_t, 2> offsets{0, 4096 + t * 200 + i};
                std::array<CachedJsonNumber, 2> values{
                    CachedJsonNumber::Signed(42), CachedJsonNumber::Signed(i)};
                GrowingJsonPathCache::PutBatch(path, 0, offsets.data(), values);
                std::array<CachedJsonNumber, 2> result{};
                GrowingJsonPathCache::GetBatch(path, 0, offsets.data(), result);
                EXPECT_EQ(result[0].get_int64(), 42);
                EXPECT_EQ(result[1].get_int64(), i);
            }
        });
    }
    for (auto& writer : writers) writer.join();
}

TEST(GrowingJsonPathCacheTest, IdleExpiryDoesNotRenewOnFill) {
    GrowingJsonPathCache cache;
    cache.Configure(true, 1 << 20, std::chrono::seconds(1));
    auto path = cache.Acquire(1, 100, "/age");
    std::array<CachedJsonNumber, 1> value{CachedJsonNumber::Signed(15)};
    GrowingJsonPathCache::PutBatch(path, 0, nullptr, value);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    GrowingJsonPathCache::PutBatch(path, 1, nullptr, value);
    auto replacement = cache.Acquire(1, 100, "/age");
    EXPECT_NE(path, replacement);
    std::array<CachedJsonNumber, 1> result{};
    GrowingJsonPathCache::GetBatch(replacement, 0, nullptr, result);
    EXPECT_EQ(result[0].kind, CachedJsonNumber::Kind::Unknown);
    path.reset();
    replacement.reset();
    for (int i = 0; i < 30 && cache.MemoryUsage() != 0; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_EQ(cache.MemoryUsage(),
              0);  // Idle workload is reclaimed without another query.
}

TEST(GrowingJsonPathCacheTest, WarmReadDoesNotReparseAndMissStillThrows) {
    auto& cache = GrowingJsonPathCache::Instance();
    cache.Configure(true, 1 << 20, std::chrono::seconds(300));
    Json good(simdjson::padded_string(std::string(R"({"age":15})")));
    Json broken(
        simdjson::padded_string(std::string("{\"age\":\"unterminated")));
    {
        GrowingJsonPathCache::Batch cold(true, 99, 100, "/age", 0, nullptr, 2);
        EXPECT_EQ(cold.Read(0, good, "/age").get_int64(), 15);
        cold.Flush();
    }
    {
        GrowingJsonPathCache::Batch warm(true, 99, 100, "/age", 0, nullptr, 2);
        // Invalid raw bytes prove that a hit does not execute the parser.
        EXPECT_EQ(warm.Read(0, broken, "/age").get_int64(), 15);
        EXPECT_ANY_THROW(warm.Read(1, broken, "/age"));
    }
    cache.Configure(false, 1 << 20, std::chrono::seconds(300));
    EXPECT_EQ(cache.MemoryUsage(), 0);
}
TEST(GrowingJsonPathCacheTest, RejectedAdmissionAndFillKeepRawResults) {
    auto& cache = GrowingJsonPathCache::Instance();
    Json good(simdjson::padded_string(std::string(R"({"age":15})")));
    for (size_t budget : {size_t{1}, size_t{4096}}) {
        cache.Configure(true, budget, std::chrono::seconds(300));
        {
            GrowingJsonPathCache::Batch batch(
                true, 99, 100, "/age", 0, nullptr, 1);
            EXPECT_EQ(batch.Read(0, good, "/age").get_int64(), 15);
            batch.Flush();
        }
        EXPECT_LE(cache.MemoryUsage(), budget);
        cache.RemoveSegment(99);
        EXPECT_EQ(cache.MemoryUsage(), 0);
    }
    cache.Configure(false, 0, std::chrono::seconds(300));
}
}  // namespace milvus::exec
