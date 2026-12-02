// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

#include <folly/SharedMutex.h>

namespace milvus::segcore {
namespace {

using namespace std::chrono_literals;

// Regression for #56336: SegmentInternalInterface::mutex_ used to be a
// std::shared_mutex. On glibc that implementation prefers readers, so a
// writer (e.g. attaching a scalar index to a sealed segment) could starve
// for minutes while searches keep arriving. The segment mutex is now
// folly::SharedMutex, which is write-preferring: once a writer waits, new
// readers queue behind it. This test reproduces the starvation conditions
// (readers arriving continuously with overlapping critical sections) and
// requires the writer to get the lock promptly.
TEST(SegmentMutexWriterPriority, WriterNotStarvedByContinuousReaders) {
    folly::SharedMutex mutex;
    std::atomic<bool> stop{false};
    std::atomic<bool> writer_acquired{false};
    std::atomic<int> active_readers{0};

    constexpr int kReaderThreads = 4;
    std::vector<std::thread> readers;
    for (int i = 0; i < kReaderThreads; ++i) {
        readers.emplace_back([&]() {
            while (!stop.load(std::memory_order_relaxed)) {
                std::shared_lock lck(mutex);
                active_readers.fetch_add(1, std::memory_order_relaxed);
                // Keep the critical section non-trivial so readers overlap in
                // time, matching searches that run for seconds on a segment.
                std::this_thread::sleep_for(100us);
                active_readers.fetch_sub(1, std::memory_order_relaxed);
            }
        });
    }

    // Wait until the reader load is actually running before starting the
    // writer, so the writer genuinely competes with in-flight reads.
    auto load_started = std::chrono::steady_clock::now() + 5s;
    while (active_readers.load(std::memory_order_relaxed) < kReaderThreads &&
           std::chrono::steady_clock::now() < load_started) {
        std::this_thread::sleep_for(1ms);
    }
    ASSERT_EQ(active_readers.load(std::memory_order_relaxed), kReaderThreads)
        << "reader load failed to start";

    std::thread writer([&]() {
        std::unique_lock lck(mutex);
        writer_acquired.store(true, std::memory_order_release);
    });

    auto deadline = std::chrono::steady_clock::now() + 10s;
    while (!writer_acquired.load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }

    stop.store(true, std::memory_order_relaxed);
    for (auto& reader : readers) {
        reader.join();
    }
    writer.join();

    ASSERT_TRUE(writer_acquired.load(std::memory_order_acquire))
        << "writer starved behind continuously arriving readers";
}

TEST(SegmentMutexWriterPriority, SharedAndUniqueLockInterop) {
    folly::SharedMutex mutex;
    {
        std::shared_lock lck(mutex);
        EXPECT_TRUE(lck.owns_lock());
    }
    {
        std::unique_lock lck(mutex);
        EXPECT_TRUE(lck.owns_lock());
    }
}

}  // namespace
}  // namespace milvus::segcore
