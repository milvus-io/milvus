// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <thread>
#include <vector>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/sysmacros.h>
#endif

#include "storage/DaxArena.h"
#include "test_utils/DaxArenaTestPeer.h"
#include "test_utils/TmpPath.h"

namespace milvus::storage {
namespace {

constexpr size_t kPage = DaxArena::kChunkAlignment;

template <typename F>
void
ExpectCode(ErrorCode code, F&& f) {
    try {
        f();
        FAIL() << "expected a typed failure";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), code);
    }
}

TEST(DaxArena, CapacityAlignmentAndCoalescing) {
    auto arena = DaxArenaTestPeer::Create(4 * kPage);
    auto a = arena->Allocate(1);
    auto b = arena->Allocate(kPage + 1);
    auto c = arena->Allocate(kPage);
    EXPECT_EQ(a->Size(), kPage);
    EXPECT_EQ(b->Size(), 2 * kPage);
    EXPECT_EQ(arena->ReservedBytes(), arena->Capacity());
    auto address = a->Data();
    ExpectCode(InsufficientResource, [&] { arena->Allocate(1); });
    a.reset();
    c.reset();
    // Two free pages separated by a live allocation cannot fit two pages.
    ExpectCode(InsufficientResource, [&] { arena->Allocate(2 * kPage); });
    b.reset();
    EXPECT_EQ(arena->ReservedBytes(), 0);
    EXPECT_EQ(arena->Allocate(4 * kPage)->Data(), address);
    ExpectCode(InsufficientResource,
               [&] { arena->Allocate(std::numeric_limits<size_t>::max()); });
    EXPECT_EQ(arena->ReservedBytes(), 0);
    auto empty = arena->Allocate(0);
    EXPECT_EQ(empty->Size(), kPage);
    EXPECT_EQ(arena->ReservedBytes(), kPage);
}

TEST(DaxArena, CapacityErrorsReportAvailableAndContiguousSpace) {
    auto arena = DaxArenaTestPeer::Create(3 * kPage);
    auto a = arena->Allocate(kPage);
    auto b = arena->Allocate(kPage);
    a.reset();
    for (const size_t request : {2 * kPage, 4 * kPage}) {
        try {
            (void)arena->Allocate(request);
            FAIL() << "expected allocation failure";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), InsufficientResource);
            const std::string message(error.what());
            EXPECT_NE(message.find("requested=" + std::to_string(request)),
                      std::string::npos);
            EXPECT_NE(message.find("capacity=12288"), std::string::npos);
            EXPECT_NE(message.find("available=8192"), std::string::npos);
            EXPECT_NE(message.find("largest_free=4096"), std::string::npos);
            EXPECT_NE(message.find(request > arena->Capacity()
                                       ? "request exceeds device capacity"
                                       : "capacity exhausted or fragmented"),
                      std::string::npos);
        }
    }
    EXPECT_EQ(arena->ReservedBytes(), kPage);
}

TEST(DaxArena, AllocationRetainsArena) {
    auto arena = DaxArenaTestPeer::Create(kPage);
    std::weak_ptr<DaxArena> weak = arena;
    auto allocation = arena->Allocate(kPage);
    arena.reset();
    ASSERT_FALSE(weak.expired());
    memset(allocation->Data(), 0x5a, allocation->Size());
    EXPECT_EQ(allocation->Data()[kPage - 1], 0x5a);
    allocation.reset();
    EXPECT_TRUE(weak.expired());
}

TEST(DaxArena, ConcurrentReservationsDoNotOvercommitOrOverlap) {
    constexpr size_t threads = 12;
    auto arena = DaxArenaTestPeer::Create(4 * kPage);
    std::barrier start(static_cast<ptrdiff_t>(threads));
    std::barrier allocated(static_cast<ptrdiff_t>(threads));
    std::atomic<size_t> successes{0}, failures{0}, wrong_codes{0};
    std::vector<std::shared_ptr<DaxAllocation>> allocations(threads);
    std::vector<std::thread> workers;
    for (size_t i = 0; i < threads; ++i) {
        workers.emplace_back([&, i] {
            start.arrive_and_wait();
            try {
                allocations[i] = arena->Allocate(kPage);
                memset(allocations[i]->Data(), static_cast<int>(i + 1), kPage);
                ++successes;
            } catch (const SegcoreError& error) {
                ++failures;
                if (error.get_error_code() != InsufficientResource) {
                    ++wrong_codes;
                }
            }
            allocated.arrive_and_wait();
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }
    EXPECT_EQ(successes, 4);
    EXPECT_EQ(failures, threads - 4);
    EXPECT_EQ(wrong_codes, 0);
    EXPECT_EQ(arena->ReservedBytes(), 4 * kPage);
    for (size_t i = 0; i < threads; ++i) {
        if (!allocations[i]) {
            continue;
        }
        for (size_t byte = 0; byte < kPage; ++byte) {
            ASSERT_EQ(allocations[i]->Data()[byte], i + 1);
        }
    }
    allocations.clear();
    EXPECT_EQ(arena->ReservedBytes(), 0);
    EXPECT_NO_THROW(arena->Allocate(arena->Capacity()));
}

TEST(DaxArena, RejectsRegularFilesAndOtherCharacterDevices) {
#ifndef __linux__
    GTEST_SKIP() << "Device DAX requires Linux";
#else
    ExpectCode(ConfigInvalid, [&] { DaxArena::Open("relative-device"); });
    char filename[] = "/tmp/milvus-dax-not-device-XXXXXX";
    int fd = mkstemp(filename);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(write(fd, "keep", 4), 4);
    close(fd);
    ExpectCode(ConfigInvalid, [&] { DaxArena::Open(filename); });
    fd = open(filename, O_RDONLY);
    char content[4];
    ASSERT_EQ(read(fd, content, sizeof(content)), sizeof(content));
    EXPECT_EQ(std::string(content, sizeof(content)), "keep");
    close(fd);
    unlink(filename);
    ExpectCode(FileOpenFailed, [&] { DaxArena::Open(filename); });
    ExpectCode(ConfigInvalid, [&] { DaxArena::Open("/dev/zero"); });
#endif
}

TEST(DaxArenaDevice, MappingCapacityAndExclusiveLifetime) {
#ifndef __linux__
    GTEST_SKIP() << "Device DAX requires Linux";
#else
    const auto device = getenv("MILVUS_TEST_DAX_DEVICE");
    if (device == nullptr) {
        GTEST_SKIP() << "Set MILVUS_TEST_DAX_DEVICE to an exclusively assigned "
                        "disposable device";
    }
    auto arena = DaxArena::Open(device);
    int fd = open(device, O_RDWR | O_CLOEXEC);
    ASSERT_GE(fd, 0);
    struct stat st {};
    ASSERT_EQ(fstat(fd, &st), 0);
    const auto sysfs = std::filesystem::path("/sys/dev/char") /
                       (std::to_string(major(st.st_rdev)) + ":" +
                        std::to_string(minor(st.st_rdev)));
    size_t alignment = 0;
    std::ifstream(sysfs / "align") >> alignment;
    ASSERT_GT(alignment, 0);
    size_t device_size = 0;
    std::ifstream(sysfs / "size") >> device_size;
    ASSERT_EQ(arena->Capacity(), device_size);
    constexpr size_t written_size = 4 * kPage;
    ASSERT_GE(device_size, written_size);
    // Reserve the entire device to check exhaustion, but write only a small
    // prefix. Full-capacity admission must not require touching every page.
    auto allocation = arena->Allocate(device_size);
    EXPECT_EQ(arena->ReservedBytes(), device_size);
    memset(allocation->Data(), 0x37, written_size);
    // A second mapping of the device sees the exact bytes written by the arena.
    const auto mapping_size =
        ((written_size + alignment - 1) / alignment) * alignment;
    auto other = mmap(nullptr, mapping_size, PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(other, MAP_FAILED);
    for (size_t i = 0; i < written_size; ++i) {
        ASSERT_EQ(static_cast<const char*>(other)[i], 0x37);
    }
    EXPECT_EQ(munmap(other, mapping_size), 0);
    close(fd);
    ExpectCode(InsufficientResource, [&] { arena->Allocate(1); });
    arena.reset();
    ExpectCode(FileOpenFailed, [&] { DaxArena::Open(device); });
    test::TmpPath directory;
    const auto alias = (directory.get() / "same-device").string();
    std::filesystem::create_symlink(device, alias);
    ExpectCode(FileOpenFailed, [&] { DaxArena::Open(alias); });

    const auto lock_path = (std::filesystem::path("/run/milvus/dax") /
                            (std::to_string(major(st.st_rdev)) + ":" +
                             std::to_string(minor(st.st_rdev)) + ".lock"))
                               .string();
    auto child = fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
        // The full test runner owns background threads. Do not allocate or
        // throw in the forked child; check the same kernel ownership lock.
        int child_fd = open(lock_path.c_str(), O_RDWR | O_CLOEXEC);
        if (child_fd < 0) {
            _exit(2);
        }
        const bool rejected = flock(child_fd, LOCK_EX | LOCK_NB) == -1 &&
                              (errno == EWOULDBLOCK || errno == EAGAIN);
        close(child_fd);
        _exit(rejected ? 0 : 3);
    }
    int status = 0;
    ASSERT_EQ(waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
    EXPECT_EQ(allocation->Data()[written_size - 1], 0x37);
    allocation.reset();
    EXPECT_NO_THROW(DaxArena::Open(device));
    EXPECT_NO_THROW(DaxArena::Open(alias));
#endif
}

}  // namespace
}  // namespace milvus::storage
