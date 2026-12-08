// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "storage/mapped_backing.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <future>
#include <iostream>
#include <limits>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include <vector>
#include "common/EasyAssert.h"
#include "common/OpContext.h"

namespace {
enum class WriteFault { None, Short, Interrupted, NoProgress, Full, Cancel };
thread_local WriteFault write_fault = WriteFault::None;
thread_local size_t write_calls = 0;
thread_local bool fail_map = false, fail_truncate = false, fail_discard = false;
thread_local int backing_fd = -1;
thread_local folly::CancellationSource* cancel_source = nullptr;
}  // namespace

extern "C" {
ssize_t
__real_pwrite(int, const void*, size_t, off_t);

ssize_t
__wrap_pwrite(int fd, const void* data, size_t size, off_t offset) {
    ++write_calls;
    if (write_fault == WriteFault::NoProgress)
        return 0;
    if (write_fault == WriteFault::Full && write_calls > 1) {
        errno = ENOSPC;
        return -1;
    }
    if (write_fault == WriteFault::Interrupted && write_calls == 1) {
        errno = EINTR;
        return -1;
    }
    if (write_fault == WriteFault::Short)
        size = std::min(size, size_t{37});
    const auto result = __real_pwrite(fd, data, size, offset);
    if (write_fault == WriteFault::Cancel)
        cancel_source->requestCancellation();
    return result;
}

int
__real_ftruncate(int, off_t);

int
__wrap_ftruncate(int fd, off_t size) {
    backing_fd = fd;
    if (fail_truncate) {
        errno = ENOSPC;
        return -1;
    }
    return __real_ftruncate(fd, size);
}

void*
__real_mmap(void*, size_t, int, int, int, off_t);

void*
__wrap_mmap(
    void* addr, size_t size, int prot, int flags, int fd, off_t offset) {
    if (fail_map) {
        errno = ENOMEM;
        return MAP_FAILED;
    }
    return __real_mmap(addr, size, prot, flags, fd, offset);
}

int
__real_fallocate(int, int, off_t, off_t);

int
__wrap_fallocate(int fd, int mode, off_t offset, off_t size) {
    if (fail_discard) {
        errno = EIO;
        return -1;
    }
    return __real_fallocate(fd, mode, offset, size);
}
}

namespace {
using avocet::CacheBacking;
using avocet::detail::MappedBacking;
constexpr uint64_t kSlice = 1024 * 1024;

template <class Action>
bool
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        return e.get_error_code() == code;
    }
    return false;
}

bool
Equal(std::span<const uint8_t> a, std::span<const uint8_t> b) {
    return std::equal(a.begin(), a.end(), b.begin(), b.end());
}

bool
CheckBacking(CacheBacking kind) {
    const auto directory = kind == CacheBacking::LocalFile ? "/tmp" : "";
    int fd = -1;
    {
        MappedBacking backing(2 * kSlice + 113, kind, directory);
        if (backing.Size() != 2 * kSlice + 113)
            return false;
        fd = backing_fd;

        struct stat before {
        }, filled{}, discarded{};

        if (fstat(fd, &before) != 0 || before.st_blocks != 0 ||
            before.st_nlink != 0 || !(fcntl(fd, F_GETFD) & FD_CLOEXEC))
            return false;

        std::vector<uint8_t> first(kSlice), second(kSlice + 113);
        for (size_t i = 0; i < first.size(); ++i) first[i] = i % 251;
        for (size_t i = 0; i < second.size(); ++i) second[i] = (i + 31) % 251;

        auto a = std::async(std::launch::async,
                            [&] { backing.WriteAt(0, first, nullptr); });
        auto b = std::async(std::launch::async,
                            [&] { backing.WriteAt(kSlice, second, nullptr); });
        a.get();
        b.get();
        if (!Equal(backing.Bytes(0, kSlice), first) ||
            !Equal(backing.Bytes(kSlice, second.size()), second))
            return false;

        const auto cross = backing.Bytes(kSlice - 100, 200);
        if (!Equal(cross.first(100), std::span(first).last(100)) ||
            !Equal(cross.last(100), std::span(second).first(100)) ||
            cross.data() + 100 != backing.Bytes(kSlice, 100).data())
            return false;
        if (fstat(fd, &filled) != 0 || filled.st_blocks <= before.st_blocks)
            return false;
        if (!Fails([&] { backing.Discard(1, backing.PageSize()); },
                   milvus::UnexpectedError) ||
            !Fails([&] { backing.Discard(0, 1); }, milvus::UnexpectedError))
            return false;

        backing.Discard(0, kSlice);
        if (fstat(fd, &discarded) != 0 ||
            discarded.st_blocks >= filled.st_blocks ||
            !Equal(backing.Bytes(kSlice, second.size()), second))
            return false;
        const auto hole = backing.Bytes(0, kSlice);
        if (!std::all_of(
                hole.begin(), hole.end(), [](uint8_t x) { return x == 0; }))
            return false;

        backing.WriteAt(0, first, nullptr);
        if (!Equal(backing.Bytes(0, kSlice), first))
            return false;
        backing.Discard(0, backing.Size());
        if (fstat(fd, &discarded) != 0 || discarded.st_blocks != 0)
            return false;
        if (!Fails([&] { (void)backing.Bytes(backing.Size(), 1); },
                   milvus::UnexpectedError) ||
            !Fails([&] { (void)backing.Bytes(UINT64_MAX, 1); },
                   milvus::UnexpectedError) ||
            !Fails([&] { backing.WriteAt(backing.Size(), first, nullptr); },
                   milvus::UnexpectedError))
            return false;
        backing.WriteAt(backing.Size(), {}, nullptr);
    }

    errno = 0;
    if (fcntl(fd, F_GETFD) != -1 || errno != EBADF)
        return false;

    MappedBacking empty(0, kind, directory);
    empty.WriteAt(0, {}, nullptr);
    empty.Discard(0, 0);
    return empty.Bytes(0, 0).empty();
}

bool
CheckFailures() {
    if (!Fails([] { MappedBacking b(UINT64_MAX, CacheBacking::Memory); },
               milvus::UnexpectedError) ||
        !Fails([] { MappedBacking b(10, static_cast<CacheBacking>(99)); },
               milvus::UnexpectedError) ||
        !Fails(
            [] {
                MappedBacking b(
                    10, CacheBacking::LocalFile, "/proc/self/fd/avocet-absent");
            },
            milvus::FileCreateFailed))
        return false;

    fail_truncate = true;
    bool ok = Fails([] { MappedBacking b(kSlice, CacheBacking::Memory); },
                    milvus::InsufficientResource);
    fail_truncate = false;
    ok = ok && fcntl(backing_fd, F_GETFD) == -1 && errno == EBADF;

    fail_map = true;
    ok = Fails([] { MappedBacking b(kSlice, CacheBacking::Memory); },
               milvus::InsufficientResource) &&
         ok;
    fail_map = false;
    ok = ok && fcntl(backing_fd, F_GETFD) == -1 && errno == EBADF;

    MappedBacking backing(kSlice, CacheBacking::Memory);
    const std::vector<uint8_t> bytes(kSlice, 0xab);
    for (const auto fault : {WriteFault::Short, WriteFault::Interrupted}) {
        write_fault = fault;
        write_calls = 0;
        backing.WriteAt(0, bytes, nullptr);
        ok = Equal(backing.Bytes(0, bytes.size()), bytes) && write_calls > 1 &&
             ok;
    }

    for (const auto fault : {WriteFault::NoProgress, WriteFault::Full}) {
        write_fault = fault;
        write_calls = 0;
        ok = Fails([&] { backing.WriteAt(0, bytes, nullptr); },
                   fault == WriteFault::Full ? milvus::InsufficientResource
                                             : milvus::FileWriteFailed) &&
             ok;
    }

    write_fault = WriteFault::None;
    fail_discard = true;
    ok = Fails([&] { backing.Discard(0, kSlice); }, milvus::FileWriteFailed) &&
         ok;
    fail_discard = false;
    ok = Equal(backing.Bytes(0, bytes.size()), bytes) && ok;
    backing.Discard(0, kSlice);

    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    cancel_source = &cancellation;
    write_fault = WriteFault::Cancel;
    write_calls = 0;
    ok = Fails([&] { backing.WriteAt(0, bytes, &context); },
               milvus::FollyCancel) &&
         ok;
    ok = write_calls == 1 && ok;
    write_fault = WriteFault::None;
    write_calls = 0;
    ok = Fails([&] { backing.WriteAt(0, bytes, &context); },
               milvus::FollyCancel) &&
         ok;
    ok = write_calls == 0 && ok;
    backing.WriteAt(0, bytes, nullptr);
    return Equal(backing.Bytes(0, bytes.size()), bytes) && ok;
}
}  // namespace

TEST(AvocetMappedBacking, Contracts) {
    const bool ok = CheckBacking(CacheBacking::Memory) &&
                    CheckBacking(CacheBacking::LocalFile) && CheckFailures();
    if (!ok)
        std::cerr << "mapped backing contract failed\n";
    ASSERT_TRUE((ok));
}
