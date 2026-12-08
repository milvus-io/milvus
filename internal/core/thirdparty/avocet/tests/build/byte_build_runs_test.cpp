// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "build/byte_build_runs.h"
#include "base/numeric_key.h"
#include <bit>
#include <algorithm>
#include <iostream>
#include <string>
#include <tuple>
#include <source_location>
#include "base/context.h"
#include <folly/hash/Checksum.h>
#include <array>
#include <cerrno>
#include <cstdarg>
#include <sys/mman.h>
#include <unistd.h>

namespace {
enum class Fault {
    None,
    Short,
    Interrupted,
    IO,
    Full,
    Cancel,
    Header,
    Payload,
    WindowPayload,
    HeaderLength,
    HeaderCount,
    HeaderKey,
    RecordLength,
    Trailing
};
thread_local Fault fault = Fault::None;
thread_local off_t corrupt_offset = 0;
thread_local bool count_crc = false;
thread_local size_t crc_calls = 0, crc_bytes = 0;
thread_local folly::CancellationSource* cancellation = nullptr;
thread_local size_t reads = 0, writes = 0, read_bytes = 0, maps = 0,
                    peak_fds = 0;
thread_local std::array<bool, 8192> files{};
thread_local int open_error = 0;

size_t
ActiveFiles() {
    size_t count = 0;
    for (size_t fd = 0; fd < files.size(); ++fd) {
        if (files[fd] && fcntl(fd, F_GETFD) == -1 && errno == EBADF)
            files[fd] = false;
        count += files[fd];
    }
    return count;
}

struct Allocation {
    void* pointer = nullptr;
    size_t bytes = 0;
};

thread_local std::array<Allocation, 256> allocations{};
thread_local size_t live = 0, peak = 0, allocation_calls = 0,
                    fail_allocation = SIZE_MAX;
thread_local bool capture = false;

void
Release(void* pointer) {
    if (!pointer)
        return;
    for (auto& entry : allocations)
        if (entry.pointer == pointer) {
            live -= entry.bytes;
            entry = {};
            return;
        }
}
}  // namespace

extern "C" uint32_t
__real__ZN5folly6crc32cEPKhmj(const uint8_t*, size_t, uint32_t);

extern "C" uint32_t
__wrap__ZN5folly6crc32cEPKhmj(const uint8_t* data,
                              size_t size,
                              uint32_t initial) {
    if (count_crc) {
        ++crc_calls;
        crc_bytes += size;
    }
    return __real__ZN5folly6crc32cEPKhmj(data, size, initial);
}

extern "C" void* __real__Znwm(size_t);
extern "C" void
__real__ZdlPv(void*);
extern "C" void
__real__ZdlPvm(void*, size_t);

extern "C" void*
__wrap__Znwm(size_t bytes) {
    Allocation* slot = nullptr;
    if (capture) {
        if (++allocation_calls == fail_allocation)
            throw std::bad_alloc();
        for (auto& entry : allocations)
            if (!entry.pointer) {
                slot = &entry;
                break;
            }
        if (!slot)
            throw std::runtime_error("allocation counter exhausted");
    }
    void* pointer = __real__Znwm(bytes);
    if (slot) {
        *slot = {pointer, bytes};
        live += bytes;
        peak = std::max(peak, live);
    }
    return pointer;
}

extern "C" void
__wrap__ZdlPv(void* pointer) {
    Release(pointer);
    __real__ZdlPv(pointer);
}

extern "C" void
__wrap__ZdlPvm(void* pointer, size_t bytes) {
    Release(pointer);
    __real__ZdlPvm(pointer, bytes);
}

extern "C" int
__real_open(const char*, int, ...);

extern "C" int
__wrap_open(const char* path, int flags, ...) {
    const bool temporary = (flags & O_TMPFILE) == O_TMPFILE;
    if (temporary && open_error) {
        errno = open_error;
        return -1;
    }

    // Sweep before opening: the kernel may reuse a descriptor closed by the previous pass.
    const auto active = temporary ? ActiveFiles() : 0;
    int fd;
    if (temporary || (flags & O_CREAT)) {
        va_list args;
        va_start(args, flags);
        const auto mode = va_arg(args, int);
        va_end(args);
        fd = __real_open(path, flags, mode);
    } else
        fd = __real_open(path, flags);
    if (temporary && fd >= 0) {
        if (size_t(fd) >= files.size()) {
            close(fd);
            errno = EMFILE;
            return -1;
        }
        files[fd] = true;
        peak_fds = std::max(peak_fds, active + 1);
    }
    return fd;
}

extern "C" ssize_t
__real_pread(int, void*, size_t, off_t);

extern "C" ssize_t
__wrap_pread(int fd, void* output, size_t bytes, off_t offset) {
    ++reads;
    if (bytes > 65536)
        throw std::runtime_error("run read exceeds buffer");
    if (fault == Fault::IO && reads > 1) {
        errno = EIO;
        return -1;
    }
    if (fault == Fault::Interrupted && reads == 1) {
        errno = EINTR;
        return -1;
    }
    if (fault == Fault::Short)
        bytes = std::min(bytes, size_t{37});
    const auto result = __real_pread(fd, output, bytes, offset);
    if (result > 0) {
        read_bytes += result;
        auto* data = static_cast<uint8_t*>(output);
        if (fault == Fault::Header && offset == 0 && result == 32)
            data[4] ^= 0x80;
        if (fault == Fault::Payload && offset <= 45 && offset + result > 45)
            data[45 - offset] ^= 1;
        if (fault == Fault::WindowPayload && offset <= corrupt_offset &&
            offset + result > corrupt_offset)
            data[corrupt_offset - offset] ^= 1;
        if (fault == Fault::RecordLength && offset == 32 && result >= 12)
            std::fill_n(data, 4, 0xff);
        if (offset == 0 && result == 32 &&
            (fault == Fault::HeaderLength || fault == Fault::HeaderCount ||
             fault == Fault::HeaderKey || fault == Fault::Trailing)) {
            if (fault == Fault::HeaderLength)
                std::fill_n(data + 4, 8, 0xff);
            if (fault == Fault::HeaderCount)
                std::fill_n(data + 12, 8, 0xff);
            if (fault == Fault::HeaderKey)
                std::fill_n(data + 20, 4, 0xff);
            if (fault == Fault::Trailing) {
                std::fill_n(data + 12, 8, 0);
                data[12] = 1;
            }
            const uint32_t crc = ~folly::crc32c(data, 28);
            for (size_t i = 0; i < 4; ++i)
                data[28 + i] = uint8_t(crc >> (8 * i));
        }
    }
    if (fault == Fault::Cancel)
        cancellation->requestCancellation();
    return result;
}

extern "C" ssize_t
__real_pwrite(int, const void*, size_t, off_t);

extern "C" ssize_t
__wrap_pwrite(int fd, const void* input, size_t bytes, off_t offset) {
    ++writes;
    if (fault == Fault::Full && writes > 1) {
        errno = ENOSPC;
        return -1;
    }
    if (fault == Fault::IO && writes > 1) {
        errno = EIO;
        return -1;
    }
    if (fault == Fault::Interrupted && writes == 1) {
        errno = EINTR;
        return -1;
    }
    if (fault == Fault::Short)
        bytes = std::min(bytes, size_t{37});
    const auto result = __real_pwrite(fd, input, bytes, offset);
    if (fault == Fault::Cancel)
        cancellation->requestCancellation();
    return result;
}

// Fortified sanitizer builds call __pread_chk; inject the same faults without dropping its bound check.
extern "C" ssize_t
__real___pread_chk(int, void*, size_t, off_t, size_t);

extern "C" ssize_t
__wrap___pread_chk(
    int fd, void* bytes, size_t count, off_t offset, size_t capacity) {
    if (count > capacity)
        return __real___pread_chk(fd, bytes, count, offset, capacity);
    return __wrap_pread(fd, bytes, count, offset);
}

extern "C" void*
__real_mmap(void*, size_t, int, int, int, off_t);

extern "C" void*
__wrap_mmap(
    void* address, size_t size, int prot, int flags, int fd, off_t offset) {
    ++maps;
    return __real_mmap(address, size, prot, flags, fd, offset);
}

namespace {
using namespace avocet::detail;

struct Owned {
    std::string key;
    uint32_t document, position;
};

void
Require(bool condition, const char* message) {
    if (!condition)
        throw std::runtime_error(message);
}

// Independent unsigned-byte ordering, followed by docID and position; preserve duplicates.
bool
Less(const Owned& a, const Owned& b) {
    if (a.key != b.key)
        return std::lexicographical_compare(
            a.key.begin(),
            a.key.end(),
            b.key.begin(),
            b.key.end(),
            [](unsigned char x, unsigned char y) { return x < y; });
    return std::tie(a.document, a.position) < std::tie(b.document, b.position);
}

template <class Action>
void
Fails(Action action,
      milvus::ErrorCode code,
      std::source_location where = std::source_location::current()) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code, "run failure category differs");
        return;
    }
    throw std::runtime_error("expected run failure at line " +
                             std::to_string(where.line()));
}

void
RoundTrip(size_t fan_in, size_t count, size_t chunk) {
    std::vector<Owned> input;
    for (size_t i = 0; i < count; ++i) {
        std::string key = i % 7 == 0
                              ? std::string{}
                              : std::string("prefix\0", 7) + char(i % 256);
        if (i % 173 == 0)
            key = std::string(70003, char(i % 251));
        input.push_back({key, uint32_t((i * 17) % 41), uint32_t(i % 5)});
        if (i % 11 == 0)
            input.push_back(input.back());
    }

    auto expected = input;
    std::sort(expected.begin(), expected.end(), Less);

    ByteBuildRuns runs("/tmp", 100000, fan_in);
    for (size_t begin = 0; begin < input.size(); begin += chunk) {
        const auto end = std::min(input.size(), begin + chunk);
        std::sort(input.begin() + begin, input.begin() + end, Less);
        if ((begin / chunk) % 2 == 0) {
            std::vector<ByteKeyDocument> records;
            for (size_t i = begin; i < end; ++i)
                records.push_back(
                    {input[i].key, input[i].document, input[i].position});
            runs.AppendSortedRun(records);
        } else {
            std::vector<char> arena;
            std::vector<ByteKeyOffsetDocument> records;
            for (size_t i = begin; i < end; ++i) {
                records.push_back(
                    {.offset = arena.size(),
                     .length = static_cast<uint32_t>(input[i].key.size()),
                     .document = input[i].document,
                     .position = input[i].position});
                arena.insert(
                    arena.end(), input[i].key.begin(), input[i].key.end());
            }
            runs.AppendSortedRun(records, arena);
        }
    }

    input.clear();
    input.shrink_to_fit();
    runs.Merge();

    for (int pass = 0; pass < 2; ++pass) {
        auto cursor = runs.Scan();
        for (const auto& value : expected) {
            const auto actual = cursor.Next();
            Require(actual && actual->key == value.key &&
                        actual->document == value.document &&
                        actual->position == value.position,
                    "external sort differs from independent order or lost "
                    "duplicates");
        }
        Require(!cursor.Next() && !cursor.Next(),
                "external sort added records");
    }
}

void
Contracts() {
    for (size_t fan : {0, 1, 17})
        Fails([&] { ByteBuildRuns runs("/tmp", 10, fan); },
              milvus::UnexpectedError);
    Fails([] { ByteBuildRuns runs("", 10); }, milvus::UnexpectedError);
    const std::array<ByteKeyDocument, 1> one{{{"a", UINT32_MAX, UINT32_MAX}}};
    for (uint64_t limit : {44, 147, 148}) {
        ByteBuildRuns runs("/tmp", 1, 2, limit);
        if (limit == 44) {
            Fails([&] { runs.AppendSortedRun(one); },
                  milvus::InsufficientResource);
        } else {
            runs.AppendSortedRun(one);
            runs.AppendSortedRun(one);
            if (limit == 147)
                Fails([&] { runs.Merge(); }, milvus::InsufficientResource);
            else {
                runs.Merge();
                auto scan = runs.Scan();
                for (int i = 0; i < 2; ++i) {
                    const auto value = scan.Next();
                    Require(value && value->document == UINT32_MAX &&
                                value->position == UINT32_MAX,
                            "domain endpoint differs");
                }
                Require(!scan.Next(), "budget boundary duplicated records");
                Fails([&] { runs.AppendSortedRun(one); },
                      milvus::UnexpectedError);
                continue;
            }
        }
        Fails([&] { runs.Merge(); }, milvus::UnexpectedError);
        Fails([&] { (void)runs.Scan(); }, milvus::UnexpectedError);
    }
    for (int invalid = 0; invalid < 3; ++invalid) {
        ByteBuildRuns runs("/tmp", 1);
        if (invalid == 0) {
            const std::array<ByteKeyDocument, 1> bad{{{"ab", 0, 0}}};
            Fails([&] { runs.AppendSortedRun(bad); }, milvus::Unsupported);
        } else if (invalid == 1) {
            const std::array<ByteKeyDocument, 2> bad{
                {{"a", 1, 3}, {"a", 1, 2}}};
            Fails([&] { runs.AppendSortedRun(bad); }, milvus::UnexpectedError);
        } else {
            const std::array<ByteKeyOffsetDocument, 1> bad{{{.offset = SIZE_MAX,
                                                             .length = 1,
                                                             .document = 0,
                                                             .position = 0}}};
            Fails([&] { runs.AppendSortedRun(bad, std::span<const char>{}); },
                  milvus::UnexpectedError);
        }
        Fails([&] { runs.AppendSortedRun(one); }, milvus::UnexpectedError);
    }
}

// Every phase must preserve its source error and release all owned files on unwind.
void
Faults() {
    const std::string key(140003, 'x');
    const std::array<ByteKeyDocument, 2> records{{{key, 1, 2}, {key, 2, 3}}};
    // Inject at append, merge, and scan boundaries; every failure must consume the store.
    for (int phase = 0; phase < 3; ++phase) {
        for (auto selected : {Fault::IO,
                              Fault::Full,
                              Fault::Cancel,
                              Fault::Header,
                              Fault::Payload}) {
            if (phase == 0 &&
                (selected == Fault::Header || selected == Fault::Payload))
                continue;
            if (phase == 2 && selected == Fault::Full)
                continue;
            {
                ByteBuildRuns runs("/tmp", 200000, 2);
                if (phase > 0) {
                    runs.AppendSortedRun(records);
                    runs.AppendSortedRun(records);
                }
                if (phase == 2)
                    runs.Merge();

                folly::CancellationSource cancel;
                cancellation = &cancel;
                milvus::OpContext context(cancel.getToken());
                reads = 0;
                writes = 0;
                fault = selected;
                const auto expected =
                    selected == Fault::Cancel ? milvus::FollyCancel
                    : selected == Fault::Full ? milvus::InsufficientResource
                    : (selected == Fault::Header || selected == Fault::Payload)
                        ? milvus::DataFormatBroken
                    : phase == 0 ? milvus::FileWriteFailed
                                 : milvus::FileReadFailed;
                Fails(
                    [&] {
                        if (phase == 0)
                            runs.AppendSortedRun(records, &context);
                        else if (phase == 1)
                            runs.Merge(&context);
                        else {
                            auto scan = runs.Scan(&context);
                            while (scan.Next(&context)) {
                            }
                        }
                    },
                    expected);

                fault = Fault::None;
                Fails([&] { (void)runs.Scan(); }, milvus::UnexpectedError);
            }
            Require(ActiveFiles() == 0, "run failure leaked temporary file");
        }

        for (bool empty : {false, true}) {
            ByteBuildRuns runs("/tmp", 200000);
            if (phase > 0 && !empty)
                runs.AppendSortedRun(records);
            if (phase == 2)
                runs.Merge();

            folly::CancellationSource cancel;
            cancel.requestCancellation();
            milvus::OpContext context(cancel.getToken());
            reads = 0;
            writes = 0;
            Fails(
                [&] {
                    if (phase == 0)
                        runs.AppendSortedRun(records, &context);
                    else if (phase == 1)
                        runs.Merge(&context);
                    else
                        (void)runs.Scan(&context);
                },
                milvus::FollyCancel);
            Require(reads == 0 && writes == 0, "pre-cancel issued I/O");
            Fails([&] { runs.Merge(); }, milvus::UnexpectedError);
        }
    }
    {
        ByteBuildRuns runs("/tmp", 200000, 2);
        runs.AppendSortedRun(records);
        runs.AppendSortedRun(records);
        open_error = EMFILE;
        Fails([&] { runs.Merge(); }, milvus::InsufficientResource);
        open_error = 0;
        Fails([&] { runs.Merge(); }, milvus::UnexpectedError);
    }
    Require(ActiveFiles() == 0, "second file creation leaked first file");
}

// Existing cursors must not keep serving buffered records after their shared source failed.
void
CursorFailure() {
    const std::array<ByteKeyDocument, 3> records{
        {{"a", 1, 0}, {"b", 2, 0}, {"c", 3, 0}}};

    ByteBuildRuns runs("/tmp", 1);
    runs.AppendSortedRun(records);
    runs.Merge();

    auto first = runs.Scan();
    auto second = runs.Scan();
    Require(first.Next().has_value() && second.Next().has_value(),
            "scan fixture empty");
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    milvus::OpContext context(cancel.getToken());
    Fails([&] { (void)first.Next(&context); }, milvus::FollyCancel);
    Fails([&] { (void)first.Next(); }, milvus::UnexpectedError);
    Fails([&] { (void)second.Next(); }, milvus::UnexpectedError);
    Fails([&] { (void)runs.Scan(); }, milvus::UnexpectedError);
}

// A moved-from cursor cannot abort the cursor that now owns its buffers.
void
CorruptMetadata() {
    const std::string key(70003, 'x');
    const std::array<ByteKeyDocument, 2> records{{{key, 1, 2}, {key, 2, 3}}};
    for (auto selected : {Fault::HeaderLength,
                          Fault::HeaderCount,
                          Fault::HeaderKey,
                          Fault::RecordLength,
                          Fault::Trailing}) {
        ByteBuildRuns runs("/tmp", 100000);
        runs.AppendSortedRun(records);

        runs.Merge();
        fault = selected;
        Fails(
            [&] {
                auto cursor = runs.Scan();
                while (cursor.Next()) {
                }
            },
            milvus::DataFormatBroken);
        fault = Fault::None;
        Fails([&] { (void)runs.Scan(); }, milvus::UnexpectedError);
    }
    ByteBuildRuns runs("/tmp", 100000);
    runs.AppendSortedRun(records);
    runs.Merge();

    // Partial scans can be abandoned; validation must occur before returning the final record.
    {
        auto partial = runs.Scan();
        Require(partial.Next().has_value(), "partial scan empty");
    }
    auto cursor = runs.Scan();
    fault = Fault::Payload;
    Require(cursor.Next().has_value(), "checksum fixture lacks first record");
    Fails([&] { (void)cursor.Next(); }, milvus::DataFormatBroken);
    fault = Fault::None;
    Fails([&] { (void)cursor.Next(); }, milvus::UnexpectedError);
}

void
CursorMove() {
    const std::array<ByteKeyDocument, 2> records{{{"a", 1, 0}, {"b", 2, 0}}};
    ByteBuildRuns runs("/tmp", 1);
    runs.AppendSortedRun(records);
    runs.Merge();
    auto original = runs.Scan();
    Require(original.Next()->key == "a", "move fixture empty");

    auto moved = std::move(original);
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    milvus::OpContext context(cancel.getToken());
    Fails([&] { (void)original.Next(&context); }, milvus::UnexpectedError);
    Require(moved.Next()->key == "b" && !moved.Next(),
            "cursor move lost buffered bytes");
}

void
Resources(size_t count, size_t fan) {
    const std::string key(43, 'r');
    std::array<ByteKeyDocument, 257> records;
    for (size_t i = 0; i < records.size(); ++i)
        records[i] = {key, uint32_t(i), uint32_t(i)};
    Require(live == 0 && ActiveFiles() == 0, "resource fixture began dirty");
    reads = 0;
    writes = 0;
    maps = 0;
    read_bytes = 0;
    peak_fds = 0;
    peak = 0;
    capture = true;
    {
        ByteBuildRuns runs("/tmp", 100000, fan);
        for (size_t i = 0; i < count; ++i) runs.AppendSortedRun(records);

        runs.Merge();
        auto scan = runs.Scan();
        size_t observed = 0;
        while (const auto value = scan.Next()) {
            Require(value->key == key && value->document == observed / count &&
                        value->position == observed / count,
                    "resource run ordering differs");
            ++observed;
        }
        Require(observed == count * records.size(),
                "resource run lost records");
    }
    capture = false;
    Require(live == 0 && ActiveFiles() == 0, "resource run leaked");
    Require(maps == 0 && peak_fds <= 2,
            "run mapped input or opened per-run files");
    Require(peak <= 2 * 65536 + fan * (65536 + key.size()) + 8192,
            "run retained unbounded input or overallocated keys");
    Require(reads < count * records.size() / 4, "run issued per-record reads");
    std::cout << "RUN_RESOURCES runs=" << count << " fan=" << fan
              << " peak=" << peak << " fds=" << peak_fds << " reads=" << reads
              << " read_bytes=" << read_bytes << " writes=" << writes << '\n';
}

void
AllocationFailures() {
    const std::string key(70003, 'a');
    const std::array<ByteKeyDocument, 1> records{{{key, 7, 9}}};
    size_t total = 0;
    for (size_t fail = 0;; ++fail) {
        fail_allocation = fail == 0 ? SIZE_MAX : fail;
        allocation_calls = 0;
        capture = true;
        bool failed = false;
        try {
            ByteBuildRuns runs("/tmp", 100000, 2);
            for (int i = 0; i < 3; ++i) runs.AppendSortedRun(records);
            runs.Merge();
            auto scan = runs.Scan();
            size_t count = 0;
            while (scan.Next()) ++count;
            Require(count == 3, "allocation fixture lost records");
        } catch (const std::bad_alloc&) {
            failed = true;
        }

        capture = false;
        fail_allocation = SIZE_MAX;
        Require(live == 0 && ActiveFiles() == 0,
                "allocation failure leaked run resources");
        if (fail == 0) {
            total = allocation_calls;
            Require(total > 10, "allocation fixture missed merge");
        } else
            Require(failed, "allocation failure injection missed");
        if (fail == total)
            break;
    }
    std::cout << "RUN_ALLOCATION_FAILURES count=" << total << '\n';
}

// A public Builder batch may span many runs; no rejected record may survive retry.
template <class Runs>
void
BatchRollback() {
    if constexpr (requires(Runs & r) { r.BeginBatch(); }) {
        const std::string large(70003, 'a');
        const std::array<ByteKeyDocument, 1> old{{{large, 1, 2}}};
        const std::array<ByteKeyDocument, 1> rejected{{{large, 99, 8}}};
        const std::array<ByteKeyDocument, 1> retry{{{"b", 2, 3}}};
        Runs runs("/tmp", 100000);
        runs.AppendSortedRun(old);

        size_t rollback_writes = 0;
        {
            auto batch = runs.BeginBatch();
            runs.AppendSortedRun(rejected);
            writes = 0;
            fault = Fault::Full;
            Fails([&] { runs.AppendSortedRun(rejected); },
                  milvus::InsufficientResource);
            rollback_writes = writes;

            // Leave the disk failure active during rollback.
        }

        Require(writes == rollback_writes, "batch rollback performed I/O");
        fault = Fault::None;
        {
            auto batch = runs.BeginBatch();
            runs.AppendSortedRun(retry);
            batch.Commit();
        }

        runs.Merge();
        auto scan = runs.Scan();
        auto value = scan.Next();
        Require(value && value->key == large && value->document == 1 &&
                    value->position == 2,
                "batch rollback changed committed prefix/tail");
        value = scan.Next();
        Require(value && value->key == "b" && value->document == 2 &&
                    value->position == 3,
                "batch retry changed contents");
        Require(!scan.Next(), "failed batch records survived rollback");
    } else {
        Require(false, "byte runs cannot roll back an AddDocuments batch");
    }
}

void
BatchContracts() {
    const std::array<ByteKeyDocument, 1> old{{{"a", 1, 2}}},
        retry{{{"b", 2, 3}}};
    ByteBuildRuns runs("/tmp", 100000);
    runs.AppendSortedRun(old);
    {
        auto original = runs.BeginBatch();
        auto batch = std::move(original);
        Fails([&] { original.Commit(); }, milvus::UnexpectedError);
        Fails([&] { runs.BeginBatch(); }, milvus::UnexpectedError);
        Fails([&] { runs.Merge(); }, milvus::UnexpectedError);
        runs.AppendSortedRun(retry);
        folly::CancellationSource cancel;
        cancel.requestCancellation();
        milvus::OpContext context(cancel.getToken());
        Fails([&] { batch.Commit(&context); }, milvus::FollyCancel);
    }
    {
        bool failed = false;
        fail_allocation = 1;
        allocation_calls = 0;
        capture = true;
        try {
            auto batch = runs.BeginBatch();
        } catch (const std::bad_alloc&) {
            failed = true;
        }

        capture = false;
        fail_allocation = SIZE_MAX;
        Require(failed, "snapshot allocation failure missed");
    }
    {
        auto batch = runs.BeginBatch();
        const std::array<ByteKeyDocument, 2> unsorted{
            {{"z", 8, 0}, {"a", 8, 0}}};
        Fails([&] { runs.AppendSortedRun(unsorted); }, milvus::UnexpectedError);
        Fails([&] { batch.Commit(); }, milvus::UnexpectedError);
    }
    {
        auto batch = runs.BeginBatch();
        runs.AppendSortedRun(retry);
        batch.Commit();
        Fails([&] { batch.Commit(); }, milvus::UnexpectedError);
    }

    runs.Merge();
    auto cursor = runs.Scan();
    Require(cursor.Next()->document == 1 && cursor.Next()->document == 2 &&
                !cursor.Next(),
            "batch lifecycle changed committed records");

    // A rolled-back physical suffix still occupies disk until overwrite or file replacement.
    ByteBuildRuns limited("/tmp", 100000, 8, 70100);
    limited.AppendSortedRun(old);
    {
        const std::string large(70003, 'x');
        const std::array<ByteKeyDocument, 1> rejected{{{large, 99, 0}}};
        auto batch = limited.BeginBatch();
        limited.AppendSortedRun(rejected);
    }
    limited.AppendSortedRun(retry);
    Fails([&] { limited.Merge(); }, milvus::InsufficientResource);
}

// This deliberately uses no production codec or CRC helper.
uint32_t
ReferenceCrc(std::span<const uint8_t> bytes) {
    uint32_t crc = ~0u;
    for (uint8_t byte : bytes) {
        crc ^= byte;
        for (int bit = 0; bit < 8; ++bit)
            crc = (crc >> 1) ^ (0x82f63b78u & (0u - (crc & 1u)));
    }
    return ~crc;
}

void
BufferedChecksums() {
    constexpr size_t count = 100003;
    std::vector<ByteKeyDocument> records;
    std::vector<uint8_t> expected;
    records.reserve(count);
    expected.reserve(count * 13);
    for (uint32_t i = 0; i < count; ++i) {
        records.push_back({"k", i, i % 7});
        for (uint32_t field : {1u, i, i % 7})
            for (unsigned shift = 0; shift < 32; shift += 8)
                expected.push_back(uint8_t(field >> shift));
        expected.push_back('k');
    }

    ByteBuildRuns runs("/tmp", 1);
    crc_calls = crc_bytes = 0;
    count_crc = true;
    runs.AppendSortedRun(records);
    count_crc = false;

    const auto append_calls = crc_calls, append_bytes = crc_bytes;

    // This run's header has been flushed and patched, even though its tail is buffered.
    std::array<uint8_t, 32> header{};
    int fd = -1;
    for (size_t i = 0; i < files.size(); ++i)
        if (files[i] && fcntl(int(i), F_GETFD) != -1) {
            fd = int(i);
            break;
        }
    Require(fd >= 0 && __real_pread(fd, header.data(), header.size(), 0) ==
                           ssize_t(header.size()),
            "CRC fixture header was not written");
    const auto little = [&](size_t offset) {
        uint32_t value = 0;
        for (unsigned i = 0; i < 4; ++i)
            value |= uint32_t(header[offset + i]) << (8 * i);
        return value;
    };
    Require(little(24) == ReferenceCrc(expected) &&
                little(28) == ReferenceCrc(std::span(header).first(28)),
            "temporary CRC differs from independent polynomial");

    runs.Merge();
    crc_calls = crc_bytes = 0;
    count_crc = true;

    auto scan = runs.Scan();
    for (uint32_t i = 0; i < count; ++i) {
        const auto value = scan.Next();
        Require(value && value->key == "k" && value->document == i &&
                    value->position == i % 7,
                "buffered CRC changed input triples");
    }
    Require(!scan.Next(), "buffered CRC appended records");
    count_crc = false;

    const auto limit =
        (expected.size() + 65535) / 65536 + 1;  // payload windows plus header.
    Require(crc_bytes == expected.size() + 28 && append_bytes == crc_bytes,
            "CRC skipped or repeated payload bytes");
    std::cout << "RUN_CRC_CALLS read=" << crc_calls << " write=" << append_calls
              << " limit=" << limit << '\n';
    Require(crc_calls <= limit, "run reader still computes CRC per record");
    Require(append_calls <= limit, "run writer still computes CRC per record");
}

// Corrupt only key bytes around CRC window boundaries; rejection still precedes the final record.
void
BufferedCorruption() {
    constexpr uint32_t count = 10003;
    std::vector<ByteKeyDocument> records;
    records.reserve(count);
    for (uint32_t i = 0; i < count; ++i)
        records.push_back({"abcdefghijklmnop", i, 0});
    for (off_t payload_offset : {65535, 65536, 131084}) {
        Require(payload_offset % 28 >= 12,
                "corruption fixture touches structural fields");
        ByteBuildRuns runs("/tmp", 16);
        runs.AppendSortedRun(records);

        runs.Merge();
        fault = Fault::WindowPayload;
        corrupt_offset = 32 + payload_offset;
        size_t returned = 0;
        Fails(
            [&] {
                auto cursor = runs.Scan();
                for (int i = 0; i < 50; ++i) {
                    Require(cursor.Next().has_value(),
                            "partial CRC scan empty");
                    ++returned;
                }
                auto moved = std::move(cursor);
                while (moved.Next()) ++returned;
            },
            milvus::DataFormatBroken);
        fault = Fault::None;
        Require(
            returned == count - 1,
            "CRC validation timing changed or corrupt final record escaped");
        Fails([&] { (void)runs.Scan(); }, milvus::UnexpectedError);
    }
}

// Compare numeric runs against signed key/doc order without using the key codec.
template <class Runs>
void
NumericRuns() {
    if constexpr (requires(Runs & runs, std::span<const KeyDocument> records) {
                      runs.AppendSortedRun(records);
                  }) {
        const auto less = [](const KeyDocument& a, const KeyDocument& b) {
            return std::tie(a.key, a.document) < std::tie(b.key, b.document);
        };
        std::vector<KeyDocument> input;
        for (uint32_t i = 0; i < 2051; ++i)
            input.push_back({int64_t(i % 31) - 15, i % 19});
        input.push_back({INT64_MIN, 0});
        input.push_back({INT64_MAX, UINT32_MAX});

        auto expected = input;
        std::sort(expected.begin(), expected.end(), less);

        for (size_t fan_in : {2, 8}) {
            Runs runs("/tmp", 8, fan_in);
            for (size_t begin = 0; begin < input.size(); begin += 37) {
                auto records = std::span(input).subspan(
                    begin, std::min(size_t{37}, input.size() - begin));
                std::sort(records.begin(), records.end(), less);
                runs.AppendSortedRun(std::span<const KeyDocument>(records));
            }

            runs.Merge();
            for (int pass = 0; pass < 2; ++pass) {
                auto cursor = runs.Scan();
                for (const auto& record : expected) {
                    const auto value = cursor.Next();
                    Require(value && value->key.size() == 8 &&
                                value->document == record.document &&
                                value->position == 0,
                            "numeric run lost records or emitted positions");
                    uint64_t ordered = 0;
                    for (const unsigned char byte : value->key)
                        ordered = (ordered << 8) | byte;
                    Require(std::bit_cast<int64_t>(
                                ordered ^ (uint64_t{1} << 63)) == record.key,
                            "numeric external order differs");
                }
                Require(!cursor.Next(), "numeric run added records");
            }
        }

        // The adapter must not allocate one encoded string/record per input row.
        std::vector<KeyDocument> large(100003, {1, 3});
        {
            Runs runs("/tmp", 8);
            live = peak = 0;
            capture = true;
            try {
                runs.AppendSortedRun(std::span<const KeyDocument>(large));
            } catch (...) {
                capture = false;
                throw;
            }
            capture = false;
            Require(peak <= 65536,
                    "numeric append materialized a second input");
        }
        Require(live == 0,
                "numeric append retained allocations after destruction");

        const std::array<KeyDocument, 2> unsorted_keys{{{1, 0}, {-1, 1}}};
        const std::array<KeyDocument, 2> unsorted_docs{{{1, 2}, {1, 1}}};
        for (const auto& invalid : {unsorted_keys, unsorted_docs}) {
            Runs runs("/tmp", 8);
            {
                auto batch = runs.BeginBatch();
                Fails(
                    [&] {
                        runs.AppendSortedRun(
                            std::span<const KeyDocument>(invalid));
                    },
                    milvus::UnexpectedError);
            }
            const std::array<KeyDocument, 1> retry{{{0, 9}}};
            runs.AppendSortedRun(std::span<const KeyDocument>(retry));
            runs.Merge();
            auto cursor = runs.Scan();
            Require(cursor.Next()->document == 9 && !cursor.Next(),
                    "numeric rejected batch survived rollback");
        }

        Runs limited("/tmp", 8, 8, 51);  // 32-byte header + 20-byte record.
        const std::array<KeyDocument, 1> one{{{0, 0}}};
        Fails(
            [&] { limited.AppendSortedRun(std::span<const KeyDocument>(one)); },
            milvus::InsufficientResource);

        Runs exact("/tmp", 8, 8, 52);
        exact.AppendSortedRun(std::span<const KeyDocument>{});
        exact.AppendSortedRun(std::span<const KeyDocument>(one));
        exact.Merge();
        auto cursor = exact.Scan();
        Require(cursor.Next()->document == 0 && !cursor.Next(),
                "numeric exact disk budget rejected a complete record");
    } else {
        Require(false, "sorted runs cannot consume numeric records");
    }
}

}  // namespace

TEST(AvocetByteBuildRuns, Contracts) {
    NumericRuns<ByteBuildRuns>();
    BufferedChecksums();
    BufferedCorruption();
    for (size_t fan_in : {2, 3, 8, 16}) {
        RoundTrip(fan_in, 1000, 37);
        RoundTrip(fan_in, 0, 1);
        RoundTrip(fan_in, 1, 1);
        RoundTrip(fan_in, 1, 37);
    }
    BatchRollback<ByteBuildRuns>();
    BatchContracts();
    Contracts();
    Faults();
    CursorFailure();
    CursorMove();
    CorruptMetadata();
    for (auto selected : {Fault::Short, Fault::Interrupted}) {
        fault = selected;
        reads = 0;
        writes = 0;
        RoundTrip(2, 100, 13);
        fault = Fault::None;
    }
    for (size_t fan : {2, 8, 16}) {
        Resources(17, fan);
        Resources(257, fan);
    }
    Resources(4097, 8);
    AllocationFailures();
    Require(ActiveFiles() == 0, "test leaked run files");
}
