// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include "base/byte_codec.h"

#include "engine/built/byte_dictionary.h"
#include "build/byte_build_runs.h"
#include "posting/posting_list.h"
#include "position/document_positions.h"
#include <folly/hash/Checksum.h>
#include "base/context.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <map>
#include <random>
#include <set>
#include <string>
#include <tuple>
#include <new>
#include <filesystem>
#include <sys/mman.h>
#include <sys/stat.h>
#include <cerrno>
#include <unistd.h>

namespace {
struct Allocation {
    void* pointer = nullptr;
    size_t bytes = 0;
};

thread_local std::array<Allocation, 256> allocations;
thread_local size_t live = 0, peak = 0;
thread_local bool capture = false;
thread_local size_t allocation_calls = 0, fail_allocation = SIZE_MAX,
                    cancel_allocation = SIZE_MAX;
thread_local folly::CancellationSource* cancel_source = nullptr;

void
Released(void* pointer) noexcept {
    if (!pointer)
        return;
    for (auto& allocation : allocations) {
        if (allocation.pointer == pointer) {
            live -= allocation.bytes;
            allocation = {};
            return;
        }
    }
}
}  // namespace

extern "C" void* __real__Znwm(size_t);
extern "C" void
__real__ZdlPv(void*);
extern "C" void
__real__ZdlPvm(void*, size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    Allocation* slot = nullptr;
    if (capture) {
        if (++allocation_calls == fail_allocation)
            throw std::bad_alloc();
        if (allocation_calls == cancel_allocation)
            cancel_source->requestCancellation();
        for (auto& allocation : allocations)
            if (!allocation.pointer) {
                slot = &allocation;
                break;
            }
        if (!slot || size > SIZE_MAX - live)
            throw std::bad_alloc();
    }
    auto* pointer = __real__Znwm(size);
    if (slot) {
        *slot = {pointer, size};
        live += size;
        peak = std::max(peak, live);
    }
    return pointer;
}

extern "C" void
__wrap__ZdlPv(void* pointer) {
    Released(pointer);
    __real__ZdlPv(pointer);
}

extern "C" void
__wrap__ZdlPvm(void* pointer, size_t size) {
    Released(pointer);
    __real__ZdlPvm(pointer, size);
}

namespace {
thread_local size_t writes = 0, fail_write = SIZE_MAX;
thread_local int last_written_fd = -1;
thread_local bool fail_map = false, corrupt_key_map = false;
thread_local size_t mappings = 0;
thread_local int corrupt_statistics = -1;
thread_local bool trace_statistics_writes = false;
thread_local uint64_t statistics_write_bytes = 0;
}  // namespace

namespace {
thread_local bool count_reads = false;
thread_local uint64_t read_bytes = 0, header_reads = 0, read_calls = 0,
                      fail_read = UINT64_MAX;
thread_local int counted_fd = -1, read_fault = 0;
}  // namespace

extern "C" ssize_t
__real_pread(int, void*, size_t, off_t);

extern "C" ssize_t
__wrap_pread(int fd, void* bytes, size_t count, off_t offset) {
    if (count_reads && fd == counted_fd && ++read_calls == fail_read) {
        if (read_fault == 0) {
            errno = EIO;
            return -1;
        }
        if (read_fault == 1)
            return 0;
        cancel_source->requestCancellation();
    }
    const auto result = __real_pread(fd, bytes, count, offset);
    if (count_reads && fd == counted_fd && result > 0) {
        read_bytes += result;
        if (offset == 0 && count == 32)
            ++header_reads;
    }
    return result;
}

extern "C" ssize_t
__wrap___pread_chk(
    int fd, void* bytes, size_t count, off_t offset, size_t capacity) {
    if (count > capacity)
        throw std::runtime_error("invalid fortified read extent");
    return __wrap_pread(fd, bytes, count, offset);
}

extern "C" ssize_t
__real_pwrite(int, const void*, size_t, off_t);

extern "C" ssize_t
__wrap_pwrite(int fd, const void* bytes, size_t count, off_t offset) {
    last_written_fd = fd;
    if (trace_statistics_writes)
        statistics_write_bytes += count;
    if (++writes == fail_write) {
        errno = ENOSPC;
        return -1;
    }
    return __real_pwrite(fd, bytes, count, offset);
}

extern "C" void*
__real_mmap(void*, size_t, int, int, int, off_t);

extern "C" void*
__wrap_mmap(
    void* address, size_t count, int prot, int flags, int fd, off_t offset) {
    if (fail_map) {
        errno = ENOMEM;
        return MAP_FAILED;
    }
    auto* result = __real_mmap(address, count, prot, flags, fd, offset);
    if (++mappings == 1 && corrupt_key_map && result != MAP_FAILED) {
        uint8_t byte;
        if (pread(fd, &byte, 1, 0) != 1)
            throw std::runtime_error("key corruption fixture read failed");
        byte ^= 1;
        if (__real_pwrite(fd, &byte, 1, 0) != 1)
            throw std::runtime_error("key corruption fixture write failed");
    }
    if (mappings == 1 && corrupt_statistics >= 0 && result != MAP_FAILED) {
        trace_statistics_writes = true;
        std::array<uint8_t, 28> header;
        if (__real_pread(fd, header.data(), header.size(), 0) !=
            ssize_t(header.size()))
            throw std::runtime_error("statistics fixture read failed");
        const auto put = [&](size_t offset, uint64_t value, unsigned width) {
            for (unsigned i = 0; i < width; ++i)
                header[offset + i] = value >> (8 * i);
        };
        using avocet::detail::byte_codec::Read;
        switch (corrupt_statistics) {
            case 0:
                header[24] ^= 1;
                break;
            case 1:
                put(0, 0, 8);
                break;
            case 2:
                put(8, 0, 8);
                break;
            case 3:
                put(16, 602, 4);
                break;
            case 4:
                put(8, 602, 8);
                break;
            case 5:
                put(0, Read(header, 0, 8) + 1, 8);
                break;
            case 6:
                put(8, Read(header, 8, 8) - 1, 8);
                break;
            case 7:
                put(16, 1, 4);
                put(8, 600, 8);
                break;
            case 8:
                put(20, 601, 4);
                break;
            case 10:
                put(0, UINT64_MAX, 8);
                put(8, uint64_t{1} << 32, 8);
                put(20, UINT32_MAX, 4);
                break;
            case 9: {
                const uint8_t byte = 'q';
                if (__real_pwrite(fd, &byte, 1, 28) != 1)
                    throw std::runtime_error("key fixture write failed");
                break;
            }
        }
        if (corrupt_statistics != 0)
            put(24, ~folly::crc32c(header.data(), 24), 4);
        if (__real_pwrite(fd, header.data(), header.size(), 0) !=
            ssize_t(header.size()))
            throw std::runtime_error("statistics fixture write failed");
    }
    return result;
}

namespace {
using namespace avocet::detail;

void
Require(bool value, const char* message) {
    if (!value)
        throw std::runtime_error(message);
}

bool
Less(const ByteKeyDocument& a, const ByteKeyDocument& b) {
    return std::tie(a.key, a.document, a.position) <
           std::tie(b.key, b.document, b.position);
}

void
Same(std::span<const uint8_t> a, std::span<const uint8_t> b) {
    Require(std::equal(a.begin(), a.end(), b.begin(), b.end()),
            "streamed component bytes differ");
}

void
Check(DictionaryKind kind,
      ByteKeyType type,
      bool positioned,
      size_t inline_bytes,
      size_t terms) {
    std::vector<std::string> keys;
    keys.reserve(terms);
    for (size_t i = 0; i < terms; ++i) {
        std::string key = "shared-prefix-" + std::to_string(i);
        if (i == 0)
            key = "";
        if (i == 1)
            key = std::string("nul\0key", 7);
        if (i == 2)
            key = "中文";
        if (type == ByteKeyType::Bytes && i == 3)
            key = std::string("\xff\x80", 2);
        if (i == 4)
            key = std::string(211, 'k');
        keys.push_back(std::move(key));
    }

    std::vector<ByteKeyDocument> records;
    std::map<std::string, std::set<uint32_t>> oracle;
    if (terms)
        for (uint32_t i = 0; i < 12001; ++i) {
            const auto& key = keys[i % terms];
            const uint32_t doc = i % 601;
            records.push_back({key, doc, positioned ? i % 5 : 0});
            if (i % 7 == 0)
                records.push_back(records.back());
            oracle[key].insert(doc);
        }

    std::mt19937 random(92815);
    std::shuffle(records.begin(), records.end(), random);
    const ByteDictionary memory(
        records, 601, 1024, nullptr, type, positioned, kind, inline_bytes);

    // Runs and their original input disappear before querying the result.
    const auto streamed = [&] {
        ByteBuildRuns runs("/tmp", 1024, 3);
        for (size_t begin = 0; begin < records.size(); begin += 751) {
            const auto end = std::min(records.size(), begin + 751);
            std::sort(records.begin() + begin, records.begin() + end, Less);
            runs.AppendSortedRun(
                std::span(records).subspan(begin, end - begin));
        }
        runs.Merge();
        return ByteDictionary(runs,
                              601,
                              1024,
                              nullptr,
                              type,
                              positioned,
                              kind,
                              inline_bytes,
                              "/tmp");
    }();

    records.clear();
    keys.clear();

    Same(memory.DirectoryData(), streamed.DirectoryData());
    Same(memory.DictionaryData(), streamed.DictionaryData());
    Same(memory.PostingData(), streamed.PostingData());
    Same(memory.PositionData(), streamed.PositionData());
    Require(streamed.TermCount() == oracle.size(),
            "streamed term count differs");

    for (const auto& [key, docs] : oracle) {
        const auto term = streamed.Find(key);
        Require(term && term->document_frequency == docs.size() &&
                    term->min_docid == *docs.begin() &&
                    term->max_docid == *docs.rbegin(),
                "streamed term metadata differs from oracle");
        if (docs.size() > 1) {
            PostingCursor cursor(
                streamed.PostingData().subspan(term->posting.offset,
                                               term->posting.length),
                term->document_frequency,
                term->max_docid,
                term->positions
                    ? std::optional<uint64_t>(term->positions->length)
                    : std::nullopt);
            for (auto doc : docs)
                Require(cursor.Next() == doc,
                        "streamed posting differs from oracle");
            Require(!cursor.Next(), "streamed posting gained docs");
        }
    }
    Require(!streamed.Find("definitely-missing"), "absent key appeared");
}

// Distinct-key storage and both occurrence cursors cross multiple 64KiB windows.
void
LongKeys(DictionaryKind kind) {
    std::array<std::string, 2> keys{std::string(100003, 'a'),
                                    std::string(100003, 'b')};

    std::vector<ByteKeyDocument> records;
    records.reserve(514);
    for (const auto& key : keys)
        for (uint32_t doc = 0; doc < 257; ++doc)
            records.push_back({key, doc, doc % 33});
    const ByteDictionary memory(
        records, 257, 262144, nullptr, ByteKeyType::Utf8, true, kind, 0);

    ByteBuildRuns runs("/tmp", 100003);
    runs.AppendSortedRun(records);
    runs.Merge();
    const ByteDictionary streamed(
        runs, 257, 262144, nullptr, ByteKeyType::Utf8, true, kind, 0, "/tmp");

    Same(memory.DirectoryData(), streamed.DirectoryData());
    Same(memory.DictionaryData(), streamed.DictionaryData());
    Same(memory.PostingData(), streamed.PostingData());
    Same(memory.PositionData(), streamed.PositionData());
}

template <class Action>
void
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code, "stream failure category differs");
        return;
    }
    throw std::runtime_error(
        "expected streamed dictionary failure; cancellation allocation=" +
        std::to_string(cancel_allocation));
}

size_t
FdCount() {
    return std::distance(std::filesystem::directory_iterator("/proc/self/fd"),
                         std::filesystem::directory_iterator{});
}

void
InvalidInputs() {
    for (int invalid = 0; invalid < 5; ++invalid) {
        const std::string key = invalid == 0   ? std::string("\xff", 1)
                                : invalid == 1 ? std::string(1300, 'k')
                                               : "key";
        const std::array<ByteKeyDocument, 1> records{
            {{key, invalid == 2 ? 3u : 1u, invalid == 3 ? 7u : 0u}}};
        ByteBuildRuns runs("/tmp", 2000);
        runs.AppendSortedRun(records);
        runs.Merge();

        const auto before = FdCount();
        Fails(
            [&] {
                ByteDictionary dictionary(runs,
                                          3,
                                          1024,
                                          nullptr,
                                          ByteKeyType::Utf8,
                                          false,
                                          DictionaryKind::Sorted,
                                          0,
                                          invalid == 4 ? "" : "/tmp");
            },
            invalid == 1 ? milvus::Unsupported : milvus::UnexpectedError);
        Require(FdCount() == before, "invalid stream input leaked output file");
    }
    ByteBuildRuns runs("/tmp", 16);
    runs.Merge();
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    milvus::OpContext context(cancel.getToken());
    Fails(
        [&] {
            ByteDictionary dictionary(runs,
                                      3,
                                      1024,
                                      &context,
                                      ByteKeyType::Bytes,
                                      false,
                                      DictionaryKind::Sorted,
                                      0,
                                      "/tmp");
        },
        milvus::FollyCancel);
}

std::vector<ByteKeyDocument>
SmallRecords() {
    std::vector<ByteKeyDocument> records;
    for (const auto key : {"a", "b", "c"})
        for (uint32_t doc = 0; doc < 601; ++doc)
            for (uint32_t pos = 0; pos < 3; ++pos)
                records.push_back({key, doc, pos});
    return records;
}

void
Failures(DictionaryKind kind) {
    const auto records = SmallRecords();
    for (size_t selected : {0, 1, 2, 3}) {
        ByteBuildRuns runs("/tmp", 16);
        runs.AppendSortedRun(records);
        runs.Merge();

        const auto before = FdCount();
        writes = 0;
        fail_write = selected == 0 ? SIZE_MAX : selected;
        fail_map = selected == 0;
        Fails(
            [&] {
                ByteDictionary dictionary(runs,
                                          601,
                                          1024,
                                          nullptr,
                                          ByteKeyType::Utf8,
                                          true,
                                          kind,
                                          0,
                                          "/tmp");
            },
            milvus::InsufficientResource);
        fail_write = SIZE_MAX;
        fail_map = false;
        Require(FdCount() == before, "failed streamed dictionary leaked file");
    }
    size_t total = 0;

    for (size_t fail = 0;; ++fail) {
        ByteBuildRuns runs("/tmp", 16);
        runs.AppendSortedRun(records);
        runs.Merge();

        const auto before = FdCount();
        Require(live == 0, "allocation fixture began dirty");
        fail_allocation = fail == 0 ? SIZE_MAX : fail;
        allocation_calls = 0;
        capture = true;
        bool failed = false;
        try {
            ByteDictionary dictionary(runs,
                                      601,
                                      1024,
                                      nullptr,
                                      ByteKeyType::Utf8,
                                      true,
                                      kind,
                                      0,
                                      "/tmp");
        } catch (const std::bad_alloc&) {
            failed = true;
        }

        capture = false;
        fail_allocation = SIZE_MAX;
        Require(live == 0 && FdCount() == before,
                "streamed dictionary allocation failure leaked");
        if (fail == 0)
            total = allocation_calls;
        else
            Require(failed, "streamed dictionary allocation injection missed");
        if (fail == total)
            break;
    }

    for (size_t point = 1; point <= total; ++point) {
        ByteBuildRuns runs("/tmp", 16);
        runs.AppendSortedRun(records);
        runs.Merge();

        const auto before = FdCount();
        folly::CancellationSource cancel;
        cancel_source = &cancel;
        milvus::OpContext context(cancel.getToken());
        allocation_calls = 0;
        cancel_allocation = point;
        capture = true;
        Fails(
            [&] {
                ByteDictionary dictionary(runs,
                                          601,
                                          1024,
                                          &context,
                                          ByteKeyType::Utf8,
                                          true,
                                          kind,
                                          0,
                                          "/tmp");
            },
            milvus::FollyCancel);

        capture = false;
        cancel_allocation = SIZE_MAX;
        Require(live == 0 && FdCount() == before,
                "cancelled streamed dictionary leaked");
    }
    {
        ByteBuildRuns runs("/tmp", 16);
        runs.AppendSortedRun(records);
        runs.Merge();

        const auto before = FdCount();
        mappings = 0;
        corrupt_key_map = true;
        Fails(
            [&] {
                ByteDictionary dictionary(runs,
                                          601,
                                          1024,
                                          nullptr,
                                          ByteKeyType::Utf8,
                                          true,
                                          kind,
                                          0,
                                          "/tmp");
            },
            milvus::DataFormatBroken);
        corrupt_key_map = false;
        Require(FdCount() == before, "corrupt distinct-key mapping leaked");
    }
    std::cout << "STREAM_ALLOCATIONS kind=" << int(kind)
              << " failures=" << total << '\n';
}

void
Peak(DictionaryKind kind, size_t rows, bool positions) {
    ByteBuildRuns runs("/tmp", 16);
    std::vector<ByteKeyDocument> chunk;
    chunk.reserve(514);
    for (size_t start = 0; start < rows; start += 257) {
        chunk.clear();
        for (size_t doc = start; doc < std::min(rows, start + 257); ++doc) {
            chunk.push_back({"common", uint32_t(doc), 0});
            if (positions)
                chunk.push_back({"common", uint32_t(doc), 3});
        }
        runs.AppendSortedRun(chunk);
    }
    runs.Merge();

    struct stat source {};

    counted_fd = last_written_fd;
    Require(fstat(counted_fd, &source) == 0 && source.st_size > 0,
            "peak source fstat failed");
    read_bytes = header_reads = read_calls = 0;
    count_reads = true;
    Require(live == 0, "peak fixture began dirty");
    peak = 0;
    capture = true;
    {
        ByteDictionary dictionary(runs,
                                  rows,
                                  1024,
                                  nullptr,
                                  ByteKeyType::Utf8,
                                  positions,
                                  kind,
                                  0,
                                  "/tmp");
        capture = count_reads = false;
        const auto term = dictionary.Find("common");
        Require(term && term->document_frequency == rows,
                "peak fixture lost rows");
        Require(peak < 512 * 1024,
                "streamed dictionary materialized occurrences");
    }

    Require(live == 0, "peak fixture leaked");
    const uint64_t scans = positions ? 3 : 2;
    Require(
        header_reads == scans && read_bytes == scans * uint64_t(source.st_size),
        "streamed run scan count or actual bytes differ");
    std::cout << "STREAM_PEAK kind=" << int(kind) << " rows=" << rows
              << " positions=" << positions << " peak=" << peak
              << " scans=" << header_reads << " read_bytes=" << read_bytes
              << '\n';
}

// Corrupt statistics with and without a matching checksum, then verify real data agreement.
void
StatisticsFailures(DictionaryKind kind) {
    const auto records = SmallRecords();
    for (int fault = 0; fault < 11; ++fault) {
        ByteBuildRuns runs("/tmp", 16);
        runs.AppendSortedRun(records);
        runs.Merge();

        const auto before = FdCount();
        mappings = 0;
        corrupt_statistics = fault;
        statistics_write_bytes = 0;
        Fails(
            [&] {
                ByteDictionary dictionary(runs,
                                          601,
                                          1024,
                                          nullptr,
                                          ByteKeyType::Utf8,
                                          true,
                                          kind,
                                          0,
                                          "/tmp");
            },
            milvus::DataFormatBroken);
        corrupt_statistics = -1;
        trace_statistics_writes = false;
        if (fault == 10) {
            std::cout << "STATISTICS_DOMAIN_REJECTION written="
                      << statistics_write_bytes << '\n';
            Require(statistics_write_bytes == 0,
                    "out-of-domain statistics wrote posting payload before "
                    "rejection");
        }
        Require(FdCount() == before, "corrupt term statistics leaked files");
    }
}

// Inject faults into each actual source syscall, including the position value cursor.
void
ReadFailures(DictionaryKind kind) {
    const auto records = SmallRecords();
    uint64_t total = 0;
    for (int fault = 0; fault < 3; ++fault) {
        for (uint64_t point = 0; point <= total; ++point) {
            if (fault && point == 0)
                continue;
            ByteBuildRuns runs("/tmp", 16);
            runs.AppendSortedRun(records);
            runs.Merge();
            counted_fd = last_written_fd;
            const auto before = FdCount();
            folly::CancellationSource source;
            cancel_source = &source;
            milvus::OpContext context(source.getToken());
            read_calls = 0;
            fail_read = point ? point : UINT64_MAX;
            read_fault = fault;
            count_reads = true;
            const auto build = [&] {
                ByteDictionary dictionary(runs,
                                          601,
                                          1024,
                                          &context,
                                          ByteKeyType::Utf8,
                                          true,
                                          kind,
                                          0,
                                          "/tmp");
            };
            if (!point) {
                build();
                total = read_calls;
                Require(total >= 6, "read sweep missed run cursors");
            } else
                Fails(
                    build,
                    fault == 2 ? milvus::FollyCancel : milvus::FileReadFailed);
            count_reads = false;
            fail_read = UINT64_MAX;
            Require(FdCount() == before, "source read failure leaked files");
        }
    }
    std::cout << "RUN_READ_FAILURES kind=" << int(kind) << " calls=" << total
              << '\n';
}

// Long lists straddle both posting-group boundaries and independent term boundaries.
void
MixedPositionGroups(DictionaryKind kind) {
    std::vector<ByteKeyDocument> records;
    for (const auto key : {"a", "z"})
        for (uint32_t document = 0; document < 513; ++document) {
            const uint32_t count =
                document == 255 || document == 256 || document == 511 ? 8193
                : document % 3 == 0                                   ? 257
                                    : document % 3;
            for (uint32_t i = 0; i < count; ++i)
                records.push_back({key, document, i / 2});
        }
    const ByteDictionary memory(
        records, 513, 1024, nullptr, ByteKeyType::Utf8, true, kind, 0);
    ByteBuildRuns runs("/tmp", 16);
    runs.AppendSortedRun(records);
    runs.Merge();
    const ByteDictionary streamed(
        runs, 513, 1024, nullptr, ByteKeyType::Utf8, true, kind, 0, "/tmp");

    Same(memory.DirectoryData(), streamed.DirectoryData());
    Same(memory.DictionaryData(), streamed.DictionaryData());
    Same(memory.PostingData(), streamed.PostingData());
    Same(memory.PositionData(), streamed.PositionData());
}

// Fixture allocation is outside measurement; only dictionary construction is counted.
bool
LongPositionPeak(DictionaryKind kind) {
    constexpr uint32_t count = 1048577;
    ByteBuildRuns runs("/tmp", 16);
    std::vector<ByteKeyDocument> records;
    records.reserve(count);
    for (uint32_t i = 0; i < count; ++i)
        records.push_back({"long", 0, i * 4095});
    runs.AppendSortedRun(records);
    runs.Merge();

    struct stat source {};

    counted_fd = last_written_fd;
    Require(fstat(counted_fd, &source) == 0 && source.st_size > 0,
            "run fixture fstat failed");
    Require(live == 0, "long run fixture began dirty");
    peak = 0;
    read_bytes = header_reads = 0;
    capture = count_reads = true;
    {
        ByteDictionary dictionary(
            runs, 1, 1024, nullptr, ByteKeyType::Utf8, true, kind, 0, "/tmp");
        capture = count_reads = false;
        const auto bytes = dictionary.PositionData();
        Require(bytes.size() == 1607211 &&
                    ~folly::crc32c(bytes.data(), bytes.size()) == 660494581,
                "long run position bytes differ");
        const DocumentPositionGroupView group(
            bytes.first(DocumentPositionHeaderSize(bytes, 1)), bytes.size(), 1);
        const auto info = group.Document(0);
        PositionCursor cursor(bytes.subspan(info.list.offset, info.list.length),
                              info.count,
                              info.last);
        for (uint32_t i = 0; i < count; ++i)
            Require(cursor.Next() == i * 4095, "long run positions differ");
        Require(!cursor.Next(), "long run positions grew");
        Require(header_reads == 3 && read_bytes == 3 * uint64_t(source.st_size),
                "positioned run no longer uses exactly three scans");
    }

    Require(live == 0, "long run fixture leaked");
    std::cout << "RUN_POSITION_PEAK kind=" << int(kind) << " peak=" << peak
              << " read_bytes=" << read_bytes << '\n';
    return peak < 512 * 1024;
}

}  // namespace

TEST(AvocetStreamedByteDictionary, Contracts) {
    bool bounded = true;
    for (auto kind : {DictionaryKind::Sorted, DictionaryKind::BlockTree})
        bounded = LongPositionPeak(kind) && bounded;
    Require(bounded, "run input retained a complete raw position group");
    for (auto kind : {DictionaryKind::Sorted, DictionaryKind::BlockTree})
        for (auto type : {ByteKeyType::Bytes, ByteKeyType::Utf8})
            for (bool positions : {false, true}) {
                if (kind == DictionaryKind::BlockTree &&
                    type == ByteKeyType::Bytes && positions)
                    continue;
                for (size_t budget : {0, 4096})
                    for (size_t terms : {0, 7, 1103})
                        Check(kind, type, positions, budget, terms);
            }
    InvalidInputs();
    for (auto kind : {DictionaryKind::Sorted, DictionaryKind::BlockTree}) {
        Check(kind, ByteKeyType::Utf8, true, 0, 7003);
        LongKeys(kind);
        Failures(kind);
        StatisticsFailures(kind);
        ReadFailures(kind);
        MixedPositionGroups(kind);
        for (bool positions : {false, true}) {
            Peak(kind, 32769, positions);
            Peak(kind, 262145, positions);
        }
    }
}

TEST(AvocetStreamedByteDictionary, FstFileOwnerOutlivesMergedInput) {
    for (auto type : {ByteKeyType::Bytes, ByteKeyType::Utf8})
        for (bool positions : {false, true}) {
            if (positions && type == ByteKeyType::Bytes)
                continue;
            for (size_t inline_bytes : {0, 4096})
                for (size_t terms : {0, 7, 1103})
                    Check(DictionaryKind::Fst,
                          type,
                          positions,
                          inline_bytes,
                          terms);
        }
    LongKeys(DictionaryKind::Fst);
}
