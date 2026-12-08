// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "build/byte_build_runs.h"
#include "engine/built/int64_dictionary.h"
#include "engine/built/numeric_block_tree_dictionary.h"
#include "base/context.h"
#include "filemanager/impl/MemoryOutputStream.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <iostream>
#include <filesystem>
#include <map>
#include <set>
#include <sys/mman.h>
#include <unistd.h>

namespace {
thread_local size_t allocation_limit = SIZE_MAX;
thread_local int write_error = 0;
thread_local folly::CancellationSource* cancel_write = nullptr;
thread_local size_t mapped_bytes = 0;
enum class ReadFault {
    None,
    Short,
    Interrupted,
    Zero,
    IO,
    Resource,
    Cancel,
    Header,
    Key
};
thread_local ReadFault read_fault = ReadFault::None;
thread_local bool capture_statistics = false;
thread_local int statistics_fd = -1;
thread_local size_t statistics_reads = 0;
thread_local folly::CancellationSource* cancel_read = nullptr;
}  // namespace

extern "C" void*
__real_mmap(void*, size_t, int, int, int, off_t);

extern "C" void*
__wrap_mmap(
    void* address, size_t size, int prot, int flags, int fd, off_t offset) {
    mapped_bytes += size;
    return __real_mmap(address, size, prot, flags, fd, offset);
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t bytes) {
    if (bytes > allocation_limit)
        throw std::bad_alloc();
    return __real__Znwm(bytes);
}

extern "C" ssize_t
__real_pwrite(int, const void*, size_t, off_t);

extern "C" ssize_t
__wrap_pwrite(int fd, const void* bytes, size_t count, off_t offset) {
    if (capture_statistics && statistics_fd == -1)
        statistics_fd = fd;
    if (write_error) {
        errno = write_error;
        return -1;
    }
    if (cancel_write)
        cancel_write->requestCancellation();
    return __real_pwrite(fd, bytes, count, offset);
}

extern "C" ssize_t
__real_pread(int, void*, size_t, off_t);

extern "C" ssize_t
__wrap_pread(int fd, void* bytes, size_t count, off_t offset) {
    if (!capture_statistics || fd != statistics_fd)
        return __real_pread(fd, bytes, count, offset);
    ++statistics_reads;
    if (count > 65536)
        throw std::runtime_error(
            "numeric statistics read exceeds bounded window");
    if (read_fault == ReadFault::Interrupted && statistics_reads == 1) {
        errno = EINTR;
        return -1;
    }
    if (read_fault == ReadFault::IO || read_fault == ReadFault::Resource) {
        errno = read_fault == ReadFault::IO ? EIO : ENOMEM;
        return -1;
    }
    if (read_fault == ReadFault::Zero)
        return 0;
    if (read_fault == ReadFault::Short)
        count = std::min(count, size_t{37});
    const auto result = __real_pread(fd, bytes, count, offset);
    if (read_fault == ReadFault::Cancel)
        cancel_read->requestCancellation();
    if (offset == 0 && result > 28) {
        if (read_fault == ReadFault::Header)
            static_cast<uint8_t*>(bytes)[0] ^= 1;
        if (read_fault == ReadFault::Key)
            static_cast<uint8_t*>(bytes)[28] ^= 1;
    }
    return result;
}

extern "C" ssize_t
__real___pread_chk(int, void*, size_t, off_t, size_t);

extern "C" ssize_t
__wrap___pread_chk(
    int fd, void* bytes, size_t count, off_t offset, size_t capacity) {
    if (count > capacity)
        return __real___pread_chk(fd, bytes, count, offset, capacity);
    return __wrap_pread(fd, bytes, count, offset);
}

namespace {
using namespace avocet;
using namespace avocet::detail;

void
Require(bool ok, const char* message) {
    if (!ok)
        throw std::runtime_error(message);
}

size_t
OpenFiles() {
    return std::distance(std::filesystem::directory_iterator("/proc/self/fd"),
                         std::filesystem::directory_iterator{});
}

template <class Action>
void
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code,
                "streamed numeric error category differs");
        return;
    }
    throw std::runtime_error("expected streamed numeric failure");
}

void
Append(ByteBuildRuns& runs, std::vector<KeyDocument> records) {
    for (size_t begin = 0; begin < records.size(); begin += 73) {
        auto chunk = std::span(records).subspan(
            begin, std::min(size_t{73}, records.size() - begin));
        std::sort(chunk.begin(), chunk.end(), [](const auto& a, const auto& b) {
            return std::tie(a.key, a.document) < std::tie(b.key, b.document);
        });
        runs.AppendSortedRun(std::span<const KeyDocument>(chunk));
    }
    runs.Merge();
}

template <class Dictionary, class Layout>
void
Check(NumericKeyType type, Layout layout, bool empty) {
    if constexpr (std::is_constructible_v<Dictionary,
                                          ByteBuildRuns&,
                                          uint64_t,
                                          NumericKeyType,
                                          Layout,
                                          milvus::OpContext*,
                                          const std::string&>) {
        constexpr uint64_t documents = 701;
        std::vector<KeyDocument> records;
        std::map<int64_t, std::set<uint32_t>> model;
        if (!empty) {
            for (int i = 0; i < 1600; ++i) {
                int64_t key = i % 251 - 125;
                if (type == NumericKeyType::Bool)
                    key = i % 2;
                if (type == NumericKeyType::Float32)
                    key = ToOrderKey(float(key) / 3);
                if (type == NumericKeyType::Float64)
                    key = ToOrderKey(double(key) / 3);
                const auto doc = uint32_t(i % 700);
                records.push_back({key, doc});
                records.push_back({key, doc});
                model[key].insert(doc);
            }
            if (type == NumericKeyType::Int64) {
                records.push_back({INT64_MIN, 0});
                model[INT64_MIN].insert(0);
                records.push_back({INT64_MAX, 700});
                model[INT64_MAX].insert(700);
            }
            if (type == NumericKeyType::Float32 ||
                type == NumericKeyType::Float64) {
                for (double value : {-std::numeric_limits<double>::infinity(),
                                     std::numeric_limits<double>::infinity(),
                                     std::numeric_limits<double>::quiet_NaN(),
                                     -0.0}) {
                    const auto key = type == NumericKeyType::Float32
                                         ? ToOrderKey(float(value))
                                         : ToOrderKey(value);
                    records.push_back({key, 700});
                    model[key].insert(700);
                }
            }
        }

        ByteBuildRuns runs("/tmp", 8, 2);
        Append(runs, records);
        Dictionary baseline(records, documents, type, layout, nullptr, "/tmp");
        Dictionary streamed(runs, documents, type, layout, nullptr, "/tmp");
        Require(streamed.TermCount() == model.size() &&
                    streamed.DocumentCount() == documents,
                "streamed numeric counts differ");

        std::array<milvus::MemoryOutputStream, 3> a, b;
        ComponentSink sa{a[0], a[1], a[2]}, sb{b[0], b[1], b[2]};
        baseline.WriteComponents(sa, nullptr);
        streamed.WriteComponents(sb, nullptr);
        for (size_t i = 0; i < 3; ++i) {
            const auto left = a[i].GetData(), right = b[i].GetData();
            Require(std::equal(
                        left.begin(), left.end(), right.begin(), right.end()),
                    "streamed numeric persisted bytes differ from heap "
                    "construction");
        }

        for (const auto& [key, expected] : model) {
            if constexpr (std::same_as<Dictionary, Int64Dictionary>) {
                auto cursor = streamed.Find(key);
                Require(cursor.has_value(), "streamed numeric term missing");
                for (auto doc : expected)
                    Require(cursor->Next() == doc, "streamed posting differs");
                Require(!cursor->Next(),
                        "streamed posting has extra documents");
            } else {
                std::array<uint64_t, (documents + 63) / 64> bitmap{};
                streamed.View().UnionRange(
                    {RangeBound<int64_t>{key}, RangeBound<int64_t>{key}},
                    bitmap,
                    nullptr);
                for (uint32_t doc = 0; doc < documents; ++doc)
                    Require(((bitmap[doc / 64] >> (doc % 64)) & 1) ==
                                expected.contains(doc),
                            "streamed BlockTree range differs from independent "
                            "model");
            }
        }
        if (empty)
            return;

        // Output failures must not poison the immutable sorted source.
        const auto open_files = OpenFiles();
        for (int error : {ENOSPC, EIO}) {
            write_error = error;
            Fails(
                [&] {
                    Dictionary failed(
                        runs, documents, type, layout, nullptr, "/tmp");
                },
                error == ENOSPC ? milvus::InsufficientResource
                                : milvus::FileWriteFailed);
            write_error = 0;
            Require(OpenFiles() == open_files,
                    "failed numeric construction leaked files");
        }

        folly::CancellationSource cancel;
        milvus::OpContext context(cancel.getToken());
        cancel_write = &cancel;
        Fails(
            [&] {
                Dictionary failed(
                    runs, documents, type, layout, &context, "/tmp");
            },
            milvus::FollyCancel);
        cancel_write = nullptr;
        Require(OpenFiles() == open_files,
                "cancelled numeric construction leaked files");

        Dictionary retry(runs, documents, type, layout, nullptr, "/tmp");
        Require(retry.TermCount() == model.size(),
                "streamed numeric retry failed");
    } else {
        Require(false, "numeric dictionary cannot consume sorted runs");
    }
}

template <class Dictionary, class Layout>
void
HighFrequency(Layout layout) {
    if constexpr (std::is_constructible_v<Dictionary,
                                          ByteBuildRuns&,
                                          uint64_t,
                                          NumericKeyType,
                                          Layout,
                                          milvus::OpContext*,
                                          const std::string&>) {
        constexpr uint32_t count = 1000003;
        ByteBuildRuns runs("/tmp", 8);
        {
            std::vector<KeyDocument> records;
            records.reserve(count);
            for (uint32_t i = 0; i < count; ++i) records.push_back({7, i});
            runs.AppendSortedRun(std::span<const KeyDocument>(records));
        }
        runs.Merge();
        allocation_limit = 128 * 1024;
        Dictionary streamed(
            runs, count, NumericKeyType::Int64, layout, nullptr, "/tmp");
        allocation_limit = SIZE_MAX;

        Require(streamed.TermCount() == 1,
                "high frequency numeric term missing");
        if constexpr (std::same_as<Dictionary, Int64Dictionary>) {
            auto cursor = streamed.Find(7);
            Require(cursor.has_value(), "high frequency posting missing");
            for (uint32_t i = 0; i < count; ++i)
                Require(cursor->Next() == i, "high frequency posting differs");
            Require(!cursor->Next(), "high frequency posting added documents");
        } else {
            std::vector<uint64_t> bitmap((count + 63) / 64);
            streamed.View().UnionRange(
                {RangeBound<int64_t>{7}, RangeBound<int64_t>{7}},
                bitmap,
                nullptr);
            Require(
                std::all_of(bitmap.begin(),
                            bitmap.end() - 1,
                            [](uint64_t word) { return word == UINT64_MAX; }) &&
                    bitmap.back() == (uint64_t{1} << (count % 64)) - 1,
                "high frequency BlockTree posting differs");
        }
    }
}

template <class Dictionary, class Layout>
void
Contracts(Layout layout) {
    const std::array<KeyDocument, 1> one{{{2, 1}}};
    ByteBuildRuns runs("/tmp", 8);
    runs.AppendSortedRun(one);
    runs.Merge();
    for (auto type : {NumericKeyType::Bool, static_cast<NumericKeyType>(255)})
        Fails(
            [&] { Dictionary invalid(runs, 2, type, layout, nullptr, "/tmp"); },
            milvus::UnexpectedError);
    Fails(
        [&] {
            Dictionary invalid(
                runs, 1, NumericKeyType::Int64, layout, nullptr, "/tmp");
        },
        milvus::UnexpectedError);
    Fails(
        [&] {
            Dictionary invalid(runs,
                               (uint64_t{1} << 32) + 1,
                               NumericKeyType::Int64,
                               layout,
                               nullptr,
                               "/tmp");
        },
        milvus::Unsupported);
    for (auto key : {std::string("short"), std::string(8, 'x')}) {
        ByteBuildRuns invalid("/tmp", 8);
        const std::array<ByteKeyDocument, 1> raw{
            {{key, 0, key.size() == 8 ? 1u : 0u}}};
        invalid.AppendSortedRun(raw);
        invalid.Merge();
        Fails(
            [&] {
                Dictionary rejected(
                    invalid, 2, NumericKeyType::Int64, layout, nullptr, "/tmp");
            },
            milvus::UnexpectedError);
    }
    ByteBuildRuns empty("/tmp", 8);
    empty.Merge();
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    milvus::OpContext context(cancel.getToken());
    Fails(
        [&] {
            Dictionary rejected(
                empty, 0, NumericKeyType::Int64, layout, &context, "/tmp");
        },
        milvus::FollyCancel);
}

// Unique terms need no posting payload; per-term construction statistics must
// stay in bounded read windows instead of growing the process's mapped set.
template <class Dictionary, class Layout>
void
UniqueTerms(Layout layout) {
    constexpr uint32_t count = 65537;
    std::vector<KeyDocument> records;
    records.reserve(count);
    for (uint32_t i = 0; i < count; ++i)
        records.push_back({int64_t(i) - count / 2, i});
    ByteBuildRuns runs("/tmp", 8);
    runs.AppendSortedRun(std::span<const KeyDocument>(records));
    runs.Merge();
    Dictionary baseline(
        records, count, NumericKeyType::Int64, layout, nullptr, "/tmp");
    mapped_bytes = 0;
    Dictionary streamed(
        runs, count, NumericKeyType::Int64, layout, nullptr, "/tmp");
    Require(mapped_bytes == 0, "numeric construction maps per-term statistics");
    std::array<milvus::MemoryOutputStream, 3> a, b;
    ComponentSink sa{a[0], a[1], a[2]}, sb{b[0], b[1], b[2]};
    baseline.WriteComponents(sa, nullptr);
    streamed.WriteComponents(sb, nullptr);

    for (size_t i = 0; i < a.size(); ++i) {
        const auto left = a[i].GetData(), right = b[i].GetData();
        Require(
            std::equal(left.begin(), left.end(), right.begin(), right.end()),
            "buffered numeric unique-term artifact differs");
    }
}

// Identify the real statistics file at its first write, after source runs are
// complete. Inject at that file's pread boundary, then reuse the immutable input.
template <class Dictionary, class Layout>
void
StatisticsReadFailures(Layout layout) {
    constexpr uint32_t count = 8193;
    std::vector<KeyDocument> records;
    records.reserve(count);
    for (uint32_t i = 0; i < count; ++i) records.push_back({int64_t(i), i});
    ByteBuildRuns runs("/tmp", 8);
    runs.AppendSortedRun(std::span<const KeyDocument>(records));
    runs.Merge();

    const auto files = OpenFiles();
    for (const auto fault : {ReadFault::Short,
                             ReadFault::Interrupted,
                             ReadFault::Zero,
                             ReadFault::IO,
                             ReadFault::Resource,
                             ReadFault::Cancel,
                             ReadFault::Header,
                             ReadFault::Key}) {
        folly::CancellationSource cancel;
        milvus::OpContext context(cancel.getToken());
        cancel_read = &cancel;
        read_fault = fault;
        statistics_fd = -1;
        statistics_reads = 0;
        capture_statistics = true;
        const auto build = [&] {
            Dictionary result(
                runs, count, NumericKeyType::Int64, layout, &context, "/tmp");
            Require(result.TermCount() == count, "statistics retry lost terms");
        };

        switch (fault) {
            case ReadFault::Short:
            case ReadFault::Interrupted:
                build();
                break;
            case ReadFault::Resource:
                Fails(build, milvus::InsufficientResource);
                break;
            case ReadFault::Cancel:
                Fails(build, milvus::FollyCancel);
                break;
            case ReadFault::Header:
            case ReadFault::Key:
                Fails(build, milvus::DataFormatBroken);
                break;
            default:
                Fails(build, milvus::FileReadFailed);
                break;
        }

        capture_statistics = false;
        cancel_read = nullptr;
        read_fault = ReadFault::None;
        Require(statistics_reads > 0,
                "statistics fault did not reach real reads");
        Require(OpenFiles() == files, "statistics failure leaked a descriptor");

        {
            Dictionary retry(
                runs, count, NumericKeyType::Int64, layout, nullptr, "/tmp");
            Require(retry.TermCount() == count,
                    "statistics failure poisoned source run");
        }
        Require(OpenFiles() == files, "statistics retry leaked a descriptor");
    }
}

}  // namespace

TEST(AvocetStreamedNumericDictionary, Contracts) {
    try {
        UniqueTerms<Int64Dictionary>(DictionaryKind::Sorted);
        UniqueTerms<NumericBlockTreeDictionary>(size_t{1024 * 1024});
        StatisticsReadFailures<Int64Dictionary>(DictionaryKind::Sorted);
        StatisticsReadFailures<NumericBlockTreeDictionary>(size_t{1024 * 1024});
        for (auto type : {NumericKeyType::Bool,
                          NumericKeyType::Int8,
                          NumericKeyType::Int16,
                          NumericKeyType::Int32,
                          NumericKeyType::Int64,
                          NumericKeyType::Float32,
                          NumericKeyType::Float64}) {
            for (bool empty : {false, true}) {
                for (auto kind : {DictionaryKind::Sorted,
                                  DictionaryKind::InlineResident,
                                  DictionaryKind::Inline})
                    Check<Int64Dictionary>(type, kind, empty);
                Check<NumericBlockTreeDictionary>(type, size_t{64}, empty);
            }
        }
        Contracts<Int64Dictionary>(DictionaryKind::Sorted);
        Contracts<NumericBlockTreeDictionary>(size_t{64});
        HighFrequency<Int64Dictionary>(DictionaryKind::Sorted);
        HighFrequency<NumericBlockTreeDictionary>(size_t{64});
    } catch (...) {
        allocation_limit = SIZE_MAX;
        write_error = 0;
        cancel_write = nullptr;
        throw;
    }
}
