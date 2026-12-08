// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "posting/posting_list.h"
#include "base/context.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <future>
#include <iostream>
#include <numeric>
#include <random>
#include <stdexcept>
#include <sys/mman.h>
#include <unistd.h>

namespace {
thread_local size_t allocations = 0;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    ++allocations;
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;
using Bytes = std::vector<uint8_t>;

struct Unmap {
    void* data;
    size_t size;

    ~Unmap() {
        munmap(data, size);
    }
};

void
Require(bool value, const char* why) {
    if (!value)
        throw std::runtime_error(why);
}

template <class F>
void
Fails(F action, milvus::ErrorCode code = milvus::DataFormatBroken) {
    try {
        action();
    } catch (const milvus::SegcoreError& error) {
        Require(error.get_error_code() == code,
                "wrong posting inspection error category");
        return;
    }
    throw std::runtime_error("expected posting inspection failure");
}

void
Write(Bytes& bytes, size_t at, uint64_t value, size_t width) {
    for (size_t i = 0; i < width; ++i) {
        bytes.at(at + i) = static_cast<uint8_t>(value);
        value >>= 8;
    }
}

void
Match(std::span<const uint8_t> bytes,
      uint64_t df,
      bool positions,
      uint64_t extent,
      uint32_t first,
      uint32_t last,
      std::optional<uint64_t> position_bytes) {
    const auto before = allocations;
    const auto info = InspectPostingList(bytes, df, positions);
    Require(info.bytes == extent && info.min_docid == first &&
                info.max_docid == last && info.position_bytes == position_bytes,
            "posting inspection differs from input model");
    Require(allocations == before, "posting inspection allocated heap memory");
}

void
Fixtures() {
    const Bytes singleton{
        1, 0, 0, 0, 255, 255, 255, 255, 6, 0, 3, 3, 255, 255, 255, 255, 17, 18};
    Match(singleton, 1, false, 16, UINT32_MAX, UINT32_MAX, {});

    for (bool positions : {false, true})
        Match(Bytes{0, 0, 0, 0, 99},
              0,
              positions,
              4,
              0,
              0,
              positions ? std::optional<uint64_t>(0) : std::nullopt);

    const Bytes positioned{1, 0, 0, 0, 5, 0, 0, 0, 3, 0, 28,
                           0, 0, 0, 0, 0, 0, 0, 3, 0, 5, 99};
    Match(positioned, 1, true, 21, 5, 5, 28);

    Bytes groups{33, 0, 0, 0,  255, 31, 0,   0, 224, 0,
                 0,  0, 0, 32, 0,   0,  233, 0, 0,   0};
    for (size_t i = 0; i < 32; ++i)
        groups.insert(groups.end(), {255, 0, 0, 0, 1, 0, 0});
    groups.insert(groups.end(), {0, 0, 0, 0, 3, 0, 3, 0, 0});
    Match(groups, 8193, false, 253, 0, 8192, {});
}

Bytes
Check(std::span<const uint32_t> documents, bool positions, bool scan = true) {
    std::vector<uint64_t> lengths;
    uint64_t total = 0;
    for (size_t start = 0; start < documents.size(); start += 256) {
        const auto length =
            8 + 20 * std::min(size_t{256}, documents.size() - start) +
            start % 137;
        lengths.push_back(length);
        total += length;
    }

    auto bytes = EncodePostingList(
        documents,
        positions ? std::optional(std::span<const uint64_t>(lengths))
                  : std::nullopt);
    const auto extent = bytes.size();
    const auto tail = EncodePostingList(std::array<uint32_t, 2>{42, 99});
    bytes.insert(bytes.end(), tail.begin(), tail.end());
    const auto first = documents.empty() ? 0 : documents.front(),
               last = documents.empty() ? 0 : documents.back();

    Match(bytes,
          documents.size(),
          positions,
          extent,
          first,
          last,
          positions ? std::optional(total) : std::nullopt);

    const auto info = InspectPostingList(bytes, documents.size(), positions);
    if (scan) {
        PostingCursor cursor{std::span(bytes).first(info.bytes),
                             documents.size(),
                             info.max_docid,
                             info.position_bytes};
        for (const auto document : documents)
            Require(cursor.Next() == document,
                    "derived metadata cannot drive posting cursor");
        Require(!cursor.Next(), "derived list contains extra documents");
    }

    bytes.resize(extent);
    return bytes;
}

void
Generated() {
    std::mt19937_64 random(813579);
    for (bool positions : {false, true}) {
        for (size_t count :
             {0, 1, 2, 255, 256, 257, 8191, 8192, 8193, 16384, 16385, 100000}) {
            std::vector<uint32_t> documents(count);
            uint32_t next = 717;
            for (auto& document : documents) {
                next += 1 + random() % 31;
                document = next;
            }

            Check(documents, positions);
        }
        Check(
            std::array<uint32_t, 3>{
                UINT32_MAX - 100, UINT32_MAX - 2, UINT32_MAX},
            positions);
    }

    for (size_t trial = 0; trial < 160; ++trial) {
        const size_t count = random() % 25000;
        std::vector<uint32_t> documents(count);
        uint32_t next = random() % 100000;
        for (auto& document : documents) {
            next += 1 + random() % 127;
            document = next;
        }

        Check(documents, trial % 2, trial % 7 == 0);
    }
}

void
TruncatedAndCorrupt() {
    for (bool positions : {false, true}) {
        for (size_t count : {0, 1, 257, 8192, 8193}) {
            std::vector<uint32_t> documents(count);
            std::iota(documents.begin(), documents.end(), 100);
            const auto bytes = Check(documents, positions, false);
            for (size_t length = 0; length < bytes.size(); ++length)
                Fails([&] {
                    InspectPostingList(
                        std::span(bytes).first(length), count, positions);
                });

            auto bad = bytes;
            Write(bad, 0, UINT32_MAX, 4);
            Fails([&] { InspectPostingList(bad, count, positions); });
            Fails([&] {
                InspectPostingList(bytes, uint64_t{1} << 33, positions);
            });
        }
    }

    std::vector<uint32_t> documents(257);
    std::iota(documents.begin(), documents.end(), 0);
    const auto short_list = EncodePostingList(documents);
    for (auto [offset, width, value] :
         std::array<std::array<uint64_t, 3>, 6>{{{4, 4, 254},
                                                 {4, 4, UINT32_MAX},
                                                 {8, 2, 0},
                                                 {8, 2, 1086},
                                                 {15, 2, 65535},
                                                 {11, 4, UINT32_MAX}}}) {
        auto bad = short_list;
        Write(bad, offset, value, width);
        Fails([&] { InspectPostingList(bad, 257); });
    }

    auto bad = short_list;
    bad[10] = 255;  // corrupt first body, inspected to derive minimum
    Fails([&] { InspectPostingList(bad, 257); });

    bad = short_list;
    bad[17] = 255;  // later bodies remain lazy
    Match(bad, 257, false, bad.size(), 0, 256, {});
    Fails([&] {
        PostingCursor cursor(bad, 257, 256);
        while (cursor.Next()) {
        }
    });

    const std::array<uint64_t, 2> lengths{5128, 28};
    const auto positioned =
        EncodePostingList(documents, std::span<const uint64_t>(lengths));
    for (auto [offset, value] : std::array<std::array<uint64_t, 2>, 3>{
             {{10, 0}, {25, 0}, {10, UINT64_MAX}}}) {
        bad = positioned;
        Write(bad, offset, value, 8);
        Fails([&] { InspectPostingList(bad, 257, true); });
    }

    documents.resize(16385);
    std::iota(documents.begin(), documents.end(), 0);
    const auto grouped = Check(documents, true, false);

    // Three directory entries: reject non-monotone max, body end and position end, and huge extent.
    for (auto [offset, width, value] :
         std::array<std::array<uint64_t, 3>, 8>{{{4, 4, 0},
                                                 {20, 4, 8191},
                                                 {8, 4, 0},
                                                 {24, 4, 1},
                                                 {40, 4, UINT32_MAX},
                                                 {12, 8, 0},
                                                 {28, 8, 1},
                                                 {44, 8, 0}}}) {
        bad = grouped;
        Write(bad, offset, value, width);
        Fails([&] { InspectPostingList(bad, documents.size(), true); });
    }

    std::iota(documents.begin(), documents.end(), 1);
    bad = EncodePostingList(documents);
    Write(bad, 4, 8191, 4);
    Write(bad, 12, 16383, 4);
    Write(bad, 20, 16384, 4);

    // The directory alone permits a minimum of zero, but the real first docID is one.
    Fails([&] { InspectPostingList(bad, documents.size()); });
}

void
LifetimeAndCancellation() {
    std::vector<uint32_t> documents(20000);
    std::iota(documents.begin(), documents.end(), 19);

    const auto bytes = EncodePostingList(documents);

    const auto info = [&] {
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        auto result =
            InspectPostingList(bytes, documents.size(), false, &context);
        source.requestCancellation();
        return result;
    }();
    Require(info.min_docid == 19 && info.max_docid == 20018,
            "result retained context");

    std::array<std::future<void>, 4> tasks;
    for (auto& task : tasks)
        task = std::async(std::launch::async, [&] {
            for (size_t i = 0; i < 50; ++i)
                Match(bytes,
                      documents.size(),
                      false,
                      bytes.size(),
                      19,
                      20018,
                      {});
        });
    for (auto& task : tasks) task.get();

    folly::CancellationSource cancelled;
    milvus::OpContext context(cancelled.getToken());
    cancelled.requestCancellation();
    Fails([&] { InspectPostingList(bytes, documents.size(), false, &context); },
          milvus::FollyCancel);
}

void
FullDocumentDomain() {
    const auto page_size = sysconf(_SC_PAGESIZE);
    Require(page_size > 0, "page size unavailable");
    const size_t page = static_cast<size_t>(page_size);
    constexpr uint64_t df = uint64_t{1} << 32, blocks = df / 256,
                       groups = blocks / 32;
    for (bool positions : {false, true}) {
        const size_t entry = positions ? 16 : 8, block = positions ? 15 : 7;
        const size_t header = 4 + groups * entry,
                     extent = header + blocks * block;
        const size_t length = (extent + page - 1) / page * page;
        void* mapping = mmap(nullptr,
                             length,
                             PROT_READ | PROT_WRITE,
                             MAP_PRIVATE | MAP_ANONYMOUS,
                             -1,
                             0);
        Require(mapping != MAP_FAILED, "full-domain mmap failed");
        Unmap unmap{mapping, length};
        auto* bytes = static_cast<uint8_t*>(mapping);
        auto write = [&](size_t at, uint64_t value, size_t width) {
            for (size_t i = 0; i < width; ++i) {
                bytes[at + i] = static_cast<uint8_t>(value);
                value >>= 8;
            }
        };

        write(0, blocks, 4);
        for (uint64_t i = 0; i < groups; ++i) {
            write(4 + i * entry, (i + 1) * 8192 - 1, 4);
            write(8 + i * entry, (i + 1) * 32 * block, 4);
            if (positions)
                write(12 + i * entry, (i + 1) * (8192 * 20 + 32 * 8), 8);
        }
        write(header, 255, 4);
        write(header + 4, 1, 2);
        if (positions)
            write(header + 6, 5128, 8);

        // Only directory and first RUN block are materialized; all subsequent payload is inaccessible.
        const size_t protected_offset =
            (header + block + page - 1) / page * page;
        Require(mprotect(mapping, protected_offset, PROT_READ) == 0 &&
                    mprotect(bytes + protected_offset,
                             length - protected_offset,
                             PROT_NONE) == 0,
                "full-domain protection failed");

        Match({bytes, extent},
              df,
              positions,
              extent,
              0,
              UINT32_MAX,
              positions ? std::optional<uint64_t>(df * 20 + blocks * 8)
                        : std::nullopt);
    }
}

void
BoundedReads() {
    const auto page_size = sysconf(_SC_PAGESIZE);
    Require(page_size > 0, "page size unavailable");
    const size_t page = static_cast<size_t>(page_size);

    // Several groups and large bodies leave a full payload page outside directory and first block.
    std::vector<uint32_t> documents(50000);
    uint32_t value = 17;
    for (size_t i = 0; i < documents.size(); ++i) {
        value += 1 + (i * 17) % 50000;
        documents[i] = value;
    }

    const auto bytes = EncodePostingList(documents);
    const size_t length = (bytes.size() + page - 1) / page * page;
    void* mapping = mmap(nullptr,
                         length,
                         PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS,
                         -1,
                         0);
    Require(mapping != MAP_FAILED, "posting mmap failed");
    Unmap unmap{mapping, length};
    std::memcpy(mapping, bytes.data(), bytes.size());
    Require(mprotect(mapping, length, PROT_READ) == 0,
            "posting readonly protection failed");
    const size_t protected_offset =
        (PostingListHeaderSize(documents.size()) + 1091 + page - 1) / page *
        page;
    Require(protected_offset + page < bytes.size(),
            "posting lacks isolated payload page");
    Require(mprotect(static_cast<uint8_t*>(mapping) + protected_offset,
                     page,
                     PROT_NONE) == 0,
            "posting payload protection failed");

    Match({static_cast<const uint8_t*>(mapping), bytes.size()},
          documents.size(),
          false,
          bytes.size(),
          documents.front(),
          documents.back(),
          {});
}
}  // namespace

TEST(AvocetPostingInspection, Contracts) {
    Fixtures();
    Generated();
    TruncatedAndCorrupt();
    LifetimeAndCancellation();
    BoundedReads();
    FullDocumentDomain();
    std::cout << "Posting extent fixtures, 160 generated lists, corruption "
                 "and bounded reads passed\n";
}
