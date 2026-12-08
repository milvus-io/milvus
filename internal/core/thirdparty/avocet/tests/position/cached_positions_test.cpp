// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "position/cached_positions.h"
#include "support/position_driver.h"
#include "position/position_reads.h"
#include "position/document_positions.h"
#include "position/shared_positions.h"
#include "storage/query_batch.h"
#include "base/query_memory.h"
#include "cachinglayer/Manager.h"
#include "common/OpContext.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/hash/Checksum.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <functional>
#include <future>
#include <iostream>
#include <mutex>
#include <new>
#include <random>
#include <type_traits>
#include <unistd.h>

namespace {
std::atomic<size_t> prepare_calls{0};
}

avocet::detail::ReadLease
RealPrepare(avocet::detail::CachedStorage*, std::span<const avocet::detail::ByteRange>, uint64_t, milvus::OpContext*) asm(
    "__real__ZN6avocet6detail13CachedStorage7PrepareESt4spanIKNS0_"
    "9ByteRangeELm18446744073709551615EEmPN6milvus9OpContextE");
avocet::detail::ReadLease
WrapPrepare(avocet::detail::CachedStorage*, std::span<const avocet::detail::ByteRange>, uint64_t, milvus::OpContext*) asm(
    "__wrap__ZN6avocet6detail13CachedStorage7PrepareESt4spanIKNS0_"
    "9ByteRangeELm18446744073709551615EEmPN6milvus9OpContextE");

avocet::detail::ReadLease
WrapPrepare(avocet::detail::CachedStorage* storage,
            std::span<const avocet::detail::ByteRange> ranges,
            uint64_t budget,
            milvus::OpContext* context) {
    prepare_calls.fetch_add(1, std::memory_order_relaxed);
    return RealPrepare(storage, ranges, budget, context);
}

namespace {
thread_local bool reject_allocation = false;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (reject_allocation)
        throw std::bad_alloc();
    return __real__Znwm(size);
}

namespace {
using namespace avocet;
using namespace avocet::detail;
using avocet::test::OpenPositionCursor;
using avocet::test::ReadNext;
using avocet::test::ReadSeek;
template <class T>
concept ImplicitNext = requires(T& cursor) { cursor.Next(); };
template <class T>
concept ImplicitSeek = requires(T& cursor) { cursor.Seek(uint32_t{}); };
constexpr int64_t kCapacity = 128 * kSliceBytes;
using Rows = std::vector<std::vector<uint32_t>>;

void
Require(bool value, const char* why) {
    if (!value)
        throw std::runtime_error(why);
}

template <class F>
void
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        if (e.get_error_code() != code)
            throw std::runtime_error(std::string("wrong failure category: ") +
                                     e.what());
        return;
    }
    throw std::runtime_error("expected operation to fail");
}

void
Write(std::vector<uint8_t>& bytes,
      size_t offset,
      uint64_t value,
      unsigned width) {
    for (unsigned i = 0; i < width; ++i)
        bytes.at(offset + i) = value >> (8 * i);
}

struct Fixture {
    std::vector<uint8_t> bytes = std::vector<uint8_t>(19, 0xa5);
    ByteTermDescriptor term{};
    std::vector<Region> groups;

    explicit Fixture(const Rows& rows, bool shared = false) {
        term.document_frequency = rows.size();
        term.positions = Region{bytes.size(), 0};
        for (size_t start = 0; start < rows.size(); start += 256) {
            const auto count = std::min(size_t{256}, rows.size() - start);
            std::array<std::span<const uint32_t>, 256> input;
            for (size_t i = 0; i < count; ++i) input[i] = rows[start + i];
            const auto encoded =
                shared
                    ? EncodeSharedPositionGroup(std::span(input).first(count))
                    : EncodeDocumentPositionGroup(
                          std::span(input).first(count));
            groups.push_back(
                {bytes.size() - term.positions->offset, encoded.size()});
            bytes.insert(bytes.end(), encoded.begin(), encoded.end());
        }
        term.positions->length = bytes.size() - term.positions->offset;
    }
};

struct Input : milvus::MemoryInputStream {
    explicit Input(std::span<const uint8_t> entry)
        : MemoryInputStream(nullptr, 0), bytes(7, 0xa7) {
        bytes.insert(bytes.end(), entry.begin(), entry.end());
        logical_size = bytes.size();
    }

    std::vector<uint8_t> bytes;
    size_t logical_size, max_read = SIZE_MAX;
    std::function<void(size_t)> on_read;
    std::mutex mutex;
    std::vector<Region> reads;

    size_t
    Size() const override {
        return logical_size;
    }

    size_t
    ReadAt(void* dst, size_t offset, size_t count) override {
        Require(offset <= logical_size && count <= logical_size - offset &&
                    count <= 2 * kSliceBytes,
                "unbounded/outside source read");
        {
            std::lock_guard lock(mutex);
            reads.push_back({offset - 7, count});
        }
        if (on_read)
            on_read(offset - 7);
        const auto n = std::min(count, max_read);
        std::memset(dst, 0, n);
        if (offset < bytes.size())
            std::memcpy(
                dst, bytes.data() + offset, std::min(n, bytes.size() - offset));
        return n;
    }
};

struct Harness {
    std::shared_ptr<Input> input;
    std::unique_ptr<CachedStorage> storage;

    Harness(std::span<const uint8_t> bytes,
            CacheBacking backing,
            bool async = false,
            uint64_t logical_bytes = 0,
            bool corrupt_crc = false)
        : input(std::make_shared<Input>(bytes)) {
        if (logical_bytes)
            input->logical_size = 7 + logical_bytes;
        const auto crc = ~folly::crc32c(bytes.data(), bytes.size());
        std::vector<CachedEntry> entries(3, {{input, 7, 0, 0}, true});
        entries.push_back(
            {{input, 7, input->logical_size - 7, crc ^ uint32_t(corrupt_crc)},
             true});
        storage = std::make_unique<CachedStorage>(
            std::move(entries),
            backing,
            backing == CacheBacking::LocalFile ? "/tmp" : "",
            kSliceBytes,
            async ? std::make_shared<folly::CPUThreadPoolExecutor>(2)
                  : nullptr);
    }
};

CachedPositionCursor
Cursor(Harness& h,
       const Fixture& f,
       uint64_t ordinal,
       uint64_t budget = 2 * kSliceBytes,
       milvus::OpContext* ctx = nullptr) {
    return OpenPositionCursor(*h.storage,
                              h.input->Size() - 7,
                              f.term,
                              ordinal,
                              f.groups.at(ordinal / 256),
                              budget,
                              ctx);
}

void
NoLeaks() {
    auto& manager = milvus::cachinglayer::Manager::GetInstance();
    const milvus::cachinglayer::ResourceUsage all{kCapacity, kCapacity};
    Require(manager.ReserveLoadingResourceWithTimeout(
                all, std::chrono::milliseconds(0)),
            "cache resources leaked");
    manager.ReleaseLoadingResource(all);
}

// Query-owned reads preserve forward/duplicate semantics without hidden preparation.
void
ExplicitAdvance(CacheBacking backing,
                bool async,
                const Rows& rows,
                const Fixture& f) {
    Harness h(f.bytes, backing, async);
    auto cursor = Cursor(h, f, 0);
    Require(cursor.HasLazyGroups(),
            "explicit position fixture must need lazy groups");
    for (size_t rank :
         {size_t{0}, size_t{8192}, size_t{16384}, rows[0].size() - 1}) {
        const auto reads = h.input->reads.size();
        const auto prepares = prepare_calls.load();
        reject_allocation = true;
        Require(!cursor.SeekBuffered(rows[0][rank]),
                "unprepared position seek returned a value");
        const auto plan = cursor.PlanSeek(rows[0][rank]);
        Require(plan && plan->group == rank / 8192,
                "position seek planned the wrong group");
        const auto again = cursor.PlanSeek(rows[0][rank]);
        Require(again && again->group == plan->group &&
                    again->range.offset == plan->range.offset &&
                    cursor.Count() == rows[0].size(),
                "planning changed position state");
        reject_allocation = false;
        Require(h.input->reads.size() == reads && prepare_calls == prepares,
                "buffered position seek or planning accessed storage");

        auto lease = h.storage->Prepare(
            std::array{plan->range}, 2 * kSliceBytes, nullptr);
        const auto prepared = prepare_calls.load();
        reject_allocation = true;
        cursor.DecodeGroup(plan->group, std::move(lease));
        const auto* found = cursor.SeekBuffered(rows[0][rank]);
        Require(found && *found == rows[0][rank],
                "prepared position seek differs");
        const auto* retained = cursor.SeekBuffered(0);
        Require(retained && *retained == rows[0][rank],
                "buffered position seek rewound");
        reject_allocation = false;
        Require(prepare_calls == prepared,
                "position decode fetched prepared bytes again");
    }

    Require(!cursor.NextBuffered() && !cursor.PlanNext() &&
                !cursor.SeekBuffered(0) && !cursor.PlanSeek(0),
            "position end-of-list was not sticky");

    auto past_end = Cursor(h, f, 0);
    Require(!past_end.SeekBuffered(UINT32_MAX) &&
                !past_end.PlanSeek(UINT32_MAX) && !past_end.SeekBuffered(0) &&
                !past_end.PlanSeek(0),
            "position seek past max rewound");

    auto scan = Cursor(h, f, 0);
    Require(!scan.NextBuffered(), "fresh position scan loaded its body");
    const auto first = scan.PlanNext();
    Require(first && first->group == 0,
            "position scan skipped its first group");
    scan.DecodeGroup(
        first->group,
        h.storage->Prepare(std::array{first->range}, 2 * kSliceBytes, nullptr));
    const auto prepared = prepare_calls.load();
    reject_allocation = true;
    for (size_t rank = 0; rank < 8192; ++rank)
        Require(scan.NextBuffered() == rows[0][rank],
                "prepared position scan differs");
    Require(!scan.NextBuffered(),
            "position scan implicitly read another group");
    const auto next = scan.PlanNext();
    Require(next && next->group == 1 && prepare_calls == prepared,
            "position scan plan accessed storage");
    reject_allocation = false;
    scan.DecodeGroup(
        next->group,
        h.storage->Prepare(std::array{next->range}, 2 * kSliceBytes, nullptr));
    Require(scan.NextBuffered() == rows[0][8192],
            "prepared position group skipped a value");

    const Rows small{{7}, {UINT32_MAX}, {0, 0, 2, UINT32_MAX, UINT32_MAX}};
    for (bool shared : {false, true}) {
        Fails([&] { const Fixture invalid(Rows{{}}, shared); },
              milvus::UnexpectedError);
        const Fixture small_fixture(small, shared);
        Harness short_storage(small_fixture.bytes, backing, async);
        for (size_t row = 0; row < small.size(); ++row) {
            auto short_cursor = Cursor(short_storage, small_fixture, row);
            const auto before = prepare_calls.load();
            reject_allocation = true;
            for (const auto value : small[row])
                Require(short_cursor.NextBuffered() == value,
                        "inline/shared/duplicate position scan differs");
            Require(!short_cursor.NextBuffered() && !short_cursor.PlanNext() &&
                        !short_cursor.SeekBuffered(0) &&
                        !short_cursor.PlanSeek(0) && prepare_calls == before,
                    "short position cursor read or rewound after EOF");
            reject_allocation = false;
        }

        auto duplicates = Cursor(short_storage, small_fixture, 2);
        const auto before = prepare_calls.load();
        reject_allocation = true;
        const auto* maximum = duplicates.SeekBuffered(UINT32_MAX);
        Require(maximum && *maximum == UINT32_MAX &&
                    duplicates.NextBuffered() == UINT32_MAX &&
                    !duplicates.NextBuffered() && !duplicates.PlanSeek(0) &&
                    prepare_calls == before,
                "buffered position seek lost a duplicate maximum or confused "
                "it with EOF");
        reject_allocation = false;
    }

    folly::CancellationSource cancel;
    milvus::OpContext context(cancel.getToken());
    auto cancelled = Cursor(h, f, 0, 2 * kSliceBytes, &context);
    cancel.requestCancellation();
    const auto before = prepare_calls.load();
    Fails([&] { cancelled.NextBuffered(); }, milvus::FollyCancel);
    Fails([&] { cancelled.SeekBuffered(0); }, milvus::FollyCancel);
    Fails([&] { cancelled.PlanNext(); }, milvus::FollyCancel);
    Fails([&] { cancelled.PlanSeek(0); }, milvus::FollyCancel);
    Require(prepare_calls == before,
            "cancelled position planning prepared storage");
}

void
BatchHeaders(CacheBacking backing, bool async) {
    using Request = CachedPositionReader::GroupRequest;
    PositionReads::PrepareBatch({}, {});
    Rows rows(513);
    for (size_t i = 0; i < rows.size(); ++i)
        rows[i] = {
            static_cast<uint32_t>(i), static_cast<uint32_t>(i), UINT32_MAX};
    for (bool shared : {false, true})
        for (bool same : {false, true}) {
            const Fixture f(rows, shared);
            std::vector<uint8_t> bytes(3 * kSliceBytes, 0);
            auto first = f.term, second = f.term;
            first.positions->offset = 0;
            second.positions->offset = same ? 0 : 2 * kSliceBytes;
            for (const auto& term : {first, second})
                std::copy_n(f.bytes.data() + f.term.positions->offset,
                            f.term.positions->length,
                            bytes.data() + term.positions->offset);
            Harness h(bytes, backing, async);
            QueryMemoryResource memory(kSliceBytes);
            std::optional<CachedPositionCursor> detached;
            {
                std::vector<CachedPositionReader> readers;
                readers.reserve(3);
                for (const auto& term : {first, second, first})
                    readers.emplace_back(*h.storage,
                                         bytes.size(),
                                         term,
                                         2 * kSliceBytes,
                                         nullptr,
                                         memory);
                const std::array requests{Request{0, f.groups[0]},
                                          Request{1, f.groups[0]},
                                          Request{2, f.groups[0]}};

                prepare_calls = 0;
                PositionReads::PrepareBatch(readers, requests);
                Require(prepare_calls <= 1,
                        "header batch reacquired storage per reader");
                Require(readers[2].Count(2, f.groups[0]) == 3,
                        "duplicate header window lost its clause");
                Require(h.input->reads.size() == (same ? 1 : 2),
                        "batch fetched extra header slices");

                const auto used = memory.Used();
                reject_allocation = true;
                PositionReads::PrepareBatch(readers, requests);
                reject_allocation = false;
                Require(memory.Used() == used,
                        "warm header batch retained scratch");
                Require(readers[0].Count(0, f.groups[0]) == 3 &&
                            readers[1].Count(1, f.groups[0]) == 3,
                        "batch count differs");

                detached.emplace(
                    PositionReads::Open(readers[0], 0, f.groups[0]));
                auto moved = std::move(readers[0]);
                readers.clear();
                h.storage->Evict();
                const auto reads = h.input->reads.size();
                Require(moved.Count(0, f.groups[0]) == 3 &&
                            h.input->reads.size() == reads,
                        "moved reader lost header");

                CachedPositionReader other(*h.storage,
                                           bytes.size(),
                                           second,
                                           2 * kSliceBytes,
                                           nullptr,
                                           memory);
                PositionReads::Prepare(other, 1, f.groups[0]);
                Require(other.Count(1, f.groups[0]) == 3,
                        "reopened second header differs");
                Require(h.input->reads.size() == reads + (same ? 0 : 1),
                        "reader retained an unrelated header window");
                Require(ReadNext(*h.storage,
                                 PositionReads::Open(moved, 256, f.groups[1]),
                                 2 * kSliceBytes,
                                 nullptr) == 256,
                        "group change after batch differs");
            }

            h.storage->Evict();
            Require(
                ReadNext(*h.storage, *detached, 2 * kSliceBytes, nullptr) ==
                        0 &&
                    ReadNext(*h.storage, *detached, 2 * kSliceBytes, nullptr) ==
                        0 &&
                    ReadSeek(*h.storage,
                             *detached,
                             UINT32_MAX,
                             2 * kSliceBytes,
                             nullptr) == UINT32_MAX &&
                    !ReadNext(*h.storage, *detached, 2 * kSliceBytes, nullptr),
                "position cursor borrowed expired batch reader");
            detached.reset();
            Require(memory.Used() == 0,
                    "batch header owners leaked query memory");

            Harness cold(bytes, backing, async);
            std::array readers{CachedPositionReader(*cold.storage,
                                                    bytes.size(),
                                                    first,
                                                    2 * kSliceBytes,
                                                    nullptr,
                                                    memory),
                               CachedPositionReader(*cold.storage,
                                                    bytes.size(),
                                                    second,
                                                    2 * kSliceBytes,
                                                    nullptr,
                                                    memory)};
            std::array requests{Request{0, f.groups[0]},
                                Request{rows.size(), f.groups[0]}};

            Fails([&] { PositionReads::PrepareBatch(readers, requests); },
                  milvus::UnexpectedError);
            requests[1] = {1, {second.positions->length + 1, 1}};
            Fails([&] { PositionReads::PrepareBatch(readers, requests); },
                  milvus::DataFormatBroken);
            Fails(
                [&] {
                    PositionReads::PrepareBatch(std::span(readers).first(1),
                                                requests);
                },
                milvus::UnexpectedError);
            Require(cold.input->reads.empty(),
                    "batch read headers before validating all requests");

            folly::CancellationSource cancel;
            milvus::OpContext context(cancel.getToken());
            std::array cancelled{CachedPositionReader(*cold.storage,
                                                      bytes.size(),
                                                      first,
                                                      2 * kSliceBytes,
                                                      &context,
                                                      memory),
                                 CachedPositionReader(*cold.storage,
                                                      bytes.size(),
                                                      second,
                                                      2 * kSliceBytes,
                                                      &context,
                                                      memory)};
            requests[1] = {1, f.groups[0]};
            cancel.requestCancellation();
            Fails([&] { PositionReads::PrepareBatch(cancelled, requests); },
                  milvus::FollyCancel);
            Require(cold.input->reads.empty(),
                    "cancelled header batch read source");
        }

    const Fixture f(rows);
    auto term = f.term;
    term.positions->offset = kSliceBytes - 5;
    std::vector<uint8_t> bytes(term.positions->offset + term.positions->length,
                               0);
    std::copy_n(f.bytes.data() + f.term.positions->offset,
                f.term.positions->length,
                bytes.data() + term.positions->offset);
    Harness tail(bytes, backing, async);
    QueryMemoryResource memory(kSliceBytes);
    const std::array requests{Request{0, f.groups[0]}, Request{1, f.groups[0]}};
    {
        std::array readers{CachedPositionReader(*tail.storage,
                                                bytes.size(),
                                                term,
                                                kSliceBytes,
                                                nullptr,
                                                memory),
                           CachedPositionReader(*tail.storage,
                                                bytes.size(),
                                                term,
                                                kSliceBytes,
                                                nullptr,
                                                memory)};

        Fails([&] { PositionReads::PrepareBatch(readers, requests); },
              milvus::InsufficientResource);
        Require(tail.input->reads.size() == 1,
                "over-budget complete header read beyond its prefix slice");
    }
    {
        std::array readers{CachedPositionReader(*tail.storage,
                                                bytes.size(),
                                                term,
                                                3 * kSliceBytes / 2,
                                                nullptr,
                                                memory),
                           CachedPositionReader(*tail.storage,
                                                bytes.size(),
                                                term,
                                                3 * kSliceBytes / 2,
                                                nullptr,
                                                memory)};

        PositionReads::PrepareBatch(readers, requests);
        auto tail_cursor = PositionReads::Open(readers[0], 0, f.groups[0]);
        Require(ReadSeek(*tail.storage,
                         tail_cursor,
                         UINT32_MAX,
                         3 * kSliceBytes / 2,
                         nullptr) == UINT32_MAX &&
                    readers[1].Count(1, f.groups[0]) == 3,
                "fitting short final header slice was rejected or misread");
    }
    Require(memory.Used() == 0, "short-tail batch leaked query memory");
}

void
BatchBodies(CacheBacking backing, bool async) {
    using Request = CachedPositionReader::GroupRequest;
    const Rows rows{{0, 0, UINT32_MAX}, {3, 9, UINT32_MAX}};
    for (bool shared : {false, true}) {
        const Fixture f(rows, shared);
        const auto group = std::span(f.bytes).subspan(f.term.positions->offset);
        const auto header =
            shared ? SharedPositionHeaderSize(group, rows.size())
                   : DocumentPositionHeaderSize(group, rows.size());
        auto first = f.term, second = f.term;
        first.positions->offset = kSliceBytes - header;
        second.positions->offset = 3 * kSliceBytes - header;
        std::vector<uint8_t> bytes(
            second.positions->offset + second.positions->length, 0);
        for (const auto& term : {first, second})
            std::copy(group.begin(),
                      group.end(),
                      bytes.begin() + term.positions->offset);
        const std::array requests{Request{0, f.groups[0]},
                                  Request{1, f.groups[0]}};
        QueryMemoryResource memory(kSliceBytes);
        for (uint64_t budget : {kSliceBytes, 2 * kSliceBytes}) {
            Harness h(bytes, backing, async);
            {
                std::pmr::vector<CachedPositionCursor> output(&memory);
                PositionReads::OpenBatch({}, {}, output);
                {
                    std::array readers{CachedPositionReader(*h.storage,
                                                            bytes.size(),
                                                            first,
                                                            budget,
                                                            nullptr,
                                                            memory),
                                       CachedPositionReader(*h.storage,
                                                            bytes.size(),
                                                            second,
                                                            budget,
                                                            nullptr,
                                                            memory)};
                    Fails(
                        [&] {
                            PositionReads::OpenBatch(
                                std::span(readers).first(1), requests, output);
                        },
                        milvus::UnexpectedError);
                    Require(h.input->reads.empty(),
                            "invalid body batch read source");

                    PositionReads::PrepareBatch(readers, requests);
                    prepare_calls = 0;
                    PositionReads::OpenBatch(readers, requests, output);
                    Require(prepare_calls <= (budget == kSliceBytes ? 2u : 1u),
                            "body batch reacquired storage per cursor");
                    Require(output.size() == 2 && h.input->reads.size() == 4,
                            "body batch omitted or overread slices");
                    Fails(
                        [&] {
                            PositionReads::OpenBatch(readers, requests, output);
                        },
                        milvus::UnexpectedError);
                }

                h.storage->Evict();
                for (size_t i = 0; i < rows.size(); ++i) {
                    auto moved = std::move(output[i]);
                    for (auto expected : rows[i])
                        Require(ReadNext(*h.storage, moved, budget, nullptr) ==
                                    expected,
                                "batch cursor order/lifetime differs");
                    Require(!ReadNext(*h.storage, moved, budget, nullptr),
                            "batch cursor has extra position");
                }
                Require(h.input->reads.size() == 4,
                        "detached batch cursor reloaded its body");
            }
            Require(memory.Used() == 0, "body batch leaked query memory");
        }

        // Warm headers must not let a body batch bypass source/configuration checks.
        for (int mismatch = 0; mismatch < 4; ++mismatch) {
            Harness h(bytes, backing, async), other(bytes, backing, async);
            QueryMemoryResource other_memory(kSliceBytes);
            milvus::OpContext context;
            std::array readers{
                CachedPositionReader(*h.storage,
                                     bytes.size(),
                                     first,
                                     2 * kSliceBytes,
                                     nullptr,
                                     memory),
                CachedPositionReader(
                    mismatch == 0 ? *other.storage : *h.storage,
                    bytes.size(),
                    second,
                    mismatch == 1 ? kSliceBytes : 2 * kSliceBytes,
                    mismatch == 2 ? &context : nullptr,
                    mismatch == 3 ? other_memory : memory)};
            for (size_t i = 0; i < readers.size(); ++i) {
                PositionReads::Prepare(
                    readers[i], requests[i].ordinal, requests[i].group);
                Require(readers[i].Count(requests[i].ordinal,
                                         requests[i].group) == 3,
                        "warm count differs");
            }

            const auto reads =
                h.input->reads.size() + other.input->reads.size();
            std::pmr::vector<CachedPositionCursor> output(&memory);
            Fails([&] { PositionReads::OpenBatch(readers, requests, output); },
                  milvus::UnexpectedError);
            Require(h.input->reads.size() + other.input->reads.size() == reads,
                    "mixed batch performed body I/O");
        }
    }
}

void
SharedBodyBoundary(CacheBacking backing, bool async) {
    Rows rows(1, std::vector<uint32_t>(256));
    for (size_t i = 0; i < rows[0].size(); ++i) rows[0][i] = i + 1;
    Fixture f(rows, true);
    const auto group = std::span(f.bytes).subspan(f.term.positions->offset);
    const auto header = SharedPositionHeaderSize(group, 1);
    const SharedPositionGroupView layout(group.first(header), group.size(), 1);
    const auto second = layout.Block(1).bytes;
    const auto shift = kSliceBytes - second.offset - f.term.positions->offset;
    f.bytes.insert(f.bytes.begin(), shift, 0xa5);
    f.term.positions->offset += shift;

    for (bool batch : {false, true}) {
        Harness h(f.bytes, backing, async);
        QueryMemoryResource memory(kSliceBytes);
        std::array readers{CachedPositionReader(*h.storage,
                                                f.bytes.size(),
                                                f.term,
                                                kSliceBytes,
                                                nullptr,
                                                memory),
                           CachedPositionReader(*h.storage,
                                                f.bytes.size(),
                                                f.term,
                                                kSliceBytes,
                                                nullptr,
                                                memory)};
        const std::array requests{
            CachedPositionReader::GroupRequest{0, f.groups[0]},
            CachedPositionReader::GroupRequest{0, f.groups[0]}};

        PositionReads::PrepareBatch(readers, requests);
        std::pmr::vector<CachedPositionCursor> output(&memory);
        prepare_calls = 0;
        if (batch)
            PositionReads::OpenBatch(readers, requests, output);
        else
            output.push_back(PositionReads::Open(readers[0], 0, f.groups[0]));

        Require(prepare_calls <= 1,
                "retained shared prefix was acquired again");
        Require(h.input->reads.size() == 2,
                "shared prefix consumed body budget");

        h.storage->Evict();
        for (auto& cursor : output) {
            for (const auto expected : rows[0])
                Require(ReadNext(*h.storage, cursor, kSliceBytes, nullptr) ==
                            expected,
                        "split shared body differs");
            Require(!ReadNext(*h.storage, cursor, kSliceBytes, nullptr),
                    "split shared body has extra positions");
        }
    }
}

struct DeferredPositionReads final : Input {
    using Input::Input;
    std::array<std::promise<void>, 2> issued;
    std::array<folly::Promise<folly::Unit>, 2> release;
    bool defer = true, fail = false;

    folly::SemiFuture<size_t>
    ReadAtAsync(void* dst, size_t offset, size_t size) override {
        if (!defer ||
            (offset != 7 + kSliceBytes && offset != 7 + 3 * kSliceBytes))
            return folly::makeSemiFutureWith(
                [=, this] { return Input::ReadAt(dst, offset, size); });

        const size_t i = offset == 7 + kSliceBytes ? 0 : 1;
        Require(size == std::min(kSliceBytes, Size() - offset),
                "batched position read exceeded its slice");
        auto ready =
            release[i].getSemiFuture().deferValue([=, this](folly::Unit) {
                if (fail && i == 0)
                    throw milvus::SegcoreError(milvus::FileReadFailed,
                                               "injected position read");
                return Input::ReadAt(dst, offset, size);
            });
        issued[i].set_value();
        return ready;
    }
};

void
ClippedBatchPlans(CacheBacking backing) {
    const std::vector<uint8_t> bytes(7 * kSliceBytes / 2, 0);
    Harness h(bytes, backing);
    const auto check = [&](std::span<const ByteRange> windows,
                           size_t begin,
                           uint64_t budget,
                           size_t expected) {
        const auto reads = h.input->reads.size();
        reject_allocation = true;
        const auto end = BatchEnd(windows, begin, budget, *h.storage);
        reject_allocation = false;
        Require(end == expected && h.input->reads.size() == reads,
                "clipped batch plan allocated, read source or chose the wrong "
                "prefix");

        // Actual cache admission independently validates the planned union's charge.
        auto lease = h.storage->Prepare(
            windows.subspan(begin, end - begin), budget, nullptr);
        if (end < windows.size())
            Fails(
                [&] {
                    h.storage->Prepare(windows.subspan(begin, end - begin + 1),
                                       budget,
                                       nullptr);
                },
                milvus::InsufficientResource);
    };

    const std::array disjoint{ByteRange{3, 0, kSliceBytes},
                              ByteRange{3, 3 * kSliceBytes, kSliceBytes / 2}};
    check(disjoint, 0, 3 * kSliceBytes / 2, 2);
    check(disjoint, 0, 3 * kSliceBytes / 2 - 1, 1);
    check(disjoint, 1, kSliceBytes / 2, 2);

    const std::array overlap{ByteRange{3, 0, 2 * kSliceBytes},
                             ByteRange{3, kSliceBytes, 2 * kSliceBytes},
                             ByteRange{3, 3 * kSliceBytes, kSliceBytes / 2}};
    check(overlap, 0, 7 * kSliceBytes / 2, 3);
    check(overlap, 0, 5 * kSliceBytes / 2, 1);
    check(overlap, 1, 5 * kSliceBytes / 2, 3);

    const std::array nested{ByteRange{3, 2 * kSliceBytes, 3 * kSliceBytes / 2},
                            ByteRange{3, 3 * kSliceBytes, kSliceBytes / 2},
                            ByteRange{3, 3 * kSliceBytes, kSliceBytes / 2}};
    check(nested, 0, 3 * kSliceBytes / 2, 3);
    Fails([&] { BatchEnd(nested, 0, kSliceBytes, *h.storage); },
          milvus::InsufficientResource);
    Fails(
        [&] {
            h.storage->Prepare(
                std::span(nested).first(1), kSliceBytes, nullptr);
        },
        milvus::InsufficientResource);
}
enum class PositionBatchStage { Groups, Headers, Opening };

void
ColdPositionBatch(CacheBacking backing,
                  PositionBatchStage stage,
                  uint64_t budget,
                  uint64_t tail_bytes,
                  bool combined,
                  bool fail = false,
                  bool cancel = false,
                  bool shared = false) {
    Rows rows(stage == PositionBatchStage::Opening ? 3 : 1,
              std::vector<uint32_t>(shared ? 256 : 16384));
    for (size_t i = 0; i < rows[0].size(); ++i) rows[0][i] = 4 * i;
    if (stage == PositionBatchStage::Opening) {
        rows[1] = {17};
        for (size_t i = 0; i < rows[2].size(); ++i) rows[2][i] = 4 * i + 1;
    }

    const Fixture f(rows, shared);
    const auto group = std::span(f.bytes).subspan(f.term.positions->offset);
    const auto header = shared ? SharedPositionHeaderSize(group, rows.size())
                               : DocumentPositionHeaderSize(group, rows.size());
    auto first = f.term, second = f.term;
    const auto before = stage == PositionBatchStage::Headers ? 0
                        : stage == PositionBatchStage::Opening
                            ? header
                            : header + PositionListHeaderSize(rows[0].size());
    first.positions->offset = kSliceBytes - before;
    second.positions->offset = 3 * kSliceBytes - before;
    Require(group.size() - before <= tail_bytes,
            "position fixture exceeds its final slice");
    std::vector<uint8_t> bytes(3 * kSliceBytes + tail_bytes, 0);
    for (const auto& term : {first, second})
        std::copy(
            group.begin(), group.end(), bytes.begin() + term.positions->offset);

    auto input = std::make_shared<DeferredPositionReads>(bytes);
    input->fail = fail;
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    std::vector<CachedEntry> entries(3, {{input, 7, 0, 0}, true});
    entries.push_back(
        {{input, 7, bytes.size(), ~folly::crc32c(bytes.data(), bytes.size())},
         true});
    CachedStorage storage(std::move(entries),
                          backing,
                          backing == CacheBacking::LocalFile ? "/tmp" : "",
                          kSliceBytes,
                          pool);
    QueryMemoryResource memory(kSliceBytes);
    const std::array<std::optional<uint32_t>, 2> targets{50000, 17};
    const std::array<std::optional<uint32_t>, 2> expected{50000, 20};
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());

    const auto execute = [&](milvus::OpContext* ctx, bool evict = false) {
        // Input order deliberately differs from physical order.
        if (stage == PositionBatchStage::Headers) {
            std::array readers{
                CachedPositionReader(
                    storage, bytes.size(), second, budget, ctx, memory),
                CachedPositionReader(
                    storage, bytes.size(), first, budget, ctx, memory)};
            const std::array requests{
                CachedPositionReader::GroupRequest{0, f.groups[0]},
                CachedPositionReader::GroupRequest{0, f.groups[0]}};
            prepare_calls = 0;
            PositionReads::PrepareBatch(readers, requests);
            Require(prepare_calls <= (combined ? 1u : 2u),
                    "header batch reacquired storage per reader");
            for (const auto& reader : readers)
                Require(reader.Count(0, f.groups[0]) == rows[0].size(),
                        "batched header count differs");

            prepare_calls = 0;
            reject_allocation = true;
            PositionReads::PrepareBatch(readers, requests);
            reject_allocation = false;
            Require(prepare_calls == 0,
                    "retained header batch reacquired storage");
            return;
        }

        if (stage == PositionBatchStage::Opening) {
            using Request = CachedPositionReader::GroupRequest;
            std::array readers{
                CachedPositionReader(
                    storage, bytes.size(), second, budget, ctx, memory),
                CachedPositionReader(
                    storage, bytes.size(), second, budget, ctx, memory),
                CachedPositionReader(
                    storage, bytes.size(), first, budget, ctx, memory),
                CachedPositionReader(
                    storage, bytes.size(), second, budget, ctx, memory),
                CachedPositionReader(
                    storage, bytes.size(), first, budget, ctx, memory)};
            const std::array requests{Request{1, f.groups[0]},
                                      Request{2, f.groups[0]},
                                      Request{0, f.groups[0]},
                                      Request{2, f.groups[0]},
                                      Request{1, f.groups[0]}};
            std::pmr::vector<CachedPositionCursor> output(&memory);

            PositionReads::PrepareBatch(readers, requests);
            prepare_calls = 0;
            PositionReads::OpenBatch(readers, requests, output);
            Require(prepare_calls <= (combined ? 1u : 2u),
                    "position opening split a fitting tail batch");
            Require(output.size() == requests.size(),
                    "position opening dropped inline or repeated requests");

            const auto reads = input->reads.size();
            if (evict) {
                const bool released = storage.Evict();
                if (shared)
                    Require(released,
                            "decoded shared cursors retained raw body pins");
            }
            for (size_t i = 0; i < output.size(); ++i) {
                auto cursor = std::move(output[i]);
                for (const auto expected : rows[requests[i].ordinal])
                    Require(ReadNext(storage, cursor, budget, ctx) == expected,
                            "position opening changed clause order or cursor "
                            "ownership");
                Require(!ReadNext(storage, cursor, budget, ctx),
                        "position opening returned extra positions");
            }
            Require(input->reads.size() == reads,
                    "position opening reread prepared source bytes");
            return;
        }

        std::array cursors{
            OpenPositionCursor(
                storage, bytes.size(), second, 0, f.groups[0], budget, ctx),
            OpenPositionCursor(
                storage, bytes.size(), first, 0, f.groups[0], budget, ctx)};
        std::array<std::optional<uint32_t>, 2> result;
        prepare_calls = 0;
        PositionReads{}(cursors, targets, result, memory);
        Require(prepare_calls <= (combined ? 1u : 2u),
                "batched position decoder reacquired storage");
        Require(result == expected, "batched seek result order differs");

        storage.Evict();
        auto moved = std::move(cursors[0]);
        Require(ReadNext(storage, moved, budget, ctx) == 50004 &&
                    ReadNext(storage, cursors[1], budget, ctx) == 24,
                "batched seek lost cursor ownership/state");
    };

    auto query = std::async(std::launch::async, [&] {
        if (fail)
            Fails([&] { execute(&context, true); }, milvus::FileReadFailed);
        else if (cancel)
            Fails([&] { execute(&context, true); }, milvus::FollyCancel);
        else
            execute(&context, true);
    });

    const auto timeout = std::chrono::seconds(2);
    const size_t first_read = stage == PositionBatchStage::Opening ? 1 : 0;
    auto a = input->issued[first_read].get_future(),
         b = input->issued[1 - first_read].get_future();
    const bool issued = a.wait_for(timeout) == std::future_status::ready;
    const bool planned = combined
                             ? b.wait_for(timeout) == std::future_status::ready
                             : b.wait_for(std::chrono::milliseconds(0)) ==
                                   std::future_status::timeout;

    std::promise<void> other;
    pool->add([&] { other.set_value(); });
    const bool available =
        other.get_future().wait_for(timeout) == std::future_status::ready;

    if (cancel)
        cancellation.requestCancellation();
    input->release[first_read].setValue();
    const bool drained = query.wait_for(std::chrono::milliseconds(25)) ==
                         std::future_status::timeout;
    input->release[1 - first_read].setValue();
    query.wait();

    Require(issued, "first position read was not issued");
    Require(
        planned,
        stage == PositionBatchStage::Headers
            ? "position header reads did not follow the expected batch budget"
            : "position body reads did not follow the expected batch budget");
    Require(available && drained,
            "position batch blocked its executor or failed to drain reads");
    query.get();
    if (!fail && !cancel) {
        std::lock_guard lock(input->mutex);
        uint64_t read_bytes = 0;
        size_t read_count = 0;
        for (const auto read : input->reads)
            if (read.offset == kSliceBytes || read.offset == 3 * kSliceBytes) {
                read_bytes += read.length;
                ++read_count;
            }
        Require(read_count == 2 && read_bytes == kSliceBytes + tail_bytes,
                "position batch changed source read count or bytes");
    }
    Require(memory.Used() == 0, "position batch leaked scratch");

    input->defer = false;
    input->fail = false;
    execute(nullptr);
    const auto reads = input->reads.size();
    execute(nullptr);
    Require(memory.Used() == 0, "warm position retry leaked scratch");
    Require(input->reads.size() == reads, "warm position retry read source");
    std::cout << "POSITION_BATCH stage=" << static_cast<int>(stage)
              << " backing=" << static_cast<int>(backing)
              << " shared=" << shared << " budget=" << budget
              << " tail=" << tail_bytes << " combined=" << combined
              << " fail=" << fail << " cancel=" << cancel << '\n';
}

void
SeekBatchValues(CacheBacking backing,
                bool async,
                const Rows& rows,
                const Fixture& f) {
    Harness h(f.bytes, backing, async);
    QueryMemoryResource memory(kSliceBytes);
    {
        std::array cold{Cursor(h, f, 0), Cursor(h, f, 1)};
        const std::array<std::optional<uint32_t>, 2> targets{rows[0].back(),
                                                             UINT32_MAX};
        std::array<std::optional<uint32_t>, 2> result;
        Require(h.input->reads.size() == 1,
                "cold seek fixture loaded a body during open");
        PositionReads{}(cold, targets, result, memory);
        Require(result[0] == rows[0].back() && result[1] == UINT32_MAX &&
                    h.input->reads.size() > 1,
                "cold tail seek differs");
        for (size_t i = 1; i < h.input->reads.size(); ++i)
            Require(h.input->reads[i].offset >= 3 * kSliceBytes,
                    "cold seek read skipped middle slices");
    }
    {
        const auto reads = h.input->reads.size();
        QueryMemoryResource no_scratch(0);
        std::array warm{Cursor(h, f, 0), Cursor(h, f, 0)};
        const std::array<std::optional<uint32_t>, 2> targets{rows[0].back(),
                                                             rows[0].back()};
        std::array<std::optional<uint32_t>, 2> result;
        PositionReads{}(warm, targets, result, no_scratch);
        Require(result == targets && h.input->reads.size() == reads &&
                    no_scratch.Used() == 0,
                "cached groups needed batch scratch or reread source");
    }

    std::array cursors{Cursor(h, f, 0), Cursor(h, f, 1), Cursor(h, f, 2)};
    std::array<std::optional<uint32_t>, 3> result;
    std::array<std::optional<uint32_t>, 3> targets{
        rows[0].back(), UINT32_MAX, 2};
    Fails(
        [&] {
            PositionReads{}(
                std::span(cursors).first(2), targets, result, memory);
        },
        milvus::UnexpectedError);
    Fails(
        [&] {
            PositionReads{}(
                cursors, targets, std::span(result).first(2), memory);
        },
        milvus::UnexpectedError);

    const auto before = h.input->reads.size();
    PositionReads{}(cursors, targets, result, memory);
    Require(result[0] == rows[0].back() && result[1] == UINT32_MAX &&
                result[2] == 2,
            "mixed seek batch differs");
    for (size_t i = before; i < h.input->reads.size(); ++i)
        Require(h.input->reads[i].offset >= 3 * kSliceBytes,
                "seek batch read skipped middle slices");

    const auto warm = h.input->reads.size();
    reject_allocation = true;
    PositionReads{}({}, {}, {}, memory);
    targets.fill(0);
    PositionReads{}(cursors, targets, result, memory);
    reject_allocation = false;
    Require(result[0] == rows[0].back() && result[1] == UINT32_MAX &&
                result[2] == 2 && h.input->reads.size() == warm,
            "warm seek batch rewound or read source");

    targets.fill(UINT32_MAX);
    PositionReads{}(cursors, targets, result, memory);
    Require(!result[0] && result[1] == UINT32_MAX && result[2] == UINT32_MAX,
            "seek EOF/uint32 endpoint differs");
    for (auto& cursor : cursors)
        Require(!ReadNext(*h.storage, cursor, 2 * kSliceBytes, nullptr),
                "batched seek next crossed EOF");

    targets.fill(0);
    PositionReads{}(cursors, targets, result, memory);
    Require(std::all_of(
                result.begin(), result.end(), [](const auto& v) { return !v; }),
            "batched EOF rewound");
    Require(memory.Used() == 0, "seek batch scratch survived return");
}

void
SeekBatchAdjacent(CacheBacking backing,
                  bool async,
                  const Rows& rows,
                  const Fixture& f) {
    const auto encoded = std::span(f.bytes).subspan(f.term.positions->offset,
                                                    f.groups[0].length);
    const DocumentPositionGroupView view(
        encoded.first(DocumentPositionHeaderSize(encoded, rows.size())),
        encoded.size(),
        rows.size());
    const auto doc = view.Document(0);
    const auto list = encoded.subspan(doc.list.offset, doc.list.length);
    const PositionListLayout layout(
        list.first(PositionListHeaderSize(doc.count)),
        list.size(),
        doc.count,
        doc.last);
    Harness h(f.bytes, backing, async);
    std::array<std::optional<uint32_t>, 2> targets;
    for (uint64_t i = 0; i < layout.GroupCount(); ++i) {
        const auto group = layout.Group(i);
        const auto window = h.storage->SliceWindow(
            {3,
             f.term.positions->offset + doc.list.offset + group.offset,
             group.length});
        for (size_t j = 0; j < targets.size(); ++j)
            if (!targets[j] && window.offset == (j + 1) * kSliceBytes &&
                window.length == kSliceBytes)
                targets[j] = group.last;
    }
    Require(
        targets[0] && targets[1],
        "adjacent seek fixture has no disjoint groups in neighboring slices");

    std::array cursors{Cursor(h, f, 0), Cursor(h, f, 0)};
    Require(h.input->reads.size() == 1,
            "adjacent seek fixture loaded bodies during open");
    QueryMemoryResource memory(kSliceBytes);
    std::array<std::optional<uint32_t>, 2> result;

    PositionReads{}(cursors, targets, result, memory);
    Require(result == targets && h.input->reads.size() == 2 &&
                h.input->reads.back().length == 2 * kSliceBytes,
            "adjacent seek groups lost their combined source read");
}

void
SeekBatchFailures(CacheBacking backing,
                  bool async,
                  const Rows& rows,
                  const Fixture& f) {
    const std::array<std::optional<uint32_t>, 2> targets{rows[0].back(),
                                                         rows[0].back()};
    for (bool warm : {false, true})
        for (int mismatch = 0; mismatch < 4; ++mismatch) {
            if (warm && mismatch == 3)
                continue;
            Harness h(f.bytes, backing, async), other(f.bytes, backing, async);
            if (warm) {
                auto first = Cursor(h, f, 0), second = Cursor(other, f, 0);
                Require(ReadSeek(*h.storage,
                                 first,
                                 *targets[0],
                                 2 * kSliceBytes,
                                 nullptr) &&
                            ReadSeek(*other.storage,
                                     second,
                                     *targets[1],
                                     2 * kSliceBytes,
                                     nullptr),
                        "mixed warm fixture failed to load");
            }

            milvus::OpContext context;
            std::array cursors{
                Cursor(h, f, 0),
                Cursor(mismatch == 0 ? other : h,
                       f,
                       0,
                       mismatch == 1 ? kSliceBytes : 2 * kSliceBytes,
                       mismatch == 2 ? &context : nullptr)};
            QueryMemoryResource memory(mismatch == 3 ? 0 : kSliceBytes);
            std::array<std::optional<uint32_t>, 2> result;
            const auto before =
                h.input->reads.size() + other.input->reads.size();

            Fails([&] { PositionReads{}(cursors, targets, result, memory); },
                  mismatch == 3 ? milvus::InsufficientResource
                                : milvus::UnexpectedError);
            Require(
                h.input->reads.size() + other.input->reads.size() == before &&
                    memory.Used() == 0,
                "invalid seek batch read body or leaked scratch");
        }

    Harness h(f.bytes, backing, async);
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    std::array cursors{Cursor(h, f, 0, 2 * kSliceBytes, &context),
                       Cursor(h, f, 0, 2 * kSliceBytes, &context)};
    QueryMemoryResource memory(kSliceBytes);
    std::array<std::optional<uint32_t>, 2> result;
    const auto before = h.input->reads.size();
    cancellation.requestCancellation();
    Fails([&] { PositionReads{}(cursors, targets, result, memory); },
          milvus::FollyCancel);
    Require(h.input->reads.size() == before && memory.Used() == 0,
            "cancelled seek batch read body or leaked scratch");

    Harness corrupt(f.bytes, backing, async);
    const auto encoded = std::span(f.bytes).subspan(f.term.positions->offset,
                                                    f.groups[0].length);
    const DocumentPositionGroupView view(
        encoded.first(DocumentPositionHeaderSize(encoded, rows.size())),
        encoded.size(),
        rows.size());
    const auto doc = view.Document(0);
    const auto list = encoded.subspan(doc.list.offset, doc.list.length);
    const PositionListLayout layout(
        list.first(PositionListHeaderSize(doc.count)),
        list.size(),
        doc.count,
        doc.last);
    const auto tail = layout.Group(layout.GroupCount() - 1);
    Write(corrupt.input->bytes,
          7 + f.term.positions->offset + doc.list.offset + tail.offset,
          UINT32_MAX,
          4);

    std::array invalid{Cursor(corrupt, f, 0), Cursor(corrupt, f, 0)};
    Fails([&] { PositionReads{}(invalid, targets, result, memory); },
          milvus::DataFormatBroken);
    Require(memory.Used() == 0, "corrupt seek batch leaked scratch");
}

void
InitialSeekBounds(CacheBacking backing,
                  bool async,
                  const Rows& rows,
                  const Fixture& f) {
    Harness h(f.bytes, backing, async);
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    std::array cursors{Cursor(h, f, 0, 2 * kSliceBytes, &context),
                       Cursor(h, f, 1, 2 * kSliceBytes, &context)};
    const auto reads = h.input->reads.size();
    const auto last = rows[0][8191];

    reject_allocation = true;
    Require(cursors[0].HasLazyGroups() && !cursors[1].HasLazyGroups(),
            "bound fixture is not lazy/inline");
    Require(cursors[0].SeekUpperBound(0, last) == last,
            "same-group bound differs");
    Require(!cursors[0].SeekUpperBound(last, last + 1),
            "cross-group interval admitted");
    Require(!cursors[0].SeekUpperBound(0, UINT32_MAX),
            "past-last interval admitted");
    Require(cursors[1].SeekUpperBound(0, UINT32_MAX) == UINT32_MAX,
            "singleton bound differs");

    QueryMemoryResource memory(0);
    std::array<std::optional<uint32_t>, 2> targets{}, result{17, 42};
    PositionReads{}(cursors, targets, result, memory);
    reject_allocation = false;
    Require(!result[0] && !result[1] && h.input->reads.size() == reads &&
                memory.Used() == 0,
            "skipped batch allocated, read source or retained results");
    Fails([&] { cursors[0].SeekUpperBound(1, 0); }, milvus::UnexpectedError);

    targets[1] = 0;
    PositionReads{}(cursors, targets, result, memory);
    Require(
        !result[0] && result[1] == UINT32_MAX && h.input->reads.size() == reads,
        "partially skipped batch read an unselected group");
    Require(ReadNext(*h.storage, cursors[0], 2 * kSliceBytes, &context) ==
                rows[0].front(),
            "bound/skip changed fresh cursor position");
    Require(!ReadNext(*h.storage, cursors[1], 2 * kSliceBytes, &context),
            "selected singleton did not advance");

    targets.fill(std::nullopt);
    PositionReads{}(cursors, targets, result, memory);
    Require(ReadNext(*h.storage, cursors[0], 2 * kSliceBytes, &context) ==
                    rows[0][1] &&
                !ReadSeek(*h.storage, cursors[1], 0, 2 * kSliceBytes, &context),
            "skip changed current/EOF state");

    cancellation.requestCancellation();
    Fails([&] { cursors[0].SeekUpperBound(0, 0); }, milvus::FollyCancel);
    Fails([&] { PositionReads{}(cursors, targets, result, memory); },
          milvus::FollyCancel);

    for (bool shared : {false, true}) {
        const Fixture short_lists(Rows{{3, 9, 17}, {UINT32_MAX}}, shared);
        Harness decoded(short_lists.bytes, backing, async);
        auto first = Cursor(decoded, short_lists, 0),
             second = Cursor(decoded, short_lists, 1);
        reject_allocation = true;
        Require(
            first.SeekUpperBound(4, 17) == 17 && !first.SeekUpperBound(0, 18),
            "decoded cursor did not expose its actual last position");
        Require(second.SeekUpperBound(0, UINT32_MAX) == UINT32_MAX,
                "decoded singleton bound differs");
        Require(
            ReadNext(*decoded.storage, first, 2 * kSliceBytes, nullptr) == 3 &&
                ReadNext(*decoded.storage, second, 2 * kSliceBytes, nullptr) ==
                    UINT32_MAX,
            "decoded bound consumed first position");
        reject_allocation = false;
    }
}

void
ContinuationBounds(CacheBacking backing,
                   bool async,
                   const Rows& rows,
                   const Fixture& f) {
    Harness h(f.bytes, backing, async);
    auto cursor = Cursor(h, f, 0);
    const auto first_last = rows[0][8191], second_last = rows[0][16383];
    Require(cursor.NeedsGroup(0),
            "fresh lazy cursor did not expose its pending group");
    Require(
        ReadNext(*h.storage, cursor, 2 * kSliceBytes, nullptr) == rows[0][0],
        "continuation fixture first position differs");

    const auto reads = h.input->reads.size();
    reject_allocation = true;
    Require(!cursor.NeedsGroup(0) && !cursor.NeedsGroup(first_last) &&
                cursor.NeedsGroup(first_last + 1),
            "continuation confused retained and pending groups");
    Require(cursor.SeekUpperBound(0, first_last) == first_last &&
                !cursor.SeekUpperBound(first_last, first_last + 1),
            "continuation bound ignored retained group");
    Require(cursor.SeekUpperBound(first_last + 1, second_last) == second_last &&
                h.input->reads.size() == reads,
            "continuation bound read a future group");
    Require(
        ReadNext(*h.storage, cursor, 2 * kSliceBytes, nullptr) == rows[0][1],
        "continuation bound changed cursor position");
    reject_allocation = false;

    Require(ReadSeek(
                *h.storage, cursor, first_last + 1, 2 * kSliceBytes, nullptr) ==
                rows[0][8192],
            "continuation seek lost group transition");
    Require(cursor.SeekUpperBound(0, second_last) == second_last &&
                !cursor.NeedsGroup(0),
            "old target rewound group planning");

    Require(
        !ReadSeek(*h.storage, cursor, UINT32_MAX, 2 * kSliceBytes, nullptr) &&
            !cursor.NeedsGroup(0) && !cursor.SeekUpperBound(0, 0),
        "EOF cursor planned more reads");

    for (bool shared : {false, true}) {
        const Fixture short_lists(Rows{{3, 9, 17}, {UINT32_MAX}}, shared);
        Harness decoded(short_lists.bytes, backing, async);
        auto first = Cursor(decoded, short_lists, 0),
             second = Cursor(decoded, short_lists, 1);
        Require(!first.NeedsGroup(0) && !second.NeedsGroup(0),
                "retained cursor needs a lazy group");
        Require(
            ReadSeek(*decoded.storage, first, 9, 2 * kSliceBytes, nullptr) ==
                    9 &&
                first.SeekUpperBound(0, 17) == 17,
            "retained cursor bound changed");
        Require(
            !ReadSeek(*decoded.storage, first, 18, 2 * kSliceBytes, nullptr) &&
                !first.SeekUpperBound(0, 0),
            "retained EOF has a bound");
        Require(ReadNext(*decoded.storage, second, 2 * kSliceBytes, nullptr) ==
                        UINT32_MAX &&
                    second.SeekUpperBound(0, UINT32_MAX) == UINT32_MAX,
                "singleton current bound differs");
        Require(!ReadNext(*decoded.storage, second, 2 * kSliceBytes, nullptr) &&
                    !second.SeekUpperBound(0, 0),
                "singleton EOF has a bound");
    }
}

void
SeekBatchTail(CacheBacking backing) {
    Rows rows(1, std::vector<uint32_t>(8193));
    for (size_t i = 0; i < rows[0].size(); ++i) rows[0][i] = 4 * i;
    Fixture f(rows);
    const auto group = std::span(f.bytes).subspan(f.term.positions->offset);
    const auto header = DocumentPositionHeaderSize(group, 1) +
                        PositionListHeaderSize(rows[0].size());
    const auto shift = kSliceBytes - 10 - f.term.positions->offset - header;
    f.bytes.insert(f.bytes.begin(), shift, 0);
    f.term.positions->offset += shift;

    Harness h(f.bytes, backing);
    QueryMemoryResource memory(kSliceBytes);
    const std::array<std::optional<uint32_t>, 2> targets{0, 1};
    std::array<std::optional<uint32_t>, 2> result;
    {
        std::array cursors{Cursor(h, f, 0, kSliceBytes),
                           Cursor(h, f, 0, kSliceBytes)};
        Fails([&] { PositionReads{}(cursors, targets, result, memory); },
              milvus::InsufficientResource);
        Require(h.input->reads.size() == 1,
                "oversized group batch read beyond its header slice");
    }
    {
        std::array cursors{Cursor(h, f, 0, 3 * kSliceBytes / 2),
                           Cursor(h, f, 0, 3 * kSliceBytes / 2)};
        PositionReads{}(cursors, targets, result, memory);
        Require(result[0] == 0 && result[1] == 4 && h.input->reads.size() == 2,
                "short final slice was rejected or read twice");
    }
    Require(memory.Used() == 0, "short-tail seek leaked query memory");

    const Fixture shared(Rows{{0, 0, UINT32_MAX}, {3, 9, UINT32_MAX}}, true);
    Harness decoded(shared.bytes, backing);
    std::array cursors{Cursor(decoded, shared, 0), Cursor(decoded, shared, 1)};

    reject_allocation = true;
    PositionReads{}(cursors,
                    std::array<std::optional<uint32_t>, 2>{0, UINT32_MAX},
                    result,
                    memory);
    reject_allocation = false;

    Require(
        result[0] == 0 && result[1] == UINT32_MAX &&
            ReadNext(*decoded.storage, cursors[0], 2 * kSliceBytes, nullptr) ==
                0,
        "shared decoded seek lost duplicates/endpoint");
}

void
ScanAndSeek(CacheBacking backing, bool async) {
    Rows rows(513, {7});
    rows[0] = {0};
    rows[1] = {UINT32_MAX};
    rows[2] = {0, 0, UINT32_MAX, UINT32_MAX};
    size_t row = 3;
    for (size_t n : {255, 256, 257, 8191, 8192, 8193, 65536}) {
        auto& values = rows[row++];
        values.resize(n);
        for (size_t i = 0; i < n; ++i) values[i] = i / 3;
    }
    rows[256] = {1, 1, 2};
    rows[512] = {9, 9, UINT32_MAX};
    const Fixture f(rows);
    Harness h(f.bytes, backing, async);

    for (size_t doc = 0; doc < rows.size(); ++doc) {
        auto cursor = Cursor(h, f, doc);
        Require(cursor.Count() == rows[doc].size(), "position count differs");
        auto moved = std::move(cursor);
        for (auto expected : rows[doc])
            Require(ReadNext(*h.storage, moved, 2 * kSliceBytes, nullptr) ==
                        expected,
                    "scan differs");
        Require(!ReadNext(*h.storage, moved, 2 * kSliceBytes, nullptr) &&
                    !ReadSeek(*h.storage, moved, 0, 2 * kSliceBytes, nullptr),
                "EOF rewound");

        auto seek = Cursor(h, f, doc);
        size_t rank = 0;
        bool current = false;
        std::mt19937 random(doc + 1701);
        for (size_t step = 0; step < rows[doc].size() + 10; ++step) {
            std::optional<uint32_t> actual;
            if (random() % 3 == 0) {
                if (current && rank < rows[doc].size())
                    ++rank;
                actual = ReadNext(*h.storage, seek, 2 * kSliceBytes, nullptr);
            } else {
                const uint32_t target =
                    random() % 2
                        ? (current && rank < rows[doc].size() ? rows[doc][rank]
                                                              : 0)
                        : random();
                rank = std::lower_bound(
                           rows[doc].begin() + rank, rows[doc].end(), target) -
                       rows[doc].begin();
                actual = ReadSeek(
                    *h.storage, seek, target, 2 * kSliceBytes, nullptr);
            }
            current = true;
            const auto expected = rank == rows[doc].size()
                                      ? std::nullopt
                                      : std::optional(rows[doc][rank]);
            Require(actual == expected, "mixed seek/next differs");
        }
    }

    const Fixture packed(Rows{std::vector<uint32_t>(8192, UINT32_MAX)});
    Harness single(packed.bytes, backing, async);
    auto cursor = Cursor(single, packed, 0);
    Require(ReadNext(*single.storage, cursor, 2 * kSliceBytes, nullptr) ==
                UINT32_MAX,
            "first position differs");
    reject_allocation = true;
    for (size_t i = 1; i < 8192; ++i)
        Require(ReadNext(*single.storage, cursor, 2 * kSliceBytes, nullptr) ==
                    UINT32_MAX,
                "block scan differs");
    reject_allocation = false;
    Require(!ReadNext(*single.storage, cursor, 2 * kSliceBytes, nullptr),
            "extra occurrence");
    {
        auto before_move = Cursor(h, f, 2);
        Require(
            ReadNext(*h.storage, before_move, 2 * kSliceBytes, nullptr) == 0,
            "first moved value differs");
        auto moved = std::move(before_move);
        h.storage->Evict();
        Require(
            ReadNext(*h.storage, moved, 2 * kSliceBytes, nullptr) == 0 &&
                ReadSeek(
                    *h.storage, moved, UINT32_MAX, 2 * kSliceBytes, nullptr) ==
                    UINT32_MAX &&
                ReadNext(*h.storage, moved, 2 * kSliceBytes, nullptr) ==
                    UINT32_MAX &&
                !ReadNext(*h.storage, moved, 2 * kSliceBytes, nullptr),
            "active cursor move lost leases/state");
    }

    std::array<std::future<void>, 3> concurrent;
    for (auto& task : concurrent)
        task = std::async(std::launch::async, [&] {
            auto c = Cursor(h, f, 512);
            Require(
                ReadSeek(*h.storage, c, 9, 2 * kSliceBytes, nullptr) == 9 &&
                    ReadNext(*h.storage, c, 2 * kSliceBytes, nullptr) == 9 &&
                    ReadNext(*h.storage, c, 2 * kSliceBytes, nullptr) ==
                        UINT32_MAX &&
                    !ReadNext(*h.storage, c, 2 * kSliceBytes, nullptr),
                "concurrent cursor differs");
        });
    for (auto& task : concurrent) task.get();
}

void
SelectiveRead(CacheBacking backing,
              bool async,
              const Rows& rows,
              const Fixture& f) {
    Harness h(f.bytes, backing, async);
    {
        auto inline_cursor = Cursor(h, f, 1);
        const auto reads = h.input->reads.size();
        Require(
            ReadNext(*h.storage, inline_cursor, 2 * kSliceBytes, nullptr) ==
                    UINT32_MAX &&
                ReadSeek(
                    *h.storage, inline_cursor, 0, 2 * kSliceBytes, nullptr) ==
                    UINT32_MAX &&
                !ReadNext(
                    *h.storage, inline_cursor, 2 * kSliceBytes, nullptr) &&
                !ReadSeek(
                    *h.storage, inline_cursor, 0, 2 * kSliceBytes, nullptr),
            "inline cursor differs");
        Require(h.input->reads.size() == reads && reads == 1,
                "inline cursor read list body");
    }

    h.storage->Evict();
    h.input->reads.clear();
    {
        auto cursor = Cursor(h, f, 0);
        const auto last = rows[0].back();
        Require(ReadSeek(*h.storage, cursor, last, 2 * kSliceBytes, nullptr) ==
                    last,
                "cold seek failed");
        uint64_t read_bytes = 0;
        for (auto r : h.input->reads) {
            read_bytes += r.length;
            Require(r.offset == 0 || r.offset >= 3 * kSliceBytes,
                    "seek read skipped middle slices");
        }
        Require(read_bytes < 3 * kSliceBytes && read_bytes < f.bytes.size(),
                "seek materialized whole positions");
        Require(!ReadNext(*h.storage, cursor, 2 * kSliceBytes, nullptr) &&
                    !ReadSeek(*h.storage, cursor, 0, 2 * kSliceBytes, nullptr),
                "seek EOF rewound");
    }

    h.storage->Evict();
    h.input->reads.clear();
    {
        auto cursor = Cursor(h, f, 0);
        const auto reads = h.input->reads.size();
        Require(!ReadSeek(
                    *h.storage, cursor, UINT32_MAX, 2 * kSliceBytes, nullptr) &&
                    !ReadNext(*h.storage, cursor, 2 * kSliceBytes, nullptr) &&
                    h.input->reads.size() == reads,
                "out-of-range seek loaded payload");
    }

    h.storage->Evict();
    {
        auto cursor = Cursor(h, f, 0);
        Require(ReadNext(*h.storage, cursor, 2 * kSliceBytes, nullptr) == 0 &&
                    ReadSeek(*h.storage,
                             cursor,
                             rows[0][1500000],
                             2 * kSliceBytes,
                             nullptr) == rows[0][1500000] &&
                    ReadSeek(*h.storage,
                             cursor,
                             rows[0].back(),
                             2 * kSliceBytes,
                             nullptr) == rows[0].back(),
                "group advance differs");
        Require(h.storage->Evict(), "previous position group remained pinned");
        const auto before = h.input->reads.size();
        auto another = Cursor(h, f, 0);
        Require(ReadSeek(*h.storage,
                         another,
                         rows[0][1500000],
                         2 * kSliceBytes,
                         nullptr) == rows[0][1500000] &&
                    h.input->reads.size() > before,
                "evicted group did not reload");
        Require(ReadSeek(*h.storage, cursor, 0, 2 * kSliceBytes, nullptr) ==
                    rows[0].back(),
                "eviction invalidated active cursor");
    }
}

// A short body after a huge list must own its pins without reading skipped lists.
void
DetachedShortBody(CacheBacking backing, bool async, const Fixture& original) {
    const auto group = std::span(original.bytes)
                           .subspan(original.term.positions->offset,
                                    original.groups[0].length);
    const DocumentPositionGroupView view{
        group.first(DocumentPositionHeaderSize(group, 3)), group.size(), 3};
    const auto document = view.Document(2);
    Require(document.encoding == PositionEncoding::Block,
            "fixture must select short block");
    for (bool cross_boundary : {false, true}) {
        auto f = original;
        if (cross_boundary) {
            const auto start = f.term.positions->offset + document.list.offset;
            const auto shift = kSliceBytes - 1 - start % kSliceBytes;
            f.bytes.insert(f.bytes.begin(), shift, 0xa5);
            f.term.positions->offset += shift;
        }

        Harness h(f.bytes, backing, async);
        if (cross_boundary) {
            Fails([&] { Cursor(h, f, 2, kSliceBytes); },
                  milvus::InsufficientResource);
            Require(h.input->reads.size() == 1,
                    "short body budget rejected after body I/O");
            h.storage->Evict();
            h.input->reads.clear();
        }

        std::optional<CachedPositionCursor> retained;
        {
            CachedPositionReader reader(
                *h.storage, f.bytes.size(), f.term, 2 * kSliceBytes, nullptr);
            retained.emplace(PositionReads::Open(reader, 2, f.groups[0]));
        }

        Require(h.input->reads.size() == 2 &&
                    h.input->reads[1].offset >= 3 * kSliceBytes,
                "short body read an intervening list");
        Require(h.storage->Evict(), "detached body retained its group header");
        Require(!h.storage->Evict(), "detached body lost its own pins");
        Require(
            ReadNext(*h.storage, *retained, 2 * kSliceBytes, nullptr) == 0 &&
                ReadNext(*h.storage, *retained, 2 * kSliceBytes, nullptr) ==
                    0 &&
                ReadSeek(*h.storage, *retained, 2, 2 * kSliceBytes, nullptr) ==
                    2 &&
                ReadNext(*h.storage, *retained, 2 * kSliceBytes, nullptr) ==
                    UINT32_MAX &&
                !ReadNext(*h.storage, *retained, 2 * kSliceBytes, nullptr),
            "detached short body differs");

        retained.reset();
        Require(h.storage->Evict(), "short body pins leaked");
    }

    for (int failure = 0; failure < 3; ++failure) {
        Harness h(original.bytes, backing, async);
        folly::CancellationSource cancel;
        milvus::OpContext ctx(cancel.getToken());
        h.input->on_read = [&](size_t offset) {
            if (offset < kSliceBytes)
                return;
            if (failure == 0)
                throw milvus::SegcoreError(milvus::InsufficientResource,
                                           "injected short body read");
            if (failure == 1)
                cancel.requestCancellation();
            if (failure == 2)
                h.input->max_read = 0;
        };

        Fails([&] { Cursor(h, original, 2, 2 * kSliceBytes, &ctx); },
              failure == 0   ? milvus::InsufficientResource
              : failure == 1 ? milvus::FollyCancel
                             : milvus::FileReadFailed);

        h.input->on_read = {};
        h.input->max_read = SIZE_MAX;
        h.storage->Evict();
        auto retry = Cursor(h, original, 2);
        Require(
            ReadNext(*h.storage, retry, 2 * kSliceBytes, nullptr) == 0 &&
                ReadSeek(
                    *h.storage, retry, UINT32_MAX, 2 * kSliceBytes, nullptr) ==
                    UINT32_MAX,
            "short body retry differs");
    }

    auto corrupt = original.bytes;
    corrupt.at(original.term.positions->offset + document.list.offset) = 255;
    Harness bad(corrupt, backing, async);
    auto lazy = Cursor(bad, original, 2);
    Fails([&] { ReadNext(*bad.storage, lazy, 2 * kSliceBytes, nullptr); },
          milvus::DataFormatBroken);
}

void
Failures(CacheBacking backing,
         bool async,
         const Rows& rows,
         const Fixture& large) {
    const Fixture small({{0, 0, 2}, {UINT32_MAX}});
    for (int failure = 0; failure < 3; ++failure)
        for (bool during_seek : {false, true}) {
            const auto& f = during_seek ? large : small;
            Harness h(f.bytes, backing, async);
            folly::CancellationSource cancel;
            milvus::OpContext ctx(cancel.getToken());
            h.input->on_read = [&](size_t offset) {
                if (during_seek && offset < kSliceBytes)
                    return;
                if (failure == 0)
                    throw milvus::SegcoreError(milvus::InsufficientResource,
                                               "injected position read");
                if (failure == 1)
                    cancel.requestCancellation();
                if (failure == 2)
                    h.input->max_read = 0;
            };

            Fails(
                [&] {
                    auto c = Cursor(h, f, 0, 2 * kSliceBytes, &ctx);
                    ReadSeek(*h.storage,
                             c,
                             during_seek ? rows[0].back() : 0,
                             2 * kSliceBytes,
                             &ctx);
                },
                failure == 0   ? milvus::InsufficientResource
                : failure == 1 ? milvus::FollyCancel
                               : milvus::FileReadFailed);

            h.input->on_read = {};
            h.input->max_read = SIZE_MAX;
            auto retry = Cursor(h, f, 0);
            Require(ReadSeek(*h.storage,
                             retry,
                             during_seek ? rows[0].back() : 0,
                             2 * kSliceBytes,
                             nullptr) == (during_seek ? rows[0].back() : 0),
                    "position retry failed");
        }

    Harness h(small.bytes, backing, async);
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    milvus::OpContext ctx(cancel.getToken());
    Fails([&] { Cursor(h, small, 0, 2 * kSliceBytes, &ctx); },
          milvus::FollyCancel);
    Require(h.input->reads.empty(), "pre-cancel read source");

    for (bool seek : {false, true}) {
        folly::CancellationSource active_cancel;
        milvus::OpContext active_ctx(active_cancel.getToken());
        auto active = Cursor(h, small, 0, 2 * kSliceBytes, &active_ctx);
        Require(ReadNext(*h.storage, active, 2 * kSliceBytes, &active_ctx) == 0,
                "initial position missing");
        active_cancel.requestCancellation();
        const auto reads = h.input->reads.size();
        Fails(
            [&] {
                if (seek)
                    ReadSeek(
                        *h.storage, active, 0, 2 * kSliceBytes, &active_ctx);
                else
                    ReadNext(*h.storage, active, 2 * kSliceBytes, &active_ctx);
            },
            milvus::FollyCancel);
        Require(h.input->reads.size() == reads,
                "cancelled active cursor read source");
    }

    h.storage->Evict();
    h.input->max_read = 7;
    auto c = Cursor(h, small, 0);
    Require(ReadNext(*h.storage, c, 2 * kSliceBytes, nullptr) == 0 &&
                ReadNext(*h.storage, c, 2 * kSliceBytes, nullptr) == 0 &&
                ReadNext(*h.storage, c, 2 * kSliceBytes, nullptr) == 2 &&
                !ReadNext(*h.storage, c, 2 * kSliceBytes, nullptr),
            "short read lost positions");

    auto missing = small.term;
    missing.positions.reset();
    Fails(
        [&] {
            auto bad = OpenPositionCursor(*h.storage,
                                          small.bytes.size(),
                                          missing,
                                          0,
                                          small.groups[0],
                                          kSliceBytes,
                                          nullptr);
        },
        milvus::Unsupported);
    Fails([&] { Cursor(h, small, 2); }, milvus::UnexpectedError);
    Fails([&] { Cursor(h, small, 0, kSliceBytes - 1); },
          milvus::UnexpectedError);

    auto outside = small.term;
    outside.positions->offset = UINT64_MAX;
    Fails(
        [&] {
            auto bad = OpenPositionCursor(*h.storage,
                                          small.bytes.size(),
                                          outside,
                                          0,
                                          small.groups[0],
                                          kSliceBytes,
                                          nullptr);
        },
        milvus::DataFormatBroken);
    Fails(
        [&] {
            auto bad = OpenPositionCursor(*h.storage,
                                          small.bytes.size(),
                                          small.term,
                                          0,
                                          {UINT64_MAX, 28},
                                          kSliceBytes,
                                          nullptr);
        },
        milvus::DataFormatBroken);

    Harness crc(small.bytes, backing, async, 0, true);
    Fails([&] { Cursor(crc, small, 0); }, milvus::DataFormatBroken);
}

void
Corruption(CacheBacking backing) {
    const Fixture f({{0, 1, 2}});
    const auto group_start = f.term.positions->offset;
    const auto first_group =
        std::span(f.bytes).subspan(group_start, f.groups[0].length);
    const DocumentPositionGroupView group(
        first_group.first(DocumentPositionHeaderSize(first_group, 1)),
        f.groups[0].length,
        1);
    const auto ref = group.Document(0);
    const auto list = group_start + ref.list.offset;

    for (size_t offset : {group_start + 3, list, list + 1}) {
        auto bytes = f.bytes;
        bytes[offset] = 0xff;
        Harness h(bytes, backing);
        Fails(
            [&] {
                auto c = Cursor(h, f, 0);
                ReadNext(*h.storage, c, 2 * kSliceBytes, nullptr);
            },
            milvus::DataFormatBroken);
    }

    // A second document's valid-size but bad codec is not decoded for the first.
    const Fixture two({{0, 1}, {2, 3}});
    auto bytes = two.bytes;
    const auto two_group = std::span(bytes).subspan(19, two.groups[0].length);
    const auto two_header = DocumentPositionHeaderSize(two_group, 2);
    Require(two_group[0] == 0x42,
            "fixture must exercise packed reference validation");
    const DocumentPositionGroupView both{
        two_group.first(two_header), two.groups[0].length, 2};
    for (bool async : {false, true}) {
        for (const auto [offset, value] : std::array<std::array<size_t, 2>, 3>{
                 {{20, 0}, {22, 0}, {19 + two_header - 1, 255}}}) {
            auto corrupt = two.bytes;
            corrupt[offset] = value;
            Harness bad(corrupt, backing, async);
            Fails([&] { Cursor(bad, two, 0); }, milvus::DataFormatBroken);
        }
    }

    bytes[19 + both.Document(1).list.offset] = 0xff;
    Harness h(bytes, backing);
    auto good = Cursor(h, two, 0);
    Require(ReadNext(*h.storage, good, 2 * kSliceBytes, nullptr) == 0 &&
                ReadNext(*h.storage, good, 2 * kSliceBytes, nullptr) == 1 &&
                !ReadNext(*h.storage, good, 2 * kSliceBytes, nullptr),
            "unrelated body decoded");
    Fails(
        [&] {
            auto bad = Cursor(h, two, 1);
            ReadNext(*h.storage, bad, 2 * kSliceBytes, nullptr);
        },
        milvus::DataFormatBroken);
}

void
ReusePositionListHeaders(CacheBacking backing, bool async) {
    Rows rows(1, std::vector<uint32_t>(16384));
    for (size_t i = 0; i < rows[0].size(); ++i) rows[0][i] = 4 * i;
    Fixture f(rows);
    const auto group = std::span(f.bytes).subspan(f.term.positions->offset);
    const auto header = DocumentPositionHeaderSize(group, 1) +
                        PositionListHeaderSize(rows[0].size());
    const auto shift = kSliceBytes - header - f.term.positions->offset;
    f.bytes.insert(f.bytes.begin(), shift, 0xa5);
    f.term.positions->offset += shift;

    Harness h(f.bytes, backing, async);
    QueryMemoryResource memory(kSliceBytes);
    std::pmr::vector<CachedPositionCursor> output(&memory);
    output.reserve(2);
    {
        std::array readers{CachedPositionReader(*h.storage,
                                                f.bytes.size(),
                                                f.term,
                                                kSliceBytes,
                                                nullptr,
                                                memory),
                           CachedPositionReader(*h.storage,
                                                f.bytes.size(),
                                                f.term,
                                                kSliceBytes,
                                                nullptr,
                                                memory)};
        const std::array requests{
            CachedPositionReader::GroupRequest{0, f.groups[0]},
            CachedPositionReader::GroupRequest{0, f.groups[0]}};

        PositionReads::PrepareBatch(readers, requests);
        bool allocated = false;
        reject_allocation = true;
        try {
            PositionReads::OpenBatch(readers, requests, output);
        } catch (const std::bad_alloc&) {
            allocated = true;
        }

        reject_allocation = false;
        Require(!allocated, "retained list header required another allocation");
        Require(h.input->reads.size() == 1,
                "opening a list header read its cold body");
    }

    Require(!h.storage->Evict(), "detached list cursor lost its header pins");
    for (auto& cursor : output)
        Require(cursor.HasLazyGroups() &&
                    ReadSeek(*h.storage, cursor, 50000, kSliceBytes, nullptr) ==
                        50000 &&
                    ReadNext(*h.storage, cursor, kSliceBytes, nullptr) == 50004,
                "detached list header cursor differs");

    output.clear();
    Require(h.storage->Evict(), "list header pins outlived their cursors");
}

// Reuse bodies already in a header's pinned slice without another pin allocation.
void
ReusePositionBodies(CacheBacking backing, bool async) {
    const Fixture f(Rows(256, {0, 1, 2, UINT32_MAX}));
    Harness h(f.bytes, backing, async);
    std::optional<CachedPositionCursor> retained;
    {
        CachedPositionReader reader(
            *h.storage, f.bytes.size(), f.term, kSliceBytes, nullptr);
        auto first = PositionReads::Open(reader, 0, f.groups[0]);
        Require(ReadNext(*h.storage, first, kSliceBytes, nullptr) == 0,
                "initial window position missing");

        bool allocated = false;
        reject_allocation = true;
        try {
            for (size_t row = 1; row < 256; ++row) {
                auto cursor = PositionReads::Open(reader, row, f.groups[0]);
                Require(
                    ReadNext(*h.storage, cursor, kSliceBytes, nullptr) == 0 &&
                        ReadSeek(*h.storage, cursor, 2, kSliceBytes, nullptr) ==
                            2 &&
                        ReadNext(*h.storage, cursor, kSliceBytes, nullptr) ==
                            UINT32_MAX &&
                        !ReadNext(*h.storage, cursor, kSliceBytes, nullptr) &&
                        !ReadSeek(*h.storage, cursor, 0, kSliceBytes, nullptr),
                    "window positions differ");
            }
            retained.emplace(PositionReads::Open(reader, 255, f.groups[0]));
        } catch (const std::bad_alloc&) {
            allocated = true;
        }
        reject_allocation = false;
        Require(!allocated,
                "cached position body required another pin allocation");
    }

    Require(h.input->reads.size() == 1,
            "window reuse read additional source bytes");
    Require(!h.storage->Evict(), "detached cursor lost its shared window");
    Require(ReadSeek(*h.storage, *retained, UINT32_MAX, kSliceBytes, nullptr) ==
                UINT32_MAX,
            "detached window cursor differs");

    retained.reset();
    Require(h.storage->Evict(), "last window owner did not release pins");

    const Fixture short_list(Rows(1, {2, 4}));
    Harness short_input(short_list.bytes, backing, async);
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    std::optional<CachedPositionCursor> ended;
    {
        CachedPositionReader reader(*short_input.storage,
                                    short_list.bytes.size(),
                                    short_list.term,
                                    kSliceBytes,
                                    &context);
        ended.emplace(PositionReads::Open(reader, 0, short_list.groups[0]));
    }

    const auto reads = short_input.input->reads.size();
    Require(
        !ReadSeek(*short_input.storage, *ended, 5, kSliceBytes, &context) &&
            !ReadSeek(*short_input.storage, *ended, 0, kSliceBytes, &context) &&
            !ReadNext(*short_input.storage, *ended, kSliceBytes, &context),
        "window EOF rewound");
    Require(short_input.input->reads.size() == reads &&
                !short_input.storage->Evict(),
            "EOF changed the retained window");

    cancellation.requestCancellation();
    Fails(
        [&] {
            ReadSeek(*short_input.storage, *ended, 0, kSliceBytes, &context);
        },
        milvus::FollyCancel);

    ended.reset();
    Require(short_input.storage->Evict(),
            "ended cursor retained pins after destruction");
}

// Keep one validated header, release it on a group change, and reject reloaded corruption.
void
ReuseGroups(CacheBacking backing, bool async) {
    Fixture f(Rows(513, {7}));
    const auto original = f.bytes;
    f.bytes.assign(19 + 4 * kSliceBytes + f.groups.back().length, 0);
    for (size_t i = 0; i < f.groups.size(); ++i) {
        const auto group = f.groups[i];
        std::copy_n(original.data() + 19 + group.offset,
                    group.length,
                    f.bytes.data() + 19 + 2 * i * kSliceBytes);
        f.groups[i].offset = 2 * i * kSliceBytes;
    }
    f.term.positions->length = f.bytes.size() - 19;
    {
        Harness h(f.bytes, backing, async);
        CachedPositionReader reader(
            *h.storage, f.bytes.size(), f.term, kSliceBytes, nullptr);
        Require(ReadNext(*h.storage,
                         PositionReads::Open(reader, 0, f.groups[0]),
                         kSliceBytes,
                         nullptr) == 7,
                "first reusable position differs");

        reject_allocation = true;
        for (size_t ordinal = 1; ordinal < 256; ++ordinal)
            Require(ReadNext(*h.storage,
                             PositionReads::Open(reader, ordinal, f.groups[0]),
                             kSliceBytes,
                             nullptr) == 7,
                    "reused singleton differs");
        reject_allocation = false;
        Require(h.input->reads.size() == 1 && !h.storage->Evict(),
                "active header was not pinned");

        Require(ReadNext(*h.storage,
                         PositionReads::Open(reader, 256, f.groups[1]),
                         kSliceBytes,
                         nullptr) == 7,
                "group transition differs");
        Require(h.storage->Evict(), "old document header stayed pinned");

        auto moved = std::move(reader);
        reject_allocation = true;
        Require(ReadNext(*h.storage,
                         PositionReads::Open(moved, 511, f.groups[1]),
                         kSliceBytes,
                         nullptr) == 7,
                "reader move lost validated bytes");
        reject_allocation = false;

        Require(ReadNext(*h.storage,
                         PositionReads::Open(moved, 512, f.groups[2]),
                         kSliceBytes,
                         nullptr) == 7,
                "last partial group differs");

        // Group zero was evicted. A fresh pin must validate the modified source.
        Write(h.input->bytes, 7 + 19, 0xff, 1);
        Fails([&] { PositionReads::Open(moved, 0, f.groups[0]); },
              milvus::DataFormatBroken);
    }

    for (int failure = 0; failure < 3; ++failure) {
        Harness h(f.bytes, backing, async);
        folly::CancellationSource cancel;
        milvus::OpContext ctx(cancel.getToken());
        {
            CachedPositionReader reader(
                *h.storage, f.bytes.size(), f.term, kSliceBytes, &ctx);
            Require(ReadNext(*h.storage,
                             PositionReads::Open(reader, 0, f.groups[0]),
                             kSliceBytes,
                             &ctx) == 7,
                    "initial reusable cursor missing");

            h.input->on_read = [&](size_t) {
                if (failure == 0)
                    throw milvus::SegcoreError(milvus::InsufficientResource,
                                               "injected group transition");
                if (failure == 1)
                    cancel.requestCancellation();
                if (failure == 2)
                    h.input->max_read = 0;
            };

            Fails([&] { PositionReads::Open(reader, 256, f.groups[1]); },
                  failure == 0   ? milvus::InsufficientResource
                  : failure == 1 ? milvus::FollyCancel
                                 : milvus::FileReadFailed);
        }

        h.input->on_read = {};
        h.input->max_read = SIZE_MAX;
        Require(h.storage->Evict(),
                "failed reader retained its previous header");
        CachedPositionReader retry(
            *h.storage, f.bytes.size(), f.term, kSliceBytes, nullptr);
        Require(ReadNext(*h.storage,
                         PositionReads::Open(retry, 256, f.groups[1]),
                         kSliceBytes,
                         nullptr) == 7,
                "group transition retry failed");
    }

    Harness h(f.bytes, backing, async);
    folly::CancellationSource cancel;
    milvus::OpContext ctx(cancel.getToken());
    CachedPositionReader reader(
        *h.storage, f.bytes.size(), f.term, kSliceBytes, &ctx);
    Require(ReadNext(*h.storage,
                     PositionReads::Open(reader, 0, f.groups[0]),
                     kSliceBytes,
                     &ctx) == 7,
            "pre-cancellation position missing");

    const auto reads = h.input->reads.size();
    cancel.requestCancellation();
    Fails([&] { PositionReads::Open(reader, 1, f.groups[0]); },
          milvus::FollyCancel);
    Require(h.input->reads.size() == reads, "cancelled header hit read source");
}

// Compact references fit before the boundary even when the legacy upper bound does not.
void
ExactHeaderWindow(CacheBacking backing, bool async, const Fixture& original) {
    auto f = original;
    const auto bytes = std::span(f.bytes).subspan(f.term.positions->offset,
                                                  f.groups[0].length);
    const auto header = DocumentPositionHeaderSize(bytes, 3);
    Require(header < DocumentPositionHeaderSize(3),
            "fixture needs a compact header");
    const auto shift = kSliceBytes - header - f.term.positions->offset;
    f.bytes.insert(f.bytes.begin(), shift, 0xa5);
    f.term.positions->offset += shift;

    Harness h(f.bytes, backing, async);
    {
        CachedPositionReader reader(
            *h.storage, f.bytes.size(), f.term, kSliceBytes, nullptr);
        auto cursor = PositionReads::Open(reader, 1, f.groups[0]);
        Require(
            ReadNext(*h.storage, cursor, kSliceBytes, nullptr) == UINT32_MAX &&
                !ReadNext(*h.storage, cursor, kSliceBytes, nullptr),
            "boundary singleton differs");
        Require(h.input->reads.size() == 1 && h.input->reads[0].offset == 0 &&
                    h.input->reads[0].length == kSliceBytes,
                "compact header read an unused payload slice");

        reject_allocation = true;
        Require(ReadNext(*h.storage,
                         PositionReads::Open(reader, 1, f.groups[0]),
                         kSliceBytes,
                         nullptr) == UINT32_MAX,
                "boundary header reuse differs");
        reject_allocation = false;
    }
    Require(h.storage->Evict(), "boundary header retained its pins");
}

void
SplitHeaderFailures(CacheBacking backing, bool async, const Fixture& original) {
    auto f = original;
    const auto group = std::span(f.bytes).subspan(f.term.positions->offset,
                                                  f.groups[0].length);
    const auto header = DocumentPositionHeaderSize(group, 3);
    const auto shift = kSliceBytes - header + 1 - f.term.positions->offset;
    f.bytes.insert(f.bytes.begin(), shift, 0xa5);
    f.term.positions->offset += shift;
    {
        Harness h(f.bytes, backing, async);
        Fails([&] { Cursor(h, f, 1, kSliceBytes); },
              milvus::InsufficientResource);
        Require(h.input->reads.size() == 1 &&
                    h.input->reads[0].length == kSliceBytes,
                "split header budget read beyond its prefix slice");
        Require(
            ReadNext(*h.storage, Cursor(h, f, 1), 2 * kSliceBytes, nullptr) ==
                UINT32_MAX,
            "split header retry differs");
        Require(
            h.input->reads.size() == 2 &&
                h.input->reads.back().offset == kSliceBytes,
            "split header reloaded the prefix or read extra payload slices");
    }

    for (int failure = 0; failure < 3; ++failure) {
        Harness h(f.bytes, backing, async);
        folly::CancellationSource cancel;
        milvus::OpContext ctx(cancel.getToken());
        h.input->on_read = [&](size_t offset) {
            if (offset < kSliceBytes)
                return;
            if (failure == 0)
                throw milvus::SegcoreError(milvus::InsufficientResource,
                                           "injected header extension");
            if (failure == 1)
                cancel.requestCancellation();
            if (failure == 2)
                h.input->max_read = 0;
        };

        Fails([&] { Cursor(h, f, 1, 2 * kSliceBytes, &ctx); },
              failure == 0   ? milvus::InsufficientResource
              : failure == 1 ? milvus::FollyCancel
                             : milvus::FileReadFailed);
        Require(h.input->reads.size() == 2,
                "header failure did not reach the extension read");

        h.input->on_read = {};
        h.input->max_read = SIZE_MAX;
        Require(h.storage->Evict(),
                "failed header extension retained prefix pins");
        Require(
            ReadNext(*h.storage, Cursor(h, f, 1), 2 * kSliceBytes, nullptr) ==
                UINT32_MAX,
            "header extension retry failed");
    }

    // Unknown prefixes fail without fetching the second slice.
    f.bytes[f.term.positions->offset] = 0xff;
    Harness bad(f.bytes, backing, async);
    Fails([&] { Cursor(bad, f, 1, kSliceBytes); }, milvus::DataFormatBroken);
    Require(bad.input->reads.size() == 1,
            "invalid prefix fetched another slice");

    // The old fixed header still spans both slices and needs full validation.
    Fixture legacy(Rows(3, {1}));
    legacy.bytes.assign(kSliceBytes - 10 + 68, 0);
    legacy.term.positions = Region{kSliceBytes - 10, 68};
    legacy.groups = {{0, 68}};
    for (size_t i = 0; i < 3; ++i) {
        Write(legacy.bytes, kSliceBytes - 10 + 8 + 20 * i, 1, 8);
        Write(legacy.bytes, kSliceBytes - 10 + 16 + 20 * i, i, 4);
    }

    Harness old(legacy.bytes, backing, async);
    Require(
        ReadNext(
            *old.storage, Cursor(old, legacy, 2), 2 * kSliceBytes, nullptr) ==
            2,
        "split legacy header differs");
    Require(old.input->reads.size() == 2,
            "legacy header extension read count differs");
}

void
Budget(CacheBacking backing) {
    {
        Fixture compact(Rows(3, {1}));
        const auto shift = kSliceBytes - 20;
        compact.bytes.insert(compact.bytes.begin(), shift, 0xa5);
        compact.term.positions->offset += shift;
        Harness h(compact.bytes, backing);
        Fails([&] { Cursor(h, compact, 0, kSliceBytes); },
              milvus::InsufficientResource);
        Require(h.input->reads.empty(),
                "cross-slice compact header exceeded budget after I/O");

        auto cursor = Cursor(h, compact, 2, 2 * kSliceBytes);
        Require(ReadNext(*h.storage, cursor, 2 * kSliceBytes, nullptr) == 1 &&
                    !ReadNext(*h.storage, cursor, 2 * kSliceBytes, nullptr),
                "cross-slice compact positions differ");
        Require(h.input->reads.size() == 1,
                "compact format probing added another read");
    }

    Fixture cross({{0, 1, 2}});
    const auto shift = kSliceBytes - 19 - 2;
    cross.bytes.insert(cross.bytes.begin(), shift, 0xa5);
    cross.term.positions->offset += shift;
    Harness h(cross.bytes, backing);
    Fails([&] { Cursor(h, cross, 0, kSliceBytes); },
          milvus::InsufficientResource);
    Require(h.input->reads.empty(), "oversized reference header did I/O");

    auto cursor = Cursor(h, cross, 0, 2 * kSliceBytes);
    Require(ReadNext(*h.storage, cursor, 2 * kSliceBytes, nullptr) == 0 &&
                ReadNext(*h.storage, cursor, 2 * kSliceBytes, nullptr) == 1 &&
                ReadNext(*h.storage, cursor, 2 * kSliceBytes, nullptr) == 2 &&
                !ReadNext(*h.storage, cursor, 2 * kSliceBytes, nullptr),
            "cross-slice header differs");

    Fixture huge(Rows{{0, 0}});
    huge.bytes.assign(19 + 28, 0);
    const uint64_t count = 8192 * 100000ULL + 1;
    const auto list_bytes =
        PositionListHeaderSize(count) + 8 * ((count + 255) / 256);
    Write(huge.bytes, 19 + 8, count, 8);
    Write(huge.bytes, 19 + 20, list_bytes, 8);
    huge.groups[0].length = 28 + list_bytes;
    huge.term.positions->length = huge.groups[0].length;
    const auto extent = 19 + huge.groups[0].length;
    Harness sparse(huge.bytes, backing, false, extent);
    Fails([&] { Cursor(sparse, huge, 0, kSliceBytes); },
          milvus::InsufficientResource);
    Require(sparse.input->reads.size() == 1,
            "oversized position list header read payload");
}

// Counts must be available even when the separate payload slice cannot be read.
void
UnpreparedCount(CacheBacking backing, bool async) {
    for (bool shared : {false, true}) {
        const Fixture f(Rows(257, {1, 2}), shared);
        Harness h(f.bytes, backing, async);
        CachedPositionReader reader(
            *h.storage, f.bytes.size(), f.term, kSliceBytes, nullptr);
        Fails([&] { reader.Count(0, f.groups[0]); }, milvus::UnexpectedError);
        Require(h.input->reads.empty(), "unprepared count performed I/O");

        PositionReads::Prepare(reader, 0, f.groups[0]);
        const auto reads = h.input->reads.size();
        reject_allocation = true;
        Require(reader.Count(0, f.groups[0]) == 2, "prepared count differs");
        reject_allocation = false;

        Fails([&] { reader.Count(256, f.groups[1]); }, milvus::UnexpectedError);
        Fails([&] { reader.Count(257, f.groups[1]); }, milvus::UnexpectedError);
        Fails(
            [&] {
                reader.Count(0, {f.term.positions->length, 1});
            },
            milvus::DataFormatBroken);
        Require(h.input->reads.size() == reads,
                "count loaded a different group");

        PositionReads::Prepare(reader, 256, f.groups[1]);
        Fails([&] { reader.Count(0, f.groups[0]); }, milvus::UnexpectedError);
        Require(reader.Count(256, f.groups[1]) == 2,
                "count used stale header metadata");
    }
}

void
MetadataCounts(CacheBacking backing, bool async) {
    const Rows rows{{UINT32_MAX, UINT32_MAX}, {UINT32_MAX}, {0, UINT32_MAX}};
    for (bool shared : {false, true}) {
        Fixture f(rows, shared);
        const auto header = DocumentPositionHeaderSize(
            std::span(f.bytes).subspan(f.term.positions->offset), rows.size());
        const auto shift = kSliceBytes - header - f.term.positions->offset;
        f.bytes.insert(f.bytes.begin(), shift, 0xa5);
        f.term.positions->offset += shift;
        Harness h(f.bytes, backing, async);
        h.input->on_read = [](size_t offset) {
            Require(offset < kSliceBytes, "count read a position payload");
        };
        QueryMemoryResource memory(16384);
        folly::CancellationSource cancel;
        milvus::OpContext context(cancel.getToken());
        {
            CachedPositionReader reader(*h.storage,
                                        f.bytes.size(),
                                        f.term,
                                        kSliceBytes,
                                        &context,
                                        memory);
            for (size_t d = 0; d < rows.size(); ++d) {
                Require(!PositionReads::OpenIfAtLeast(
                            reader, d, f.groups[0], rows[d].size() + 1),
                        "insufficient count opened a position payload");
                Require(reader.Count(d, f.groups[0]) == rows[d].size(),
                        "metadata count differs");
            }
            Require(h.input->reads.size() == 1,
                    "count fetched more than the header slice");

            auto moved = std::move(reader);
            reject_allocation = true;
            for (size_t d = rows.size(); d-- > 0;) {
                Require(!PositionReads::OpenIfAtLeast(
                            moved, d, f.groups[0], rows[d].size() + 1),
                        "moved reader opened insufficient positions");
                Require(moved.Count(d, f.groups[0]) == rows[d].size(),
                        "moved/reused count differs");
            }
            reject_allocation = false;

            h.input->on_read = {};
            auto admitted =
                PositionReads::OpenIfAtLeast(moved, 0, f.groups[0], 2);
            Require(admitted.has_value(), "exact count was rejected");
            auto cursor = std::move(*admitted);
            admitted.reset();
            Require(ReadNext(*h.storage, cursor, kSliceBytes, &context) ==
                            UINT32_MAX &&
                        ReadNext(*h.storage, cursor, kSliceBytes, &context) ==
                            UINT32_MAX &&
                        !ReadNext(*h.storage, cursor, kSliceBytes, &context),
                    "count changed subsequent positions");
            Require(h.input->reads.size() == 2,
                    "open after count did not reuse the pinned header");

            cancel.requestCancellation();
            Fails([&] { moved.Count(1, f.groups[0]); }, milvus::FollyCancel);
            Fails(
                [&] { PositionReads::OpenIfAtLeast(moved, 1, f.groups[0], 2); },
                milvus::FollyCancel);
            Require(h.input->reads.size() == 2, "cancelled count read source");
        }
        Require(memory.Used() == 0, "count retained query allocations");
        Require(h.storage->Evict(), "count retained cache pins");

        for (bool bad_header : {false, true}) {
            auto bytes = f.bytes;
            if (bad_header)
                bytes[f.term.positions->offset] = 0xff;
            else
                bytes[kSliceBytes] ^= 0x80;
            Harness bad(bytes, backing, async);
            CachedPositionReader reader(
                *bad.storage, bytes.size(), f.term, kSliceBytes, nullptr);
            if (bad_header) {
                Fails([&] { PositionReads::Prepare(reader, 0, f.groups[0]); },
                      milvus::DataFormatBroken);
            } else {
                PositionReads::Prepare(reader, 0, f.groups[0]);
                Require(reader.Count(0, f.groups[0]) == 2,
                        "body corruption changed metadata count");
                Fails(
                    [&] {
                        auto cursor =
                            PositionReads::Open(reader, 0, f.groups[0]);
                        ReadNext(*bad.storage, cursor, kSliceBytes, nullptr);
                    },
                    milvus::DataFormatBroken);
            }
        }
    }
}

void
SharedColdBodies(CacheBacking backing, bool async) {
    const Rows rows{
        {UINT32_MAX, UINT32_MAX}, {UINT32_MAX, UINT32_MAX}, {UINT32_MAX}};
    const auto fixture = [&](size_t before_boundary) {
        Fixture f(rows, true);
        const auto header = SharedPositionHeaderSize(
            std::span(f.bytes).subspan(f.term.positions->offset), 3);
        const auto shift =
            kSliceBytes - before_boundary - header - f.term.positions->offset;
        f.bytes.insert(f.bytes.begin(), shift, 0xa5);
        f.term.positions->offset += shift;
        return f;
    };
    const auto f = fixture(0);
    {
        Harness h(f.bytes, backing, async);
        CachedPositionReader reader(
            *h.storage, f.bytes.size(), f.term, kSliceBytes, nullptr);
        Require(ReadNext(*h.storage,
                         PositionReads::Open(reader, 0, f.groups[0]),
                         kSliceBytes,
                         nullptr) == UINT32_MAX,
                "cold shared body differs");
        Require(h.input->reads.size() == 2,
                "shared header/body must occupy two source slices");

        reject_allocation = true;
        auto cursor = PositionReads::Open(reader, 1, f.groups[0]);
        Require(
            ReadNext(*h.storage, cursor, kSliceBytes, nullptr) == UINT32_MAX &&
                ReadNext(*h.storage, cursor, kSliceBytes, nullptr) ==
                    UINT32_MAX &&
                !ReadNext(*h.storage, cursor, kSliceBytes, nullptr),
            "cached shared block differs");
        reject_allocation = false;
        Require(h.input->reads.size() == 2,
                "adjacent shared document reread source");
    }

    for (int fault = 0; fault < 3; ++fault) {
        Harness h(f.bytes, backing, async);
        folly::CancellationSource cancel;
        milvus::OpContext context(cancel.getToken());
        h.input->on_read = [&](size_t offset) {
            if (offset < kSliceBytes)
                return;
            if (fault == 0)
                throw milvus::SegcoreError(milvus::InsufficientResource,
                                           "injected shared body read");
            if (fault == 1)
                cancel.requestCancellation();
            if (fault == 2)
                h.input->max_read = 0;
        };

        Fails([&] { Cursor(h, f, 0, kSliceBytes, &context); },
              fault == 0   ? milvus::InsufficientResource
              : fault == 1 ? milvus::FollyCancel
                           : milvus::FileReadFailed);
        Require(h.input->reads.size() == 2,
                "shared failure missed the cold body read");

        h.input->on_read = {};
        h.input->max_read = SIZE_MAX;
        Require(h.storage->Evict(), "failed shared body retained pins");
        Require(ReadNext(*h.storage,
                         Cursor(h, f, 0, kSliceBytes),
                         kSliceBytes,
                         nullptr) == UINT32_MAX,
                "shared body retry failed");
    }

    for (int fault = 0; fault < 2; ++fault) {
        auto bad = f;
        if (fault == 0)
            bad.bytes[kSliceBytes + 4] = 1;
        else
            bad.bytes[bad.term.positions->offset + 5] ^= 2;
        Harness h(bad.bytes, backing, async);
        Fails([&] { Cursor(h, bad, 0, kSliceBytes); },
              milvus::DataFormatBroken);
        Require(h.storage->Evict(), "corrupt shared document retained pins");
    }

    const auto split = fixture(8);
    Harness h(split.bytes, backing, async);
    Fails([&] { Cursor(h, split, 0, kSliceBytes); },
          milvus::InsufficientResource);
    Require(h.input->reads.size() == 1,
            "oversized shared block pin read the second slice");
    Require(ReadNext(*h.storage,
                     Cursor(h, split, 0, 2 * kSliceBytes),
                     2 * kSliceBytes,
                     nullptr) == UINT32_MAX,
            "split shared block retry failed");
}

void
SharedGroups(CacheBacking backing, bool async) {
    Rows rows(513);
    for (size_t d = 0; d < rows.size(); ++d) {
        rows[d].resize(1 + d % 256);
        for (size_t p = 0; p < rows[d].size(); ++p) rows[d][p] = d * 10 + p / 2;
    }
    rows[0] = {0, 0, UINT32_MAX, UINT32_MAX};
    rows[512] = {1, 1, UINT32_MAX};

    const Fixture f(rows, true);
    Harness h(f.bytes, backing, async);
    QueryMemoryResource memory(16384);
    size_t reader_bytes = 0;
    std::optional<CachedPositionCursor> detached;
    {
        CachedPositionReader reader(*h.storage,
                                    f.bytes.size(),
                                    f.term,
                                    2 * kSliceBytes,
                                    nullptr,
                                    memory);
        Require(memory.Used() == 0, "unused shared reader allocated scratch");
        detached.emplace(PositionReads::Open(reader, 0, f.groups[0]));
        reader_bytes = memory.Used();
        Require(reader_bytes >= sizeof(SharedPositionReader),
                "shared metadata bypassed query budget");

        for (size_t d = 0; d < rows.size(); ++d) {
            PositionReads::Prepare(reader, d, f.groups[d / 256]);
            Require(reader.Count(d, f.groups[d / 256]) == rows[d].size(),
                    "shared group metadata count differs");
            auto c = PositionReads::Open(reader, d, f.groups[d / 256]);
            auto moved = std::move(
                c);  // Move before first Next must preserve decoded values.
            Require(moved.Count() == rows[d].size(), "shared count differs");
            for (auto v : rows[d])
                Require(
                    ReadNext(*h.storage, moved, 2 * kSliceBytes, nullptr) == v,
                    "shared scan differs");
            Require(
                !ReadNext(*h.storage, moved, 2 * kSliceBytes, nullptr) &&
                    !ReadSeek(*h.storage, moved, 0, 2 * kSliceBytes, nullptr),
                "shared EOF rewound");
        }

        for (size_t d = rows.size(); d-- > 0;) {
            auto c = PositionReads::Open(reader, d, f.groups[d / 256]);
            Require(
                ReadSeek(
                    *h.storage, c, rows[d].back(), 2 * kSliceBytes, nullptr) ==
                    rows[d].back(),
                "reverse shared seek differs");
        }
    }
    Require(memory.Used() == 0, "detached shared cursor retains query scratch");

    QueryMemoryResource exact(reader_bytes);
    {
        CachedPositionReader reader(*h.storage,
                                    f.bytes.size(),
                                    f.term,
                                    2 * kSliceBytes,
                                    nullptr,
                                    exact);
        for (size_t d : {size_t{0}, size_t{256}, size_t{512}}) {
            Require(ReadNext(*h.storage,
                             PositionReads::Open(reader, d, f.groups[d / 256]),
                             2 * kSliceBytes,
                             nullptr) == rows[d][0],
                    "bounded shared group change failed");
            Require(exact.Used() == reader_bytes,
                    "shared group change retained old scratch");
        }
    }
    Require(exact.Used() == 0, "bounded shared reader leaked scratch");

    QueryMemoryResource limited(reader_bytes - 1);
    Fails(
        [&] {
            CachedPositionReader reader(*h.storage,
                                        f.bytes.size(),
                                        f.term,
                                        2 * kSliceBytes,
                                        nullptr,
                                        limited);
            PositionReads::Open(reader, 0, f.groups[0]);
        },
        milvus::InsufficientResource);
    Require(limited.Used() == 0,
            "failed shared reader allocation leaked scratch");

    Require(h.storage->Evict(), "decoded shared cursor retains cache pins");
    Require(
        ReadNext(*h.storage, *detached, 2 * kSliceBytes, nullptr) == 0 &&
            ReadNext(*h.storage, *detached, 2 * kSliceBytes, nullptr) == 0 &&
            ReadSeek(
                *h.storage, *detached, UINT32_MAX, 2 * kSliceBytes, nullptr) ==
                UINT32_MAX &&
            ReadNext(*h.storage, *detached, 2 * kSliceBytes, nullptr) ==
                UINT32_MAX &&
            !ReadNext(*h.storage, *detached, 2 * kSliceBytes, nullptr),
        "shared cursor borrowed expired reader state");
}

}  // namespace

TEST(AvocetCachedPositions, Contracts) {
    try {
        const auto page_bytes = sysconf(_SC_PAGESIZE);
        Require(page_bytes > 0, "cannot determine backing page size");
        Require(!ImplicitNext<CachedPositionCursor> &&
                    !ImplicitSeek<CachedPositionCursor>,
                "position cursor still has implicit loading advances");
        Require(!std::is_constructible_v<CachedPositionCursor,
                                         CachedStorage&,
                                         uint64_t,
                                         const ByteTermDescriptor&,
                                         uint64_t,
                                         Region,
                                         uint64_t,
                                         milvus::OpContext*>,
                "position cursor still has an implicit loading constructor");
        milvus::cachinglayer::Manager::ConfigureTieredStorage(
            {},
            {kCapacity, kCapacity, kCapacity, kCapacity, kCapacity, kCapacity},
            false,
            true,
            {0, false, 1000},
            std::chrono::milliseconds(0));

        Rows rows(3);
        rows[0].resize(3000000);
        rows[1] = {UINT32_MAX};
        rows[2] = {0, 0, 2, UINT32_MAX};
        for (size_t i = 0; i < rows[0].size(); ++i) rows[0][i] = i * 1024;
        const Fixture large(rows);
        Require(large.bytes.size() > 4 * kSliceBytes,
                "fixture must span five slices");

        for (auto backing : {CacheBacking::Memory, CacheBacking::LocalFile}) {
            for (bool async : {false, true}) {
                ExplicitAdvance(backing, async, rows, large);
                NoLeaks();
                BatchHeaders(backing, async);
                NoLeaks();
                BatchBodies(backing, async);
                NoLeaks();
                SharedBodyBoundary(backing, async);
                NoLeaks();

                SeekBatchValues(backing, async, rows, large);
                NoLeaks();
                SeekBatchAdjacent(backing, async, rows, large);
                NoLeaks();
                SeekBatchFailures(backing, async, rows, large);
                NoLeaks();
                ContinuationBounds(backing, async, rows, large);
                NoLeaks();
                InitialSeekBounds(backing, async, rows, large);
                NoLeaks();

                UnpreparedCount(backing, async);
                NoLeaks();
                MetadataCounts(backing, async);
                NoLeaks();
                SharedGroups(backing, async);
                NoLeaks();
                SharedColdBodies(backing, async);
                NoLeaks();

                ExactHeaderWindow(backing, async, large);
                NoLeaks();
                SplitHeaderFailures(backing, async, large);
                NoLeaks();
                ReusePositionBodies(backing, async);
                NoLeaks();
                ReusePositionListHeaders(backing, async);
                NoLeaks();
                ReuseGroups(backing, async);
                NoLeaks();

                ScanAndSeek(backing, async);
                NoLeaks();
                SelectiveRead(backing, async, rows, large);
                NoLeaks();
                DetachedShortBody(backing, async, large);
                NoLeaks();
                Failures(backing, async, rows, large);
                NoLeaks();
            }

            SeekBatchTail(backing);
            NoLeaks();
            ClippedBatchPlans(backing);
            NoLeaks();

            struct ColdCase {
                uint64_t budget, tail;
                bool combined;
            };

            for (auto stage :
                 {PositionBatchStage::Groups, PositionBatchStage::Headers})
                for (const auto c :
                     {ColdCase{kSliceBytes, kSliceBytes, false},
                      ColdCase{2 * kSliceBytes, kSliceBytes, true},
                      ColdCase{3 * kSliceBytes / 2, kSliceBytes / 2, true},
                      ColdCase{kSliceBytes, kSliceBytes / 2, false},
                      ColdCase{3 * kSliceBytes / 2, kSliceBytes / 2 + 1, false},
                      ColdCase{3 * kSliceBytes / 2 - 1,
                               kSliceBytes / 2 - 1,
                               false}}) {
                    ColdPositionBatch(
                        backing, stage, c.budget, c.tail, c.combined);
                    NoLeaks();
                    if (c.combined)
                        for (bool fail : {false, true})
                            for (bool cancel : {false, true}) {
                                if (!fail && !cancel)
                                    continue;
                                ColdPositionBatch(backing,
                                                  stage,
                                                  c.budget,
                                                  c.tail,
                                                  true,
                                                  fail,
                                                  cancel);
                                NoLeaks();
                            }
                }

            for (bool shared : {false, true})
                for (const auto c :
                     {ColdCase{3 * kSliceBytes / 2, kSliceBytes / 2, true},
                      ColdCase{3 * kSliceBytes / 2 +
                                   static_cast<uint64_t>(page_bytes),
                               kSliceBytes / 2 + 1,
                               true},
                      ColdCase{kSliceBytes, kSliceBytes, false},
                      ColdCase{2 * kSliceBytes, kSliceBytes, true},
                      ColdCase{kSliceBytes, kSliceBytes / 2, false},
                      ColdCase{3 * kSliceBytes / 2, kSliceBytes / 2 + 1, false},
                      ColdCase{3 * kSliceBytes / 2 - 1,
                               kSliceBytes / 2 - 1,
                               false}}) {
                    ColdPositionBatch(backing,
                                      PositionBatchStage::Opening,
                                      c.budget,
                                      c.tail,
                                      c.combined,
                                      false,
                                      false,
                                      shared);
                    NoLeaks();
                    if (c.combined)
                        for (bool fail : {false, true})
                            for (bool cancel : {false, true}) {
                                if (!fail && !cancel)
                                    continue;
                                ColdPositionBatch(backing,
                                                  PositionBatchStage::Opening,
                                                  c.budget,
                                                  c.tail,
                                                  true,
                                                  fail,
                                                  cancel,
                                                  shared);
                                NoLeaks();
                            }
                }

            Corruption(backing);
            NoLeaks();
            Budget(backing);
            NoLeaks();
        }
    } catch (...) {
        reject_allocation = false;
        throw;
    }
}
