// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "posting/cached_posting_cursor.h"
#include "support/posting_driver.h"
#include "storage/query_batch.h"
#include "base/query_memory.h"
#include "cachinglayer/Manager.h"
#include "common/OpContext.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/hash/Checksum.h"
#include <array>
#include <atomic>
#include <future>
#include <functional>
#include <iostream>
#include <mutex>
#include <random>
#include <type_traits>
#include <unistd.h>
#include <tuple>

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
using avocet::test::ReadNext;
using avocet::test::ReadSeek;
template <class T>
concept ImplicitNext = requires(T& cursor) { cursor.Next(); };
template <class T>
concept ImplicitSeek = requires(T& cursor) { cursor.Seek(uint32_t{}); };
static_assert(!ImplicitNext<CachedPostingCursor>);
static_assert(!ImplicitSeek<CachedPostingCursor>);
static_assert(!std::is_constructible_v<CachedPostingCursor,
                                       CachedStorage&,
                                       uint64_t,
                                       const ByteTermDescriptor&,
                                       uint64_t,
                                       milvus::OpContext*>);
constexpr int64_t kCapacity = 128 * kSliceBytes;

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
    throw std::runtime_error("expected failure");
}

struct Fixture {
    std::vector<uint8_t> bytes = std::vector<uint8_t>(17, 0xa5);
    ByteTermDescriptor term{};
    std::vector<Region> positions;

    Fixture(std::span<const uint32_t> docs, bool positioned) {
        term.document_frequency = docs.size();
        term.min_docid = docs.front();
        term.max_docid = docs.back();

        std::vector<uint64_t> lengths;
        uint64_t total = 0;
        for (size_t begin = 0; begin < docs.size(); begin += 256) {
            const uint64_t length =
                8 + 20 * std::min(size_t{256}, docs.size() - begin);
            positions.push_back({total, length});
            lengths.push_back(length);
            total += length;
        }

        if (positioned)
            term.positions = Region{31, total};
        if (docs.size() > 1) {
            const auto encoded = EncodePostingList(
                docs,
                positioned ? std::optional<std::span<const uint64_t>>(lengths)
                           : std::nullopt);
            term.posting = {bytes.size(), encoded.size()};
            bytes.insert(bytes.end(), encoded.begin(), encoded.end());
        }
    }
};

struct Input : milvus::MemoryInputStream {
    explicit Input(std::span<const uint8_t> data)
        : MemoryInputStream(nullptr, 0), bytes(9, 0xa7) {
        bytes.insert(bytes.end(), data.begin(), data.end());
    }

    std::vector<uint8_t> bytes;
    std::vector<Region> reads;
    std::mutex mutex;
    size_t max_read = SIZE_MAX;
    std::function<void(size_t)> on_read;

    size_t
    Size() const override {
        return bytes.size();
    }

    size_t
    ReadAt(void* dst, size_t offset, size_t count) override {
        Require(offset <= bytes.size() && count <= bytes.size() - offset &&
                    count <= 2 * kSliceBytes,
                "unbounded source read");
        {
            std::lock_guard lock(mutex);
            reads.push_back({offset - 9, count});
        }
        if (on_read)
            on_read(offset - 9);
        const auto n = std::min(count, max_read);
        std::memcpy(dst, bytes.data() + offset, n);
        return n;
    }
};

struct Harness {
    std::shared_ptr<Input> input;
    std::unique_ptr<CachedStorage> storage;

    Harness(std::span<const uint8_t> bytes,
            CacheBacking backing,
            bool async,
            bool bad_crc = false)
        : input(std::make_shared<Input>(bytes)) {
        std::vector<CachedEntry> entries(2, {{input, 9, 0, 0}, true});
        entries.push_back(
            {{input,
              9,
              bytes.size(),
              ~folly::crc32c(bytes.data(), bytes.size()) ^ uint32_t(bad_crc)},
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

CachedPostingCursor
Cursor(Harness& h,
       const Fixture& f,
       uint64_t budget = 2 * kSliceBytes,
       milvus::OpContext* ctx = nullptr) {
    return PostingReads::Open(*h.storage, f.bytes.size(), f.term, budget, ctx);
}

void
CheckReference(const CachedPostingCursor& cursor,
               const Fixture& f,
               std::optional<uint64_t> rank) {
    Require(cursor.Ordinal() == rank, "global document ordinal differs");
    const auto region = cursor.CurrentPositionGroup();
    if (!rank || !f.term.positions) {
        Require(!region, "unexpected position reference");
        return;
    }
    const auto expected = f.positions.at(*rank / 256);
    Require(region && region->offset == expected.offset &&
                region->length == expected.length,
            "position reference differs");
}

void
NoLeaks() {
    auto& manager = milvus::cachinglayer::Manager::GetInstance();
    const milvus::cachinglayer::ResourceUsage all{kCapacity, kCapacity};
    Require(manager.ReserveLoadingResourceWithTimeout(
                all, std::chrono::milliseconds(0)),
            "resources leaked");
    manager.ReleaseLoadingResource(all);
}

std::pmr::vector<CachedPostingCursor>
OpenBatch(Harness& h,
          std::span<const ByteTermDescriptor> terms,
          std::pmr::memory_resource& memory,
          milvus::OpContext* context = nullptr) {
    return PostingReads::OpenBatch(*h.storage,
                                   h.input->bytes.size() - 9,
                                   terms,
                                   2 * kSliceBytes,
                                   context,
                                   memory);
}

// Return complete cursors in clause order; shared headers survive vector/move destruction.
void
BatchOwnership(CacheBacking backing, bool async) {
    const std::array<uint32_t, 3> docs{3, 7, UINT32_MAX};
    const Fixture f(docs, true);
    std::pmr::unsynchronized_pool_resource memory;

    Harness h(f.bytes, backing, async);
    ByteTermDescriptor singleton{};
    singleton.document_frequency = 1;
    singleton.min_docid = singleton.max_docid = 5;
    const std::array terms{f.term, singleton, f.term};

    auto cursors = OpenBatch(h, terms, memory);
    Require(cursors.get_allocator().resource() == &memory,
            "batch ignored query memory");
    Require(cursors.size() == 3 && ReadNext(*h.storage, cursors[0]) == 3 &&
                ReadNext(*h.storage, cursors[1]) == 5 &&
                ReadSeek(*h.storage, cursors[2], UINT32_MAX) == UINT32_MAX,
            "batch changed clause order or independent cursors");

    auto moved = std::move(cursors[0]);
    cursors.clear();

    h.storage->Evict();
    Require(ReadSeek(*h.storage, moved, 7) == 7 &&
                ReadNext(*h.storage, moved) == UINT32_MAX &&
                !ReadNext(*h.storage, moved),
            "batch header ownership did not survive move");
    Require(OpenBatch(h, {}, memory).empty(), "empty batch produced cursors");

    folly::CancellationSource cancel;
    cancel.requestCancellation();
    milvus::OpContext context(cancel.getToken());
    Fails([&] { OpenBatch(h, terms, memory, &context); }, milvus::FollyCancel);
    Fails([&] { OpenBatch(h, {}, memory, &context); }, milvus::FollyCancel);

    Harness cold(f.bytes, backing, async);
    auto invalid = f.term;
    invalid.document_frequency = 0;
    Fails(
        [&] {
            OpenBatch(cold, std::array{f.term, invalid}, memory);
        },
        milvus::DataFormatBroken);
    Require(cold.input->reads.empty(),
            "batch read headers before validating all descriptors");

    auto inline_only =
        OpenBatch(cold, std::array{singleton, singleton}, memory);
    Require(ReadNext(*cold.storage, inline_only[0]) == 5 &&
                ReadNext(*cold.storage, inline_only[1]) == 5 &&
                cold.input->reads.empty(),
            "singleton batch read source");

    auto tail = f;
    const auto header_bytes =
        PostingListHeaderSize(tail.term.document_frequency, true);
    Require(header_bytes > 1, "cross-slice fixture needs a multi-byte header");
    tail.term.posting.offset = kSliceBytes - header_bytes + 1;
    tail.bytes.assign(tail.term.posting.offset + tail.term.posting.length, 0);
    std::copy_n(f.bytes.data() + f.term.posting.offset,
                f.term.posting.length,
                tail.bytes.data() + tail.term.posting.offset);
    Harness partial(tail.bytes, backing, async);
    const std::array last{tail.term};
    Fails(
        [&] {
            PostingReads::OpenBatch(*partial.storage,
                                    tail.bytes.size(),
                                    last,
                                    kSliceBytes,
                                    nullptr,
                                    memory);
        },
        milvus::InsufficientResource);
    Require(partial.input->reads.empty(), "over-budget header read source");

    auto final = PostingReads::OpenBatch(*partial.storage,
                                         tail.bytes.size(),
                                         last,
                                         3 * kSliceBytes / 2,
                                         nullptr,
                                         memory);
    Require(
        ReadNext(*partial.storage, final[0], 3 * kSliceBytes / 2) == 3 &&
            ReadSeek(
                *partial.storage, final[0], UINT32_MAX, 3 * kSliceBytes / 2) ==
                UINT32_MAX,
        "short final header slice was rejected or misread");
}

// OpenBatch already owns these complete slice windows; traversal must not pin again.
void
ReuseHeaderWindow(CacheBacking backing, bool async) {
    std::vector<uint32_t> docs(17000);
    for (size_t i = 0; i < docs.size(); ++i) docs[i] = i + 2 * (i / 4);
    const Fixture f(docs, true);

    Harness h(f.bytes, backing, async);
    std::pmr::unsynchronized_pool_resource memory;

    folly::CancellationSource cancel;
    milvus::OpContext context(cancel.getToken());
    auto cursors = OpenBatch(h, std::array{f.term, f.term}, memory, &context);
    const auto prepares = prepare_calls.load();
    const auto reads = h.input->reads.size();

    for (size_t rank : {0u, 8191u, 8192u, 16384u, 16999u}) {
        Require(ReadSeek(*h.storage, cursors[0], docs[rank]) == docs[rank],
                "retained seek differs");
        CheckReference(cursors[0], f, rank);
    }
    for (const auto doc : docs)
        Require(ReadNext(*h.storage, cursors[1]) == doc,
                "retained scan differs");
    Require(!ReadNext(*h.storage, cursors[1]), "retained scan EOF differs");
    Require(prepare_calls == prepares && h.input->reads.size() == reads,
            "retained header window reacquired posting groups");

    auto moved = std::move(cursors[0]);
    cursors.clear();

    h.storage->Evict();
    Require(moved.SeekBuffered(docs.back()) == docs.back(),
            "retained bytes lost after move/evict");
    cancel.requestCancellation();
    Fails([&] { moved.SeekBuffered(docs.back()); }, milvus::FollyCancel);
}

// Only a directory-free list has a complete first-group range before loading.
void
SingleGroupOpening(CacheBacking backing, bool async) {
    for (bool positioned : {false, true})
        for (size_t count : {8192, 8193}) {
            std::vector<uint32_t> docs(count);
            for (size_t i = 0; i < count; ++i) docs[i] = i * 1025;
            Fixture f(docs, positioned);
            const std::vector<uint8_t> encoded(
                f.bytes.begin() + f.term.posting.offset, f.bytes.end());
            f.term.posting.offset =
                kSliceBytes - PostingListHeaderSize(count, positioned);
            f.bytes.assign(3 * kSliceBytes, 0xa5);
            std::copy(encoded.begin(),
                      encoded.end(),
                      f.bytes.begin() + f.term.posting.offset);
            Harness h(f.bytes, backing, async);
            std::pmr::unsynchronized_pool_resource memory;

            auto cursors = OpenBatch(h, std::array{f.term}, memory);
            Require(!cursors[0].Ordinal(),
                    "opening decoded or advanced the first group");
            Require(h.input->reads.size() == 1 &&
                        h.input->reads[0].offset == 0 &&
                        h.input->reads[0].length ==
                            (count == 8192 ? 2 * kSliceBytes : kSliceBytes),
                    "single-group bound or directory-dependent header plan "
                    "differs");
            Require(ReadNext(*h.storage, cursors[0]) == docs.front() &&
                        ReadSeek(*h.storage, cursors[0], docs.back()) ==
                            docs.back(),
                    "initial payload changed document/ordinal decoding");
            Require(h.input->reads.size() == (count == 8192 ? 1 : 2),
                    "prepared initial body was read again");

            auto bad = f.term;
            ++bad.min_docid;
            Harness wrong(f.bytes, backing, async);
            auto invalid = OpenBatch(wrong, std::array{bad}, memory);
            Fails([&] { ReadNext(*wrong.storage, invalid[0]); },
                  milvus::DataFormatBroken);

            bad = f.term;
            bad.posting.length = f.bytes.size() - bad.posting.offset;
            Harness huge(f.bytes, backing, async);
            Fails([&] { OpenBatch(huge, std::array{bad}, memory); },
                  milvus::DataFormatBroken);
            Require(huge.input->reads.size() == 1 &&
                        huge.input->reads[0].length == kSliceBytes,
                    "invalid extent caused unbounded initial prefetch");
        }
}

// Plans preserve rank and never prepare storage, including warm-cache hits.
void
ExplicitAdvance(CacheBacking backing,
                bool async,
                const Fixture& f,
                std::span<const uint32_t> docs) {
    Harness h(f.bytes, backing, async);
    auto cursor = Cursor(h, f);
    for (size_t rank :
         {size_t{0}, size_t{8192}, size_t{16384}, docs.size() - 1}) {
        const auto reads = h.input->reads.size();
        const auto prepares = prepare_calls.load();
        reject_allocation = true;
        Require(!cursor.SeekBuffered(docs[rank]),
                "unprepared seek returned a document");
        const auto plan = cursor.PlanSeek(docs[rank]);
        Require(plan && plan->group == rank / 8192,
                "seek planned the wrong group");
        const auto repeated = cursor.PlanSeek(docs[rank]);
        Require(repeated && repeated->group == plan->group &&
                    repeated->range.offset == plan->range.offset,
                "planning advanced state");
        CheckReference(cursor, f, std::nullopt);
        reject_allocation = false;
        Require(h.input->reads.size() == reads && prepare_calls == prepares,
                "buffered seek or planning accessed storage");

        auto lease = h.storage->Prepare(
            std::array{plan->range}, 2 * kSliceBytes, nullptr);
        const auto prepared = prepare_calls.load();
        reject_allocation = true;
        cursor.DecodeGroup(plan->group, std::move(lease));
        Require(cursor.SeekBuffered(docs[rank]) == docs[rank],
                "prepared seek differs");
        CheckReference(cursor, f, rank);
        reject_allocation = false;
        Require(prepare_calls == prepared,
                "decode fetched prepared data again");
    }

    Require(!cursor.NextBuffered() && !cursor.PlanNext() &&
                !cursor.SeekBuffered(0) && !cursor.PlanSeek(0),
            "end-of-list advance was not sticky");

    auto past_end = Cursor(h, f);
    Require(!past_end.SeekBuffered(UINT32_MAX) &&
                !past_end.PlanSeek(UINT32_MAX) && !past_end.SeekBuffered(0) &&
                !past_end.PlanSeek(0),
            "seek past maximum rewound");

    auto scan = Cursor(h, f);
    Require(!scan.NextBuffered(), "fresh scan read its body");
    const auto first = scan.PlanNext();
    Require(first && first->group == 0, "scan skipped first group");
    scan.DecodeGroup(
        first->group,
        h.storage->Prepare(std::array{first->range}, 2 * kSliceBytes, nullptr));
    const auto prepares = prepare_calls.load();
    reject_allocation = true;
    for (size_t rank = 0; rank < 8192; ++rank) {
        Require(scan.NextBuffered() == docs[rank], "prepared scan differs");
        CheckReference(scan, f, rank);
    }
    Require(!scan.NextBuffered(), "scan implicitly loaded the next group");
    const auto next = scan.PlanNext();
    Require(next && next->group == 1 && prepare_calls == prepares,
            "scan plan accessed storage");
    reject_allocation = false;
    scan.DecodeGroup(
        next->group,
        h.storage->Prepare(std::array{next->range}, 2 * kSliceBytes, nullptr));
    Require(scan.NextBuffered() == docs[8192],
            "next prepared group skipped a document");
    CheckReference(scan, f, 8192);

    const Fixture singleton(std::array<uint32_t, 1>{7}, true);
    Harness inline_storage(singleton.bytes, backing, async);
    auto inlined = Cursor(inline_storage, singleton);
    Require(inlined.NextBuffered() == 7 && !inlined.NextBuffered() &&
                !inlined.PlanNext() && !inlined.SeekBuffered(0) &&
                !inlined.PlanSeek(0) && inline_storage.input->reads.empty(),
            "inline cursor planned a body or rewound");

    folly::CancellationSource cancel;
    milvus::OpContext context(cancel.getToken());
    auto cancelled = Cursor(h, f, 2 * kSliceBytes, &context);
    cancel.requestCancellation();
    const auto before = prepare_calls.load();
    Fails([&] { cancelled.NextBuffered(); }, milvus::FollyCancel);
    Fails([&] { cancelled.SeekBuffered(0); }, milvus::FollyCancel);
    Fails([&] { cancelled.PlanNext(); }, milvus::FollyCancel);
    Fails([&] { cancelled.PlanSeek(0); }, milvus::FollyCancel);
    Require(prepare_calls == before, "cancelled planning prepared data");
}

void
BatchGroups(CacheBacking backing,
            bool async,
            const Fixture& f,
            std::span<const uint32_t> docs) {
    auto bytes = f.bytes;
    bytes.insert(bytes.end(), f.bytes.begin(), f.bytes.end());
    auto second = f.term;
    second.posting.offset += f.bytes.size();
    ByteTermDescriptor lead{};
    lead.document_frequency = 1;
    lead.min_docid = lead.max_docid = docs.back();
    const std::array terms{lead, f.term, second};
    std::pmr::unsynchronized_pool_resource memory;
    Harness h(bytes, backing, async);

    auto cursors = OpenBatch(h, terms, memory);
    for (size_t rank : {size_t{0},
                        size_t{8191},
                        size_t{8192},
                        size_t{8193},
                        docs.size() - 1}) {
        prepare_calls = 0;
        const auto through =
            PostingReads::PrepareSeekBatch(cursors, 0, docs[rank], memory);
        Require(prepare_calls <= 1,
                "batched posting decoder reacquired storage");
        const auto group_end =
            std::min(docs.size() - 1, (rank / 8192 + 1) * 8192 - 1);
        Require(through == docs[group_end],
                "prepared bound differs from retained group coverage");
        const auto reads = h.input->reads.size();
        for (size_t i = 1; i < cursors.size(); ++i) {
            Require(ReadSeek(*h.storage, cursors[i], docs[rank]) == docs[rank],
                    "prepared group seek differs");
            CheckReference(cursors[i], f, rank);
        }
        Require(h.input->reads.size() == reads && !cursors[0].Ordinal(),
                "batch read again or advanced lead");
        reject_allocation = true;
        PostingReads::PrepareSeekBatch(cursors, 0, docs[rank], memory);
        reject_allocation = false;
    }

    auto moved = std::move(cursors[1]);
    cursors.clear();

    h.storage->Evict();
    const auto reads = h.input->reads.size();
    Require(ReadSeek(*h.storage, moved, docs.back()) == docs.back(),
            "moved batch cursor lost group");
    Require(h.input->reads.size() == reads, "moving cursor released its group");
    auto other = PostingReads::Open(
        *h.storage, bytes.size(), second, 2 * kSliceBytes, nullptr);
    Require(ReadSeek(*h.storage, other, docs.back()) == docs.back() &&
                h.input->reads.size() > reads,
            "one cursor kept another cursor's unused group pinned");
    CheckReference(moved, f, docs.size() - 1);
    Require(!ReadNext(*h.storage, moved), "prepared group EOF differs");

    Harness cold(bytes, backing, async);
    auto exhausted = lead;
    exhausted.min_docid = exhausted.max_docid = 0;
    auto stopped =
        OpenBatch(cold, std::array{lead, f.term, exhausted, second}, memory);
    const auto before = cold.input->reads.size();
    Require(!PostingReads::PrepareSeekBatch(stopped, 0, docs.back(), memory),
            "exhausted follower returned coverage");
    Require(cold.input->reads.size() == before,
            "known exhausted follower prefetched groups");

    folly::CancellationSource cancel;
    milvus::OpContext context(cancel.getToken());
    auto cancelled = OpenBatch(cold, terms, memory, &context);
    cancel.requestCancellation();
    Fails(
        [&] {
            PostingReads::PrepareSeekBatch(cancelled, 0, docs.back(), memory);
        },
        milvus::FollyCancel);
    Require(cold.input->reads.size() == before,
            "cancelled preparation read groups");

    std::pmr::vector<CachedPostingCursor> mixed(&memory);
    mixed.reserve(3);
    mixed.push_back(PostingReads::Open(
        *h.storage, bytes.size(), lead, 2 * kSliceBytes, nullptr));
    mixed.push_back(PostingReads::Open(
        *h.storage, bytes.size(), f.term, 2 * kSliceBytes, nullptr));
    mixed.push_back(PostingReads::Open(
        *cold.storage, bytes.size(), second, 2 * kSliceBytes, nullptr));
    Fails(
        [&] { PostingReads::PrepareSeekBatch(mixed, 0, docs.back(), memory); },
        milvus::UnexpectedError);
    {
        auto initial = OpenBatch(h, std::array{second, f.term}, memory);
        const auto through =
            PostingReads::PrepareInitialSeekBatch(initial, 1, memory);
        Require(!through || *through == docs[8191],
                "initial preparation bound differs");
        const auto reads = h.input->reads.size();
        for (auto& cursor : initial) {
            Require(!cursor.Ordinal(),
                    "initial preparation advanced a posting");
            Require(ReadSeek(*h.storage, cursor, 0) == docs.front(),
                    "initial preparation skipped the first docID");
            CheckReference(cursor, f, 0);
        }
        Require(h.input->reads.size() == reads,
                "initial seek reread prepared groups");
    }
    {
        auto initial = OpenBatch(h, std::array{second, f.term}, memory);
        bool allocated = false;
        try {
            PostingReads::PrepareInitialSeekBatch(
                initial, 1, *std::pmr::null_memory_resource());
        } catch (const std::bad_alloc&) {
            allocated = true;
        }
        Require(!allocated, "warm lead constructed initial batch scratch");
        Require(ReadSeek(*h.storage, initial[1], 0) == docs.front(),
                "warm initial lead differs");
    }
    {
        auto bad = f.term;
        bad.min_docid = docs[8192];
        auto initial = OpenBatch(h, std::array{bad, second}, memory);
        PostingReads::PrepareInitialSeekBatch(initial, 0, memory);
        Fails([&] { ReadSeek(*h.storage, initial[0], 0); },
              milvus::DataFormatBroken);
    }
}

// Hold two disjoint source reads without occupying the sole I/O executor thread.
struct DeferredPostingReads final : Input {
    using Input::Input;
    std::array<std::promise<void>, 2> issued;
    std::array<folly::Promise<folly::Unit>, 2> release;
    bool defer = true, fail = false;

    folly::SemiFuture<size_t>
    ReadAtAsync(void* dst, size_t offset, size_t size) override {
        if (!defer ||
            (offset != 9 + kSliceBytes && offset != 9 + 3 * kSliceBytes))
            return folly::makeSemiFutureWith(
                [=, this] { return Input::ReadAt(dst, offset, size); });
        const size_t i = offset == 9 + kSliceBytes ? 0 : 1;
        Require(size == std::min(kSliceBytes, Size() - offset),
                "posting batch exceeded its slice");
        auto ready =
            release[i].getSemiFuture().deferValue([=, this](folly::Unit) {
                if (fail && i == 0)
                    throw milvus::SegcoreError(milvus::FileReadFailed,
                                               "injected posting read");
                return Input::ReadAt(dst, offset, size);
            });
        issued[i].set_value();
        return ready;
    }
};
enum class PostingBatchStage { Headers, Initial, Groups };

// A real encoded list at each location exercises range planning through decoding.
void
ColdPostingBatch(CacheBacking backing,
                 PostingBatchStage stage,
                 uint64_t budget,
                 uint64_t tail_bytes,
                 bool combined,
                 bool fail = false,
                 bool cancel = false) {
    std::vector<uint32_t> docs(16385);
    for (size_t i = 0; i < docs.size(); ++i) docs[i] = i * 1025;
    const Fixture f(docs, true);
    const auto list = std::span(f.bytes).subspan(f.term.posting.offset,
                                                 f.term.posting.length);
    const auto header = PostingListHeaderSize(f.term.document_frequency, true);
    const auto before = stage == PostingBatchStage::Headers ? 0 : header;
    auto first = f.term, second = f.term;
    first.posting.offset = kSliceBytes - before;
    second.posting.offset = 3 * kSliceBytes - before;
    Require(list.size() - before <= tail_bytes,
            "posting fixture exceeds tail slice");
    std::vector<uint8_t> bytes(3 * kSliceBytes + tail_bytes, 0);
    for (const auto& term : {first, second})
        std::copy(
            list.begin(), list.end(), bytes.begin() + term.posting.offset);

    auto input = std::make_shared<DeferredPostingReads>(bytes);
    input->fail = fail;
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    std::vector<CachedEntry> entries(2, {{input, 9, 0, 0}, true});
    entries.push_back(
        {{input, 9, bytes.size(), ~folly::crc32c(bytes.data(), bytes.size())},
         true});
    CachedStorage storage(std::move(entries),
                          backing,
                          backing == CacheBacking::LocalFile ? "/tmp" : "",
                          kSliceBytes,
                          pool);
    QueryMemoryResource memory(kSliceBytes);
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());

    const auto execute = [&](milvus::OpContext* ctx) {
        // Reverse physical order and repeat a term to exercise overlap accounting.
        const std::array terms{second, first, second};
        prepare_calls = 0;
        auto cursors = PostingReads::OpenBatch(
            storage, bytes.size(), terms, budget, ctx, memory);
        const auto rank = stage == PostingBatchStage::Groups ? 8192u : 0u;
        if (stage == PostingBatchStage::Headers) {
            Require(prepare_calls <= (combined ? 1u : 2u),
                    "posting headers split a fitting tail batch");
        } else {
            prepare_calls = 0;
            const auto through =
                stage == PostingBatchStage::Initial
                    ? PostingReads::PrepareInitialSeekBatch(cursors, 0, memory)
                    : PostingReads::PrepareSeekBatch(
                          cursors, 0, docs[rank], memory);
            Require((stage == PostingBatchStage::Initial && !through) ||
                        (through && *through == docs[rank + 8191]),
                    "posting batch coverage differs");
            Require(prepare_calls <= (combined ? 1u : 2u),
                    "posting groups split a fitting tail batch");
        }

        const auto reads = input->reads.size();
        for (auto& cursor : cursors) {
            Require(!cursor.Ordinal(), "posting batch advanced a cursor");
            Require(ReadSeek(storage, cursor, docs[rank], budget, ctx) ==
                        docs[rank],
                    "posting batch docID differs");
            CheckReference(cursor, f, rank);
        }
        Require(input->reads.size() == reads,
                "posting decoder reread prepared bytes");

        storage.Evict();
        auto moved = std::move(cursors.back());
        cursors.pop_back();
        Require(ReadNext(storage, moved, budget, ctx) == docs[rank + 1],
                "posting batch lost moved cursor");
        CheckReference(moved, f, rank + 1);
    };

    auto query = std::async(std::launch::async, [&] {
        if (fail)
            Fails([&] { execute(&context); }, milvus::FileReadFailed);
        else if (cancel)
            Fails([&] { execute(&context); }, milvus::FollyCancel);
        else
            execute(&context);
    });

    const auto timeout = std::chrono::seconds(2);
    auto a = input->issued[0].get_future(), b = input->issued[1].get_future();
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
    input->release[0].setValue();
    const bool drained = query.wait_for(std::chrono::milliseconds(25)) ==
                         std::future_status::timeout;
    input->release[1].setValue();
    query.wait();

    Require(issued && planned,
            "posting reads did not follow the expected batch budget");
    Require(available && drained,
            "posting batch blocked its executor or failed to drain reads");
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
                "posting batch changed source reads or bytes");
    }

    Require(memory.Used() == 0, "posting batch leaked scratch");

    input->defer = false;
    input->fail = false;
    execute(nullptr);
    const auto reads = input->reads.size();
    execute(nullptr);
    Require(memory.Used() == 0 && input->reads.size() == reads,
            "warm posting retry read source or leaked scratch");
    std::cout << "POSTING_BATCH backing=" << static_cast<int>(backing)
              << " stage=" << static_cast<int>(stage) << " budget=" << budget
              << " tail=" << tail_bytes << " combined=" << combined
              << " fail=" << fail << " cancel=" << cancel << '\n';
}

void
Scans(CacheBacking backing, bool async) {
    for (bool positioned : {false, true})
        for (size_t n : {1, 2, 255, 256, 257, 8191, 8192, 8193, 17001}) {
            std::vector<uint32_t> docs(n);
            for (size_t i = 0; i < n; ++i) docs[i] = i * 11;
            docs.back() = UINT32_MAX;
            const Fixture f(docs, positioned);
            Harness h(f.bytes, backing, async);

            auto cursor = Cursor(h, f);
            CheckReference(cursor, f, std::nullopt);
            Require(!cursor.CurrentBlockLastDocument(),
                    "unpositioned cursor exposes a block");
            for (size_t i = 0; i < n; ++i) {
                Require(ReadNext(*h.storage, cursor) == docs[i],
                        "scan differs");
                CheckReference(cursor, f, i);
                Require(cursor.CurrentBlockLastDocument() ==
                            docs[std::min(n, (i / 256 + 1) * 256) - 1],
                        "position-group maximum differs");
            }
            Require(!ReadNext(*h.storage, cursor) &&
                        !ReadSeek(*h.storage, cursor, 0),
                    "EOF rewound");
            CheckReference(cursor, f, std::nullopt);
            Require(!cursor.CurrentBlockLastDocument(),
                    "exhausted cursor exposes a block");

            auto seek = Cursor(h, f);
            std::mt19937 random(n);
            size_t rank = 0;
            bool current = false;
            for (size_t i = 0; i < n + 10; ++i) {
                std::optional<uint32_t> actual;
                if (random() % 3 == 0) {
                    if (current && rank < n)
                        ++rank;
                    actual = ReadNext(*h.storage, seek);
                } else {
                    uint32_t target =
                        random() % 2 ? (current && rank < n ? docs[rank] : 0)
                                     : random();
                    rank = std::lower_bound(
                               docs.begin() + rank, docs.end(), target) -
                           docs.begin();
                    actual = ReadSeek(*h.storage, seek, target);
                }
                current = true;
                Require(actual == (rank == n ? std::nullopt
                                             : std::optional(docs[rank])),
                        "mixed seek differs");
                CheckReference(
                    seek,
                    f,
                    rank == n ? std::nullopt : std::optional<uint64_t>(rank));
            }

            auto movable = Cursor(h, f);
            Require(ReadNext(*h.storage, movable) == docs[0],
                    "first value missing");
            auto moved = std::move(movable);
            h.storage->Evict();
            Require(ReadSeek(*h.storage, moved, UINT32_MAX) == UINT32_MAX,
                    "move lost active data");
            CheckReference(moved, f, n - 1);
            Require(!ReadNext(*h.storage, moved), "move EOF differs");

            std::array<std::future<void>, 3> tasks;
            for (auto& task : tasks)
                task = std::async(std::launch::async, [&] {
                    auto c = Cursor(h, f);
                    Require(ReadSeek(*h.storage, c, UINT32_MAX) == UINT32_MAX,
                            "concurrent seek differs");
                    CheckReference(c, f, n - 1);
                });
            for (auto& task : tasks) task.get();
            if (n == 1)
                Require(h.input->reads.empty(),
                        "inline document did source I/O");

            if (n == 8192) {
                auto no_alloc = Cursor(h, f);
                Require(ReadNext(*h.storage, no_alloc) == docs[0],
                        "first value missing");
                reject_allocation = true;
                for (size_t i = 1; i < n; ++i) {
                    Require(ReadNext(*h.storage, no_alloc) == docs[i],
                            "group scan differs");
                    CheckReference(no_alloc, f, i);
                }
                reject_allocation = false;
            }
        }
}

void
Selective(CacheBacking backing,
          bool async,
          const std::vector<uint32_t>& docs,
          const Fixture& f) {
    Harness h(f.bytes, backing, async);
    {
        auto cursor = Cursor(h, f);
        Require(ReadSeek(*h.storage, cursor, docs.back()) == docs.back(),
                "cold seek differs");
        CheckReference(cursor, f, docs.size() - 1);
        uint64_t bytes = 0;
        for (auto read : h.input->reads) {
            bytes += read.length;
            Require(read.offset == 0 || read.offset >= 3 * kSliceBytes,
                    "cold seek read skipped middle slice");
        }
        Require(bytes < 3 * kSliceBytes && bytes < f.bytes.size(),
                "cold seek read whole posting");
    }

    h.storage->Evict();
    {
        auto cursor = Cursor(h, f);
        const auto reads = h.input->reads.size();
        Require(!ReadSeek(*h.storage, cursor, UINT32_MAX) &&
                    !ReadNext(*h.storage, cursor) &&
                    h.input->reads.size() == reads,
                "beyond max loaded payload");
        CheckReference(cursor, f, std::nullopt);
    }

    h.storage->Evict();
    auto cursor = Cursor(h, f);
    Require(ReadNext(*h.storage, cursor) == docs[0], "first document differs");
    Require(ReadSeek(*h.storage, cursor, docs[1500000]) == docs[1500000] &&
                ReadSeek(*h.storage, cursor, docs.back()) == docs.back(),
            "group seek differs");
    Require(h.storage->Evict(), "old data stayed pinned");
    const auto reads = h.input->reads.size();
    auto another = Cursor(h, f);
    Require(ReadSeek(*h.storage, another, docs[1500000]) == docs[1500000] &&
                h.input->reads.size() > reads,
            "old group not reloaded");
    Require(ReadSeek(*h.storage, cursor, 0) == docs.back(),
            "active cursor invalidated");
}

void
Failures(CacheBacking backing, bool async, const Fixture& large) {
    const std::array<uint32_t, 3> docs{3, 7, 9};
    const Fixture f(docs, true);
    for (int failure = 0; failure < 3; ++failure)
        for (bool body : {false, true}) {
            const auto& fixture = body ? large : f;
            Harness h(fixture.bytes, backing, async);
            folly::CancellationSource cancel;
            milvus::OpContext ctx(cancel.getToken());
            h.input->on_read = [&](size_t offset) {
                if (body && offset < kSliceBytes)
                    return;
                if (failure == 0)
                    throw milvus::SegcoreError(milvus::InsufficientResource,
                                               "injected posting failure");
                if (failure == 1)
                    cancel.requestCancellation();
                if (failure == 2)
                    h.input->max_read = 0;
            };

            Fails(
                [&] {
                    auto c = Cursor(h, fixture, 2 * kSliceBytes, &ctx);
                    ReadSeek(*h.storage,
                             c,
                             fixture.term.max_docid,
                             2 * kSliceBytes,
                             &ctx);
                },
                failure == 0   ? milvus::InsufficientResource
                : failure == 1 ? milvus::FollyCancel
                               : milvus::FileReadFailed);

            h.input->on_read = {};
            h.input->max_read = SIZE_MAX;
            auto retry = Cursor(h, fixture);
            Require(ReadSeek(*h.storage, retry, fixture.term.max_docid) ==
                        fixture.term.max_docid,
                    "retry failed");
        }

    Harness h(f.bytes, backing, async);

    folly::CancellationSource cancel;
    cancel.requestCancellation();
    milvus::OpContext ctx(cancel.getToken());
    Fails([&] { Cursor(h, f, 2 * kSliceBytes, &ctx); }, milvus::FollyCancel);
    Require(h.input->reads.empty(), "pre-cancel did I/O");

    h.input->max_read = 3;
    auto cursor = Cursor(h, f);
    for (auto doc : docs)
        Require(ReadNext(*h.storage, cursor) == doc, "short read differs");

    for (bool seek : {false, true}) {
        folly::CancellationSource active;
        milvus::OpContext active_ctx(active.getToken());
        auto c = Cursor(h, f, 2 * kSliceBytes, &active_ctx);
        Require(ReadNext(*h.storage, c, 2 * kSliceBytes, &active_ctx) == 3,
                "initial document differs");
        active.requestCancellation();
        Fails(
            [&] {
                if (seek)
                    ReadSeek(*h.storage, c, 7, 2 * kSliceBytes, &active_ctx);
                else
                    ReadNext(*h.storage, c, 2 * kSliceBytes, &active_ctx);
            },
            milvus::FollyCancel);
    }

    Fails([&] { Cursor(h, f, kSliceBytes - 1); }, milvus::UnexpectedError);
    Harness crc(f.bytes, backing, async, true);
    Fails([&] { Cursor(crc, f); }, milvus::DataFormatBroken);

    for (int bad = 0; bad < 8; ++bad) {
        auto changed = f;
        if (bad == 0)
            changed.term.document_frequency = 0;
        if (bad == 1)
            changed.term.posting.offset = UINT64_MAX;
        if (bad == 2)
            changed.term.positions->length = 1;
        if (bad == 3)
            changed.term.min_docid = 4;
        if (bad == 4)
            changed.bytes[changed.term.posting.offset] = 0xff;
        if (bad == 5)
            changed.bytes[changed.term.posting.offset + 4 + 14] = 0xff;
        if (bad == 6)
            changed.bytes[changed.term.posting.offset + 4 + 6] = 0;
        if (bad == 7)
            changed.term.min_docid = 2;
        Harness broken(changed.bytes, backing, async);
        Fails(
            [&] {
                auto c = Cursor(broken, changed);
                ReadNext(*broken.storage, c);
            },
            milvus::DataFormatBroken);
    }

    auto crossed = f;
    const auto shift = kSliceBytes - 17 - 2;
    crossed.bytes.insert(crossed.bytes.begin(), shift, 0xa5);
    crossed.term.posting.offset += shift;
    Harness boundary(crossed.bytes, backing, async);
    Fails([&] { Cursor(boundary, crossed, kSliceBytes); },
          milvus::InsufficientResource);
    Require(boundary.input->reads.empty(), "over-budget header read source");
    auto valid = Cursor(boundary, crossed);
    Require(ReadNext(*boundary.storage, valid) == 3,
            "cross-slice header failed");

    // A cold seek does not validate skipped bodies, but visiting that group must fail.
    auto damaged = large;
    const PostingListLayout layout{
        std::span(large.bytes)
            .subspan(
                large.term.posting.offset,
                PostingListHeaderSize(large.term.document_frequency, true)),
        large.term.posting.length,
        large.term.document_frequency,
        large.term.max_docid,
        large.term.positions->length};
    const auto middle = layout.Group(180);
    damaged.bytes[damaged.term.posting.offset + middle.offset + 14] = 0xff;
    Harness skipped(damaged.bytes, backing, async);
    auto last = Cursor(skipped, damaged);
    Require(ReadSeek(*skipped.storage, last, damaged.term.max_docid) ==
                damaged.term.max_docid,
            "seek decoded unrelated corrupt body");
    Fails(
        [&] {
            auto c = Cursor(skipped, damaged);
            ReadSeek(*skipped.storage,
                     c,
                     static_cast<uint32_t>(middle.previous_docid + 1));
        },
        milvus::DataFormatBroken);
}
}  // namespace

TEST(AvocetCachedPostingCursor, Contracts) {
    try {
        const auto page_bytes = sysconf(_SC_PAGESIZE);
        Require(page_bytes > 0, "cannot determine backing page size");
        milvus::cachinglayer::Manager::ConfigureTieredStorage(
            {},
            {kCapacity, kCapacity, kCapacity, kCapacity, kCapacity, kCapacity},
            false,
            true,
            {0, false, 1000},
            std::chrono::milliseconds(0));
        for (auto backing : {CacheBacking::Memory, CacheBacking::LocalFile})
            for (auto stage : {PostingBatchStage::Headers,
                               PostingBatchStage::Initial,
                               PostingBatchStage::Groups}) {
                for (const auto c : std::array{
                         std::tuple{3 * kSliceBytes / 2, kSliceBytes / 2, true},
                         std::tuple{
                             3 * kSliceBytes / 2 - 1, kSliceBytes / 2, false},
                         std::tuple{3 * kSliceBytes / 2 + 1,
                                    kSliceBytes / 2 + 1,
                                    false},
                         std::tuple{3 * kSliceBytes / 2 +
                                        static_cast<uint64_t>(page_bytes),
                                    kSliceBytes / 2 + 1,
                                    true},
                         std::tuple{2 * kSliceBytes, kSliceBytes, true}}) {
                    ColdPostingBatch(backing,
                                     stage,
                                     std::get<0>(c),
                                     std::get<1>(c),
                                     std::get<2>(c));
                    NoLeaks();
                }
                for (bool cancel : {false, true}) {
                    ColdPostingBatch(backing,
                                     stage,
                                     3 * kSliceBytes / 2,
                                     kSliceBytes / 2,
                                     true,
                                     !cancel,
                                     cancel);
                    NoLeaks();
                }
            }

        std::vector<uint32_t> docs(3000000);
        for (size_t i = 0; i < docs.size(); ++i) docs[i] = i * 1025;
        const Fixture large(docs, true);
        Require(large.bytes.size() > 4 * kSliceBytes,
                "fixture must span five slices");
        for (auto backing : {CacheBacking::Memory, CacheBacking::LocalFile})
            for (bool async : {false, true}) {
                ReuseHeaderWindow(backing, async);
                NoLeaks();
                BatchOwnership(backing, async);
                NoLeaks();
                SingleGroupOpening(backing, async);
                NoLeaks();
                BatchGroups(backing, async, large, docs);
                NoLeaks();
                ExplicitAdvance(backing, async, large, docs);
                NoLeaks();
                Scans(backing, async);
                NoLeaks();
                Selective(backing, async, docs, large);
                NoLeaks();
                Failures(backing, async, large);
                NoLeaks();
            }
    } catch (...) {
        reject_allocation = false;
        throw;
    }
}
