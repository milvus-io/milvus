// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "query/cached_postings.h"
#include "posting/posting_list.h"
#include "query/match_counter.h"
#include "base/query_memory.h"
#include "common/OpContext.h"
#include "folly/ScopeGuard.h"
#include <atomic>
#include <functional>
#include "storage/query_batch.h"
#include "cachinglayer/Manager.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/hash/Checksum.h"
#include <iostream>
#include <mutex>

namespace {
using namespace avocet::detail;
std::vector<std::vector<ByteRange>> batches;
}  // namespace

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
    batches.emplace_back(ranges.begin(), ranges.end());
    return RealPrepare(storage, ranges, budget, context);
}

namespace {
using namespace avocet;
constexpr int64_t kCapacity = 64 * kSliceBytes;

void
Require(bool value, const char* why) {
    if (!value)
        throw std::runtime_error(why);
}

struct Input : milvus::MemoryInputStream {
    explicit Input(const std::vector<uint8_t>& bytes)
        : MemoryInputStream(bytes.data(), bytes.size()) {
    }

    std::mutex mutex;
    std::vector<Region> reads;
    std::function<void(size_t)> on_read;
    std::atomic<size_t> active{0};

    size_t
    ReadAt(void* dst, size_t offset, size_t count) override {
        ++active;
        const auto done = folly::makeGuard([&] { --active; });
        {
            std::lock_guard lock(mutex);
            reads.push_back({offset, count});
        }

        if (on_read)
            on_read(offset);
        return MemoryInputStream::ReadAt(dst, offset, count);
    }
};

struct Fixture {
    std::vector<uint32_t> documents;
    std::vector<uint8_t> bytes;
    std::vector<ByteTermDescriptor> terms;

    explicit Fixture(bool positioned) {
        // One large gap per block keeps the encoded list large without a huge bitmap.
        documents.reserve(2752512);
        uint32_t doc = 0;
        for (size_t i = 0; i < 2752512; ++i) {
            doc += i % 256 == 0 ? 8192 : 1;
            documents.push_back(doc);
        }

        const std::vector<uint64_t> lengths(documents.size() / 256, 1);
        const auto encoded = EncodePostingList(
            documents,
            positioned ? std::optional<std::span<const uint64_t>>(lengths)
                       : std::nullopt);
        Require(encoded.size() > 4 * kSliceBytes &&
                    encoded.size() < 5 * kSliceBytes,
                "fixture must span five slices");

        for (size_t offset : {size_t{0}, size_t{8 * kSliceBytes}}) {
            bytes.resize(offset);
            ByteTermDescriptor term{};
            term.document_frequency = documents.size();
            term.min_docid = documents.front();
            term.max_docid = documents.back();

            auto encoded_term = encoded;
            if (offset) {
                auto shifted = documents;
                for (auto& value : shifted) ++value;
                encoded_term = EncodePostingList(
                    shifted,
                    positioned
                        ? std::optional<std::span<const uint64_t>>(lengths)
                        : std::nullopt);
                ++term.min_docid;
                ++term.max_docid;
            }

            term.posting = {offset, encoded_term.size()};
            if (positioned)
                term.positions = Region{0, lengths.size()};
            terms.push_back(term);
            bytes.insert(bytes.end(), encoded_term.begin(), encoded_term.end());
        }
    }
};

struct Harness {
    std::shared_ptr<Input> input;
    uint32_t crc;
    std::unique_ptr<CachedStorage> storage;

    Harness(const std::vector<uint8_t>& bytes, CacheBacking backing, bool async)
        : input(std::make_shared<Input>(bytes)),
          crc(~folly::crc32c(bytes.data(), bytes.size())) {
        std::vector<CachedEntry> entries(2, {{input, 0, 0, 0}, true});
        entries.push_back({{input, 0, bytes.size(), crc}, true});
        storage = std::make_unique<CachedStorage>(
            std::move(entries),
            backing,
            backing == CacheBacking::LocalFile ? "/tmp" : "",
            kSliceBytes,
            async ? std::make_shared<folly::CPUThreadPoolExecutor>(2)
                  : nullptr);
    }
};

std::vector<uint64_t>
Expected(const Fixture& f, bool both = true) {
    std::vector<uint64_t> result((size_t(f.documents.back()) + 65) / 64);
    for (const auto doc : f.documents) {
        result[doc / 64] |= uint64_t{1} << (doc % 64);
        if (both)
            result[(doc + 1) / 64] |= uint64_t{1} << ((doc + 1) % 64);
    }
    return result;
}

template <class F>
void
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code, "failure category changed");
        return;
    }
    throw std::runtime_error("expected failure");
}

void
BatchBodies(const Fixture& f, CacheBacking backing, bool async) {
    Harness h(f.bytes, backing, async);
    CachedPostings reader(*h.storage, f.bytes.size(), h.crc, 4 * kSliceBytes);
    std::vector<PostingReference> terms;
    for (const auto& term : f.terms) terms.emplace_back(term);
    std::pmr::vector<ByteRange> ranges;
    std::vector<uint64_t> bitmap((size_t(f.documents.back()) + 65) / 64);
    const auto expected = Expected(f);

    batches.clear();
    reader.Union(terms, bitmap, ranges, nullptr);
    Require(bitmap == expected, "union differs from document oracle");
    std::cout << "body batching: prepares=" << batches.size()
              << ", source reads=" << h.input->reads.size() << '\n';
    Require(batches.size() == 4,
            "large posting tails were not batched with the next term");
    Require(batches[2].size() == 2 && batches[2][0].offset < 8 * kSliceBytes &&
                batches[2][1].offset > 8 * kSliceBytes,
            "body batch does not contain both posting tails and the next term");

    // Repeating the same union must reuse cached slices without touching the source.
    const auto reads = h.input->reads.size();
    std::fill(bitmap.begin(), bitmap.end(), 0);
    reader.Union(terms, bitmap, ranges, nullptr);
    Require(bitmap == expected && h.input->reads.size() == reads,
            "warm union reloaded source data");

    std::reverse(terms.begin(), terms.end());
    CachedPostings smaller(*h.storage, f.bytes.size(), h.crc, 2 * kSliceBytes);
    std::fill(bitmap.begin(), bitmap.end(), 0);
    smaller.Union(terms, bitmap, ranges, nullptr);
    Require(bitmap == expected,
            "smaller budget or reordered references changed results");

    for (bool shared : {false, true}) {
        for (uint32_t threshold : {3u, 4u}) {
            std::vector<WeightedPostingReference> weighted{
                {f.terms[shared ? 0 : 1], 1}, {f.terms[0], 2}};
            MatchCounter counts(
                size_t(f.documents.back()) + 2, threshold, nullptr);
            std::fill(bitmap.begin(), bitmap.end(), 0);

            reader.Match(weighted, bitmap, counts, ranges, nullptr);

            auto matches = Expected(f, false);
            if (!shared)
                for (size_t i = 0; i < f.documents.size(); i += 256)
                    matches[f.documents[i] / 64] &=
                        ~(uint64_t{1} << (f.documents[i] % 64));

            Require(threshold == 3 ? bitmap == matches
                                   : std::all_of(bitmap.begin(),
                                                 bitmap.end(),
                                                 [](auto x) { return x == 0; }),
                    "weighted/overlapping references changed match counts");
        }
    }
}

void
Failures(const Fixture& f, CacheBacking backing, bool async) {
    std::vector<PostingReference> terms;
    for (const auto& term : f.terms) terms.emplace_back(term);
    std::vector<uint64_t> bitmap = Expected(f);
    const auto expected = bitmap;
    std::pmr::vector<ByteRange> ranges;

    for (bool cancel : {false, true}) {
        Harness h(f.bytes, backing, async);
        CachedPostings reader(
            *h.storage, f.bytes.size(), h.crc, 4 * kSliceBytes);
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        h.input->on_read = [&](size_t offset) {
            if (offset == 4 * kSliceBytes) {
                if (cancel)
                    source.requestCancellation();
                else
                    throw milvus::SegcoreError(milvus::FileReadFailed,
                                               "injected body read failure");
            }
        };

        Fails([&] { reader.Union(terms, bitmap, ranges, &context); },
              cancel ? milvus::FollyCancel : milvus::FileReadFailed);
        Require(h.input->active == 0,
                "source reads survived failed preparation");

        // Remove the injected failure and check that no active read or cache state blocks retry.
        h.input->on_read = {};
        std::fill(bitmap.begin(), bitmap.end(), 0);
        reader.Union(terms, bitmap, ranges, nullptr);
        Require(bitmap == expected, "failed batch prevented retry");
    }

    Harness h(f.bytes, backing, async);
    CachedPostings reader(*h.storage, f.bytes.size(), h.crc, 4 * kSliceBytes);
    folly::CancellationSource cancelled;
    cancelled.requestCancellation();
    milvus::OpContext context(cancelled.getToken());
    Fails([&] { reader.Union(terms, bitmap, ranges, &context); },
          milvus::FollyCancel);
    Require(h.input->reads.empty(), "pre-cancelled query read source");

    ++terms.front().min_docid;
    Fails([&] { reader.Union(terms, bitmap, ranges, nullptr); },
          milvus::DataFormatBroken);
    --terms.front().min_docid;

    QueryMemoryResource memory(terms.size() * sizeof(ByteRange));
    {
        std::pmr::vector<ByteRange> limited(&memory);
        Fails([&] { reader.Union(terms, bitmap, limited, nullptr); },
              milvus::InsufficientResource);
    }
    Require(memory.Used() == 0, "body planning leaked query scratch");

    // A whole-entry checksum must include every body batch, in byte order.
    const std::vector<uint8_t> whole(
        f.bytes.begin(), f.bytes.begin() + f.terms.front().posting.length);
    Harness one(whole, backing, async);
    CachedPostings bad_crc(
        *one.storage, whole.size(), one.crc ^ 1, 4 * kSliceBytes);
    std::vector<PostingReference> first{PostingReference(f.terms.front())};
    Fails([&] { bad_crc.Union(first, bitmap, ranges, nullptr); },
          milvus::DataFormatBroken);

    CachedPostings good_crc(
        *one.storage, whole.size(), one.crc, 4 * kSliceBytes);
    std::fill(bitmap.begin(), bitmap.end(), 0);
    good_crc.Union(first, bitmap, ranges, nullptr);
    Require(bitmap == Expected(f, false), "whole-entry checksum retry failed");

    auto damaged = whole;
    const auto& term = f.terms.front();
    const PostingListLayout layout{
        std::span(whole).first(PostingListHeaderSize(
            term.document_frequency, term.positions.has_value())),
        whole.size(),
        term.document_frequency,
        term.max_docid,
        term.positions ? std::optional(term.positions->length) : std::nullopt};
    damaged[layout.Group(layout.GroupCount() - 1).offset +
            (term.positions ? 14 : 6)] = 0xff;
    Harness corrupt(damaged, backing, async);
    CachedPostings broken(
        *corrupt.storage, damaged.size(), corrupt.crc, 4 * kSliceBytes);
    Fails([&] { broken.Union(first, bitmap, ranges, nullptr); },
          milvus::DataFormatBroken);
}

void
MixedSmall(const Fixture& f) {
    auto bytes = f.bytes;
    const std::array<uint32_t, 2> docs{0, 42};
    const auto encoded = EncodePostingList(docs);
    std::copy(encoded.begin(), encoded.end(), bytes.begin() + 6 * kSliceBytes);

    ByteTermDescriptor small{};
    small.document_frequency = 2;
    small.min_docid = 0;
    small.max_docid = 42;
    small.posting = {6 * kSliceBytes, encoded.size()};
    std::vector<PostingReference> terms{PostingReference(f.terms[1]),
                                        PostingReference(small),
                                        PostingReference(f.terms[0])};

    Harness h(bytes, CacheBacking::Memory, false);
    CachedPostings reader(*h.storage, bytes.size(), h.crc, 4 * kSliceBytes);
    auto expected = Expected(f);
    expected[0] |= uint64_t{1} | (uint64_t{1} << 42);
    std::vector<uint64_t> bitmap(expected.size());
    std::pmr::vector<ByteRange> ranges;

    reader.Union(terms, bitmap, ranges, nullptr);
    Require(bitmap == expected,
            "mixed full/header-only references changed union");

    // Many full small lists must not reserve large-list state for every reference.
    terms.resize(4096, PostingReference(small));
    QueryMemoryResource memory(terms.size() * sizeof(ByteRange) + 16 * 1024);
    std::pmr::vector<ByteRange> bounded(&memory);
    std::fill(bitmap.begin(), bitmap.end(), 0);
    reader.Union(terms, bitmap, bounded, nullptr);
    Require(bitmap == expected, "bounded mixed-list query changed union");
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
}  // namespace

TEST(AvocetCachedPostings, Contracts) {
    milvus::cachinglayer::Manager::ConfigureTieredStorage(
        {},
        {kCapacity, kCapacity, kCapacity, kCapacity, kCapacity, kCapacity},
        false,
        true,
        {0, false, 1000},
        std::chrono::milliseconds(0));

    for (bool positioned : {false, true}) {
        const Fixture fixture(positioned);
        MixedSmall(fixture);
        NoLeaks();
        for (auto backing :
             {avocet::CacheBacking::Memory, avocet::CacheBacking::LocalFile})
            for (bool async : {false, true}) {
                BatchBodies(fixture, backing, async);
                NoLeaks();
                Failures(fixture, backing, async);
                NoLeaks();
            }
    }
}
