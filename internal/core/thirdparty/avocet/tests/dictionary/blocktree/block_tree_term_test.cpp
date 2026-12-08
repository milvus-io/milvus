// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/blocktree/block_tree_dictionary.h"
#include "support/posting_driver.h"
#include "position/cached_positions.h"
#include "support/position_driver.h"
#include "position/document_positions.h"
#include "storage/query_batch.h"
#include "cachinglayer/Manager.h"
#include "common/OpContext.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "folly/hash/Checksum.h"
#include <array>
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
using namespace avocet;
using namespace avocet::detail;
using avocet::test::OpenPositionCursor;
using avocet::test::ReadNext;
using avocet::test::ReadSeek;
using Bytes = std::vector<uint8_t>;
using Docs = std::vector<uint32_t>;
constexpr int64_t kCapacity = 64 * kSliceBytes;
constexpr std::string_view kTerm = "term";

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
                "wrong BlockTree resolution error category");
        return;
    }
    throw std::runtime_error("expected BlockTree resolution failure");
}

void
Write(std::span<uint8_t> bytes, size_t offset, uint64_t value, size_t width) {
    Require(offset <= bytes.size() && width <= bytes.size() - offset,
            "invalid fixture write");
    for (size_t i = 0; i < width; ++i) {
        bytes[offset + i] = static_cast<uint8_t>(value);
        value >>= 8;
    }
}

struct Fixture {
    Docs documents;
    std::vector<Docs> rows;
    Bytes postings = Bytes(17, 0xa5), positions;
    DictionaryTermMetadata metadata{};
    uint64_t posting_length = 0, position_length = 0;

    Fixture(Docs docs,
            bool positioned,
            size_t first_positions = 3,
            size_t position_start = 19)
        : documents(std::move(docs)), positions(position_start, 0xb5) {
        metadata = {
            documents.size(),
            postings.size(),
            documents.size() == 1 ? std::optional(documents[0]) : std::nullopt,
            positioned ? std::optional<uint64_t>(positions.size())
                       : std::nullopt};

        std::vector<uint64_t> lengths;
        if (positioned) {
            rows.resize(documents.size());
            for (size_t i = 0; i < rows.size(); ++i)
                rows[i] = {static_cast<uint32_t>(i), static_cast<uint32_t>(i)};
            rows[0].resize(first_positions);
            for (size_t i = 0; i < first_positions; ++i)
                rows[0][i] = static_cast<uint32_t>(i / 2);
            for (size_t start = 0; start < rows.size(); start += 256) {
                const auto count = std::min(size_t{256}, rows.size() - start);
                std::array<std::span<const uint32_t>, 256> input;
                for (size_t i = 0; i < count; ++i) input[i] = rows[start + i];
                const auto group =
                    EncodeDocumentPositionGroup(std::span(input).first(count));
                lengths.push_back(group.size());
                positions.insert(positions.end(), group.begin(), group.end());
            }
            position_length = positions.size() - position_start;
        }

        if (documents.size() > 1) {
            const auto list = EncodePostingList(
                documents,
                positioned ? std::optional(std::span<const uint64_t>(lengths))
                           : std::nullopt);
            posting_length = list.size();
            postings.insert(postings.end(), list.begin(), list.end());
        }
        postings.insert(postings.end(), 7, 0xcf);
        positions.insert(positions.end(), 9, 0xdf);
    }

    uint64_t
    DocumentCount() const {
        return uint64_t{documents.back()} + 1;
    }

    std::optional<std::span<const uint8_t>>
    Positions() const {
        return metadata.position_file_pointer
                   ? std::optional(std::span<const uint8_t>(positions))
                   : std::nullopt;
    }

    ByteTermDescriptor
    Resolve() const {
        return ResolveBlockTreeTerm(
            kTerm, metadata, DocumentCount(), postings, Positions());
    }
};

void
CheckDescriptor(const Fixture& f,
                const ByteTermDescriptor& term,
                std::string_view key) {
    Require(term.key == key && term.key.data() == key.data() &&
                term.document_frequency == f.documents.size() &&
                term.min_docid == f.documents.front() &&
                term.max_docid == f.documents.back(),
            "resolved documents differ");
    Require(
        term.posting.offset ==
                (f.documents.size() == 1 ? 0 : f.metadata.doc_file_pointer) &&
            term.posting.length == f.posting_length,
        "resolved posting region differs");
    Require(term.positions.has_value() ==
                f.metadata.position_file_pointer.has_value(),
            "resolved position mode differs");
    if (term.positions)
        Require(term.positions->offset == *f.metadata.position_file_pointer &&
                    term.positions->length == f.position_length,
                "resolved position region differs");
}

std::unique_ptr<CachedStorage>
Storage(std::span<const std::span<const uint8_t>> components,
        CacheBacking backing) {
    std::vector<CachedEntry> entries;
    entries.reserve(components.size());
    for (const auto bytes : components)
        entries.push_back({{std::make_shared<milvus::MemoryInputStream>(
                                bytes.data(), bytes.size()),
                            0,
                            bytes.size(),
                            ~folly::crc32c(bytes.data(), bytes.size())},
                           true});
    return std::make_unique<CachedStorage>(
        std::move(entries),
        backing,
        backing == CacheBacking::LocalFile ? "/tmp" : "");
}

void
CheckConsumers(const Fixture& f,
               CacheBacking backing,
               bool broken_position = false) {
    const DictionaryDomain domain{
        f.DocumentCount(),
        f.postings.size(),
        f.Positions() ? std::optional<uint64_t>(f.positions.size())
                      : std::nullopt};
    const std::array<DictionaryTerm, 1> input{{{"term", f.metadata}}};

    const auto tree = BuildBlockTree(input, domain);
    const std::array<std::span<const uint8_t>, 4> components{
        tree.bytes,
        tree.terms_index,
        f.postings,
        f.Positions().value_or(std::span<const uint8_t>{})};

    auto storage = Storage(components, backing);
    auto lease = storage->PrepareAll(kCapacity, nullptr);
    const BlockTreeDictionaryView dictionary(
        lease.Bytes({0, 0, components[0].size()}),
        tree.root_offset,
        lease.Bytes({1, 0, components[1].size()}),
        domain);

    const std::string key = "term";
    const auto found = dictionary.Find(key);
    Require(found.has_value(), "built BlockTree lost term");

    const auto posting_bytes = lease.Bytes({2, 0, components[2].size()});
    const auto position_bytes =
        f.Positions() ? std::optional(lease.Bytes({3, 0, components[3].size()}))
                      : std::nullopt;

    const auto before = allocations;
    const auto term = ResolveBlockTreeTerm(
        key, *found, f.DocumentCount(), posting_bytes, position_bytes);
    Require(allocations == before,
            "BlockTree term resolution allocated heap memory");

    CheckDescriptor(f, term, key);

    auto cursor = PostingReads::Open(
        *storage, f.postings.size(), term, 2 * kSliceBytes, nullptr);
    for (size_t ordinal = 0; ordinal < f.documents.size(); ++ordinal) {
        Require(ReadNext(*storage, cursor) == f.documents[ordinal] &&
                    cursor.Ordinal() == ordinal,
                "resolved posting cursor differs");
        const auto group = cursor.CurrentPositionGroup();
        Require(group.has_value() == term.positions.has_value(),
                "resolved position group mode differs");
        if (group) {
            auto positions = OpenPositionCursor(*storage,
                                                f.positions.size(),
                                                term,
                                                ordinal,
                                                *group,
                                                2 * kSliceBytes,
                                                nullptr);
            if (broken_position) {
                Fails([&] {
                    ReadNext(*storage, positions, 2 * kSliceBytes, nullptr);
                });
                return;
            }
            Require(positions.Count() == f.rows[ordinal].size(),
                    "resolved position count differs");
            for (const auto value : f.rows[ordinal])
                Require(
                    ReadNext(*storage, positions, 2 * kSliceBytes, nullptr) ==
                        value,
                    "resolved position payload differs");
            Require(!ReadNext(*storage, positions, 2 * kSliceBytes, nullptr),
                    "resolved position cursor has extra values");
        }
    }

    Require(!ReadNext(*storage, cursor),
            "resolved posting cursor has extra documents");

    auto seek = PostingReads::Open(
        *storage, f.postings.size(), term, 2 * kSliceBytes, nullptr);
    Require(
        ReadSeek(*storage, seek, f.documents.back()) == f.documents.back() &&
            seek.Ordinal() == f.documents.size() - 1 &&
            !ReadNext(*storage, seek),
        "resolved posting seek differs");
}

void
NoLeaks() {
    auto& manager = milvus::cachinglayer::Manager::GetInstance();
    const milvus::cachinglayer::ResourceUsage all{kCapacity, kCapacity};
    Require(manager.ReserveLoadingResourceWithTimeout(
                all, std::chrono::milliseconds(0)),
            "resolved consumer leaked cache resources");
    manager.ReleaseLoadingResource(all);
}

void
FixturesAndConsumers() {
    const auto single = ResolveBlockTreeTerm("a", {1, 0, 77, {}}, 100, {});
    Require(single.key == "a" && single.document_frequency == 1 &&
                single.min_docid == 77 && single.max_docid == 77 &&
                !single.posting.offset && !single.posting.length &&
                !single.positions,
            "singleton descriptor fixture differs");
    for (const auto backing : {CacheBacking::Memory, CacheBacking::LocalFile}) {
        for (bool positioned : {false, true})
            for (size_t count : {1, 2, 255, 256, 257, 8191, 8192, 8193}) {
                Docs documents(count);
                for (size_t i = 0; i < count; ++i) documents[i] = 37 + i * 11;
                const Fixture f(std::move(documents), positioned);
                CheckConsumers(f, backing);
                NoLeaks();
            }

        for (size_t count : {1, 2, 255, 256, 257, 8192, 8193}) {
            const Fixture f({UINT32_MAX},
                            true,
                            count,
                            count == 8193 ? kSliceBytes - 10 : 19);
            CheckConsumers(f, backing);
            NoLeaks();
        }
    }
    std::mt19937_64 random(973125);
    for (size_t trial = 0; trial < 160; ++trial) {
        Docs docs(1 + random() % 400);
        uint32_t next = 32;
        for (auto& document : docs) {
            next += 1 + random() % 90;
            document = next;
        }

        const Fixture f(std::move(docs), trial % 2, 1 + random() % 30);
        const auto before = allocations;
        const auto resolved = f.Resolve();
        Require(allocations == before, "resolver allocated on generated input");
        CheckDescriptor(f, resolved, kTerm);
    }
}

void
Corruption() {
    const Fixture single({77}, true);
    auto bad = single.metadata;
    auto reject = [&](const DictionaryTermMetadata& meta) {
        Fails([&] {
            ResolveBlockTreeTerm(
                "", meta, 100, single.postings, single.Positions());
        });
    };

    bad.document_frequency = 0;
    reject(bad);

    bad = single.metadata;
    bad.document_frequency = 2;
    reject(bad);

    bad = single.metadata;
    bad.singleton_docid.reset();
    reject(bad);

    bad = single.metadata;
    bad.singleton_docid = 100;
    reject(bad);

    bad = single.metadata;
    bad.doc_file_pointer = UINT64_MAX;
    reject(bad);

    bad = single.metadata;
    bad.position_file_pointer = single.positions.size();
    reject(bad);

    bad = single.metadata;
    bad.position_file_pointer = UINT64_MAX;
    reject(bad);

    bad = single.metadata;
    bad.position_file_pointer.reset();
    reject(bad);

    Fails([&] {
        ResolveBlockTreeTerm("", single.metadata, 100, single.postings);
    });

    for (uint64_t count : {uint64_t{0}, uint64_t{1}, (uint64_t{1} << 32) + 1})
        Fails([&] {
            ResolveBlockTreeTerm("",
                                 single.metadata,
                                 count,
                                 single.postings,
                                 single.Positions());
        });

    Fails([&] {
        ResolveBlockTreeTerm("",
                             single.metadata,
                             100,
                             single.postings,
                             std::span<const uint8_t>{});
    });

    for (size_t length = 0; length < *single.metadata.position_file_pointer +
                                         single.position_length;
         ++length)
        Fails([&] {
            ResolveBlockTreeTerm("",
                                 single.metadata,
                                 100,
                                 single.postings,
                                 std::span(single.positions).first(length));
        });

    const auto header_size = DocumentPositionHeaderSize(
        std::span(single.positions)
            .subspan(*single.metadata.position_file_pointer),
        1);
    for (auto [offset, value] : std::array<std::array<uint64_t, 2>, 6>{
             {{0, 1}, {1, 0}, {2, 33}, {3, 0}, {3, 1}, {header_size - 1, 0}}}) {
        auto bytes = single.positions;
        Require(
            bytes.at(*single.metadata.position_file_pointer + offset) != value,
            "corruption fixture did not change bytes");
        Write(bytes, *single.metadata.position_file_pointer + offset, value, 1);
        Fails([&] {
            ResolveBlockTreeTerm("",
                                 single.metadata,
                                 100,
                                 single.postings,
                                 std::span<const uint8_t>(bytes));
        });
    }

    const Fixture many({3, 99}, true);
    Fails([&] {
        ResolveBlockTreeTerm(
            "", many.metadata, 50, many.postings, many.Positions());
    });

    bad = many.metadata;
    bad.doc_file_pointer = many.postings.size();
    Fails([&] {
        ResolveBlockTreeTerm("", bad, 100, many.postings, many.Positions());
    });

    for (size_t length = 0;
         length < many.metadata.doc_file_pointer + many.posting_length;
         ++length)
        Fails([&] {
            ResolveBlockTreeTerm("",
                                 many.metadata,
                                 100,
                                 std::span(many.postings).first(length),
                                 many.Positions());
        });

    for (size_t length = 0;
         length < *many.metadata.position_file_pointer + many.position_length;
         ++length)
        Fails([&] {
            ResolveBlockTreeTerm("",
                                 many.metadata,
                                 100,
                                 many.postings,
                                 std::span(many.positions).first(length));
        });

    auto lazy = single;
    const auto body = *lazy.metadata.position_file_pointer +
                      DocumentPositionHeaderSize(
                          std::span(lazy.positions)
                              .subspan(*lazy.metadata.position_file_pointer),
                          1);
    lazy.positions.at(body) = 255;
    (void)lazy
        .Resolve();  // group metadata is valid; body failure belongs to the real position reader
    for (const auto backing : {CacheBacking::Memory, CacheBacking::LocalFile}) {
        CheckConsumers(lazy, backing, true);
        NoLeaks();
    }
}

struct Unmap {
    void* data;
    size_t length;

    ~Unmap() {
        munmap(data, length);
    }
};

void
BoundedSingletonReads() {
    const auto page_size = sysconf(_SC_PAGESIZE);
    Require(page_size > 0, "page size unavailable");
    const size_t page = static_cast<size_t>(page_size);
    auto* posting =
        mmap(nullptr, page, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    Require(posting != MAP_FAILED, "posting guard map failed");
    Unmap posting_map{posting, page};
    const std::span<const uint8_t> posting_bytes{
        static_cast<const uint8_t*>(posting), page};
    for (uint64_t pointer : {uint64_t{0}, uint64_t{page}}) {
        const auto term =
            ResolveBlockTreeTerm("", {1, pointer, 7, {}}, 8, posting_bytes);
        Require(
            term.min_docid == 7 && !term.posting.length && !term.posting.offset,
            "singleton used posting state as reference");
    }

    constexpr size_t group_bytes = 100028;
    const size_t length = (group_bytes + page - 1) / page * page;
    auto* position = mmap(nullptr,
                          length,
                          PROT_READ | PROT_WRITE,
                          MAP_PRIVATE | MAP_ANONYMOUS,
                          -1,
                          0);
    Require(position != MAP_FAILED, "position guard map failed");
    Unmap position_map{position, length};
    std::span<uint8_t> bytes{static_cast<uint8_t*>(position), group_bytes};
    Write(bytes, 8, 1000000, 8);
    Write(bytes, 16, UINT32_MAX, 4);
    Write(bytes, 20, group_bytes - 28, 8);

    Require(mprotect(position, page, PROT_READ) == 0 &&
                mprotect(bytes.data() + page, length - page, PROT_NONE) == 0,
            "position payload guard failed");

    const auto term = ResolveBlockTreeTerm(
        "", {1, page, 7, 0}, 8, posting_bytes, std::span<const uint8_t>(bytes));
    Require(term.positions && term.positions->length == group_bytes,
            "singleton position extent differs");
}

void
LifetimeAndCancellation() {
    const Fixture f({7, 100}, true);
    const auto result = [&] {
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        auto term = ResolveBlockTreeTerm(
            "literal", f.metadata, 101, f.postings, f.Positions(), &context);
        source.requestCancellation();
        return term;
    }();

    Require(result.key == "literal" && result.min_docid == 7 &&
                result.max_docid == 100,
            "descriptor retained context");

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    source.requestCancellation();
    Fails(
        [&] {
            ResolveBlockTreeTerm(
                "", f.metadata, 101, f.postings, f.Positions(), &context);
        },
        milvus::FollyCancel);

    std::array<std::future<void>, 4> tasks;
    for (auto& task : tasks)
        task = std::async(std::launch::async, [&] {
            for (size_t i = 0; i < 50; ++i)
                CheckDescriptor(f, f.Resolve(), kTerm);
        });
    for (auto& task : tasks) task.get();
}
}  // namespace

TEST(AvocetBlockTreeTerm, Contracts) {
    milvus::cachinglayer::Manager::ConfigureTieredStorage(
        {},
        {kCapacity, kCapacity, kCapacity, kCapacity, kCapacity, kCapacity},
        false,
        true,
        {0, false, 1000},
        std::chrono::milliseconds(0));
    FixturesAndConsumers();
    Corruption();
    BoundedSingletonReads();
    LifetimeAndCancellation();
    NoLeaks();
    std::cout << "BlockTree term resolution, real cached document/position "
                 "consumers and corruption checks passed\n";
}
