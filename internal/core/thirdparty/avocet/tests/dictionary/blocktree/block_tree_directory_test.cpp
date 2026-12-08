// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/bytes/byte_directory.h"
#include "dictionary/blocktree/block_tree_directory.h"
#include "dictionary/blocktree/block_tree_dictionary.h"
#include "dictionary/numeric/directory_format.h"
#include "support/query_memory_fixture.h"
#include <array>
#include <cstring>
#include <future>
#include <iostream>
#include <random>
#include <set>
#include <stdexcept>
#include <sys/mman.h>
#include <unistd.h>

namespace {
thread_local size_t allocations = 0, fail_at = 0;
thread_local folly::CancellationSource* cancel_on_allocation = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (++allocations == fail_at)
        throw std::bad_alloc();
    if (cancel_on_allocation) {
        auto* source = cancel_on_allocation;
        cancel_on_allocation = nullptr;
        source->requestCancellation();
    }
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;
using Bytes = std::vector<uint8_t>;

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
        Require(e.get_error_code() == code,
                "wrong BlockTree directory error category");
        return;
    }
    throw std::runtime_error("expected BlockTree directory failure");
}

void
Write(Bytes& out, size_t at, uint64_t value, size_t width) {
    for (size_t i = 0; i < width; ++i) {
        out[at + i] = value % 256;
        value /= 256;
    }
}

const Bytes kIndex{'A', 'V', 'O', 'T', 'I', 'P', 1, 0, 24, 0, 0, 0, 0, 0, 0, 0,
                   0,   0,   0,   0,   0,   0,   1, 0, 0,  0, 0, 0, 0, 0, 0, 0};
const Bytes kHeader{'A', 'V', 'O', 'C', 'E', 'T', 'I', 'X', 1, 0, 0, 0, 2, 8,
                    1,   0,   7,   0,   0,   0,   0,   0,   0, 0, 0, 0, 0, 0,
                    0,   0,   0,   0,   13,  0,   0,   0,   0, 0, 0, 0, 0, 0,
                    0,   0,   0,   0,   0,   0,   32,  0,   0, 0, 0, 0, 0, 0};

Bytes
Fixture() {
    auto bytes = kHeader;
    bytes.insert(bytes.end(), kIndex.begin(), kIndex.end());
    return bytes;
}

BlockTreeKeyType
Type(uint8_t tag) {
    if (tag <= 7)
        return static_cast<NumericKeyType>(tag);
    return static_cast<ByteKeyType>(tag);
}

void
Check(const Bytes& bytes, const BlockTreeIndexDirectory& d, uint64_t root) {
    const auto before = allocations;
    const BlockTreeDirectoryView view(bytes);

    Require(view.KeyType() == d.key_type &&
                view.DocumentCount() == d.document_count &&
                view.TermCount() == d.term_count &&
                view.DictionaryBytes() == d.dictionary_bytes &&
                view.PostingBytes() == d.posting_bytes &&
                view.PositionBytes() == d.position_bytes &&
                view.NarrowNumericKeys() == d.narrow_numeric_keys &&
                view.RootOffset() == root,
            "directory fields differ");

    const auto index = view.TermsIndex();
    const size_t header = d.position_bytes ? 64 : 56;
    Require(index.data() == bytes.data() + header &&
                index.size() == d.terms_index.size() &&
                std::equal(index.begin(), index.end(), d.terms_index.begin()),
            "embedded index is copied or changed");
    Require(BlockTreeDirectoryEncodedSize(std::span(bytes).first(header)) ==
                bytes.size(),
            "header-only extent differs");
    Require(allocations == before,
            "directory validation/getters allocated heap storage");
}

void
FixedTypesAndVersions() {
    Require(EncodeBlockTreeDirectory(
                {7, 0, 13, 0, kIndex, ByteKeyType::Bytes, {}}) == Fixture(),
            "BlockTree directory byte fixture differs");

    for (uint8_t tag = 1; tag <= 9; ++tag) {
        BlockTreeIndexDirectory d{7, 0, 13, 0, kIndex, Type(tag), {}};
        auto expected = Fixture();
        expected[13] = tag;
        Require(EncodeBlockTreeDirectory(d) == expected,
                "logical key tag fixture differs");
        Check(expected, d, 0);
        d.document_count = uint64_t{1} << 32;
        Check(EncodeBlockTreeDirectory(d), d, 0);
        d.document_count = 0;
        Check(EncodeBlockTreeDirectory(d), d, 0);
    }

    for (const auto type : {NumericKeyType::Bool,
                            NumericKeyType::Int8,
                            NumericKeyType::Int16,
                            NumericKeyType::Int32,
                            NumericKeyType::Float32}) {
        const BlockTreeIndexDirectory d{7, 0, 13, 0, kIndex, type, {}, true};
        auto expected = Fixture();
        expected[8] = 3;
        expected[13] = static_cast<uint8_t>(type);
        Require(EncodeBlockTreeDirectory(d) == expected,
                "narrow numeric directory fixture differs");
        Check(expected, d, 0);
    }

    auto positioned = Fixture();
    positioned[8] = 2;
    positioned[13] = 9;
    positioned.insert(positioned.begin() + 56, 8, 0);
    const BlockTreeIndexDirectory d{7, 0, 13, 0, kIndex, ByteKeyType::Utf8, 0};

    Require(EncodeBlockTreeDirectory(d) == positioned,
            "positioned empty directory fixture differs");
    Check(positioned, d, 0);

    Fails([&] { ByteDirectoryView view(Fixture()); }, milvus::Unsupported);
    Fails([&] { IndexDirectoryView view(Fixture()); }, milvus::Unsupported);
    Fails([&] { ByteDirectoryView view(positioned); }, milvus::Unsupported);
    Fails([&] { IndexDirectoryView view(positioned); }, milvus::Unsupported);

    const auto numeric = EncodeDirectory({7, 0, 0, 0, {}});
    const auto bytes = EncodeByteDirectory({7, 0, 0, 0, {}});
    const auto utf8 =
        EncodeByteDirectory({7, 0, 0, 0, {}, ByteKeyType::Utf8, 0});
    for (const auto* old : {&numeric, &bytes, &utf8})
        Fails([&] { BlockTreeDirectoryView view(*old); }, milvus::Unsupported);
}

void
ActualTrees() {
    std::mt19937_64 random(472991);
    for (size_t trial = 0; trial < 120; ++trial) {
        const bool utf8 = trial % 2, positioned = utf8 && trial % 4 == 1;
        std::set<std::string> unique;
        const size_t count = 50 + random() % 700;
        while (unique.size() < count) {
            std::string key(trial % 5, 'p');
            const auto length = random() % 15;
            for (size_t i = 0; i < length; ++i)
                key.push_back(static_cast<char>(utf8 ? 32 + random() % 90
                                                     : random() % 256));
            unique.insert(std::move(key));
        }

        std::vector<DictionaryTerm> terms;
        terms.reserve(count);
        size_t i = 0;
        for (const auto& key : unique) {
            terms.push_back(
                {key,
                 {i % 5 ? 1u : 2u,
                  i * 17,
                  i % 5 ? std::optional(static_cast<uint32_t>(i % 512))
                        : std::nullopt,
                  positioned ? std::optional<uint64_t>(i * 19)
                             : std::nullopt}});
            ++i;
        }

        const DictionaryDomain domain{
            512,
            count * 20,
            positioned ? std::optional<uint64_t>(count * 64) : std::nullopt};
        const auto tree = BuildBlockTree(terms, domain);
        const BlockTreeIndexDirectory description{
            512,
            count,
            tree.bytes.size(),
            domain.posting_bytes,
            tree.terms_index,
            utf8 ? ByteKeyType::Utf8 : ByteKeyType::Bytes,
            domain.position_bytes};

        const auto bytes = EncodeBlockTreeDirectory(description);
        Check(bytes, description, tree.root_offset);

        const BlockTreeDirectoryView directory(bytes);
        const BlockTreeDictionaryView dictionary(tree.bytes,
                                                 directory.RootOffset(),
                                                 directory.TermsIndex(),
                                                 {directory.DocumentCount(),
                                                  directory.PostingBytes(),
                                                  directory.PositionBytes()});
        Require(dictionary.TermCount() == directory.TermCount(),
                "actual tree count differs from directory");

        auto cursor = dictionary.Select({});
        for (const auto& term : terms) {
            Require(dictionary.Find(term.key) == term.metadata,
                    "directory-fed lookup differs");
            const auto next = cursor.Next();
            Require(next && next->key == term.key &&
                        next->metadata == term.metadata,
                    "directory-fed traversal differs");
        }
        Require(!cursor.Next(), "directory-fed traversal has extra terms");
    }
    for (uint8_t tag = 1; tag <= 9; ++tag) {
        const auto encoded = EncodeInt64(0);
        const std::string_view key =
            tag <= 7 ? std::string_view(
                           reinterpret_cast<const char*>(encoded.data()),
                           encoded.size())
                     : "key";
        const std::array<DictionaryTerm, 1> terms{
            {{key, {1, 0, UINT32_MAX, {}}}}};
        const DictionaryDomain domain{uint64_t{1} << 32, 0, {}};
        const auto tree = BuildBlockTree(terms, domain);
        const BlockTreeIndexDirectory description{domain.document_count,
                                                  1,
                                                  tree.bytes.size(),
                                                  0,
                                                  tree.terms_index,
                                                  Type(tag),
                                                  {}};

        const auto bytes = EncodeBlockTreeDirectory(description);
        const BlockTreeDirectoryView directory(bytes);
        const BlockTreeDictionaryView dictionary(
            tree.bytes, directory.RootOffset(), directory.TermsIndex(), domain);

        Require(dictionary.Find(key) == terms[0].metadata,
                "logical key type or full document domain was lost");
    }
}

void
Corruption() {
    const auto valid = Fixture();
    for (size_t length = 0; length < valid.size(); ++length)
        Fails(
            [&] {
                BlockTreeDirectoryView view{std::span(valid).first(length)};
            },
            milvus::DataFormatBroken);

    auto changed = valid;
    changed.push_back(0);
    Fails([&] { BlockTreeDirectoryView view(changed); },
          milvus::DataFormatBroken);

    auto reject = [&](size_t at,
                      uint64_t value,
                      size_t width,
                      milvus::ErrorCode code = milvus::DataFormatBroken) {
        auto bytes = valid;
        Write(bytes, at, value, width);
        Fails([&] { BlockTreeDirectoryView view(bytes); }, code);
    };

    reject(0, 'X', 1);
    for (uint64_t version : {0u, 3u, 4u, UINT32_MAX})
        reject(8, version, 4, milvus::Unsupported);
    for (uint64_t kind : {0u, 1u, 3u, 255u})
        reject(12, kind, 1, milvus::Unsupported);
    for (uint64_t key : {0u, 10u, 255u})
        reject(13, key, 1, milvus::Unsupported);
    for (uint64_t comparison : {0u, 2u, 65535u})
        reject(14, comparison, 2, milvus::Unsupported);

    reject(16, (uint64_t{1} << 32) + 1, 8);
    reject(24, 14, 8);
    reject(32, 0, 8);
    reject(32, 12, 8);
    reject(32, 14, 8);
    reject(40, 1, 8);
    reject(48, 0, 8);
    reject(48, 31, 8);
    reject(48, 33, 8);
    reject(48, UINT64_MAX, 8);

    reject(56, 'X', 1);
    reject(56 + 6, 3, 1, milvus::Unsupported);
    reject(56 + 8, 23, 8);
    reject(56 + 6,
           2,
           1);  // Known v2 with a v1 payload is malformed, not unsupported.
    reject(56 + 22, 0, 2);
    reject(56 + 24, 1, 8);
    reject(56 + 24, 13, 8);

    auto positioned =
        EncodeBlockTreeDirectory({7, 0, 13, 0, kIndex, ByteKeyType::Utf8, 0});
    for (size_t length = 52; length < 64; ++length)
        Fails(
            [&] {
                BlockTreeDirectoryEncodedSize(
                    std::span(positioned).first(length));
            },
            milvus::DataFormatBroken);

    for (uint8_t tag = 1; tag <= 8; ++tag) {
        auto bytes = positioned;
        bytes[13] = tag;
        Fails([&] { BlockTreeDirectoryView view(bytes); },
              milvus::DataFormatBroken);
    }

    Write(positioned, 56, 1, 8);
    Fails([&] { BlockTreeDirectoryView view(positioned); },
          milvus::DataFormatBroken);

    auto impossible = valid;
    Write(impossible, 16, 0, 8);
    Write(impossible, 24, 1, 8);
    Fails([&] { BlockTreeDirectoryView view(impossible); },
          milvus::DataFormatBroken);

    auto nonempty = valid;
    Write(nonempty, 24, 1, 8);
    Write(nonempty, 32, 100, 8);
    Write(nonempty, 56 + 24, 88, 8);
    Fails([&] { BlockTreeDirectoryView view(nonempty); },
          milvus::DataFormatBroken);

    auto huge =
        EncodeBlockTreeDirectory({1, 0, 13, 0, kIndex, ByteKeyType::Utf8, 0});
    Write(huge, 24, UINT64_MAX, 8);
    Write(huge, 32, UINT64_MAX, 8);
    Write(huge, 56, UINT64_MAX - 1, 8);
    Fails([&] { BlockTreeDirectoryView view(huge); }, milvus::DataFormatBroken);

    Write(huge, 24, 1, 8);
    Write(huge, 56, 0, 8);
    Fails([&] { BlockTreeDirectoryView view(huge); }, milvus::DataFormatBroken);
}

void
InvalidDescriptions() {
    const BlockTreeIndexDirectory valid{
        7, 0, 13, 0, kIndex, ByteKeyType::Bytes, {}};
    auto reject = [&](auto change) {
        auto d = valid;
        change(d);
        Fails([&] { EncodeBlockTreeDirectory(d); }, milvus::UnexpectedError);
    };

    reject([](auto& d) { d.document_count = (uint64_t{1} << 32) + 1; });
    reject([](auto& d) {
        d.document_count = 0;
        d.term_count = 1;
    });
    reject([](auto& d) { d.term_count = 14; });
    reject([](auto& d) { d.dictionary_bytes = 0; });
    reject([](auto& d) { d.dictionary_bytes = 14; });
    reject([](auto& d) { d.posting_bytes = 1; });
    reject([](auto& d) { d.position_bytes = 0; });
    reject([](auto& d) { d.narrow_numeric_keys = true; });
    reject([](auto& d) {
        d.key_type = NumericKeyType::Int64;
        d.narrow_numeric_keys = true;
    });
    reject([](auto& d) {
        d.key_type = NumericKeyType::Float64;
        d.narrow_numeric_keys = true;
    });
    reject([](auto& d) {
        d.key_type = NumericKeyType::Float32;
        d.narrow_numeric_keys = true;
        d.position_bytes = 0;
    });
    reject([](auto& d) {
        d.key_type = ByteKeyType::Utf8;
        d.position_bytes = 1;
    });
    reject([](auto& d) {
        d.key_type = ByteKeyType::Utf8;
        d.term_count = 1;
        d.dictionary_bytes = 100;
        d.position_bytes = 0;
    });
    reject([](auto& d) { d.key_type = static_cast<NumericKeyType>(8); });
    reject([](auto& d) { d.key_type = static_cast<ByteKeyType>(1); });

    auto malformed = kIndex;
    malformed[0] = 'X';
    Fails(
        [&] {
            auto d = valid;
            d.terms_index = malformed;
            EncodeBlockTreeDirectory(d);
        },
        milvus::DataFormatBroken);

    auto short_root = kIndex;
    short_root[24] = 88;
    auto d = valid;
    d.term_count = 1;
    d.dictionary_bytes = 100;
    d.terms_index = short_root;
    Fails([&] { EncodeBlockTreeDirectory(d); }, milvus::UnexpectedError);

    const std::array<BlockTreeIndexFloor, 1> root{{{{}, 0}}}, child{{{{}, 1}}};
    const std::array<BlockTreeIndexEntry, 2> extra{{{"", root}, {"a", child}}};
    const auto extra_index = BuildBlockTreeTermIndex(extra, 13);
    d = valid;
    d.terms_index = extra_index;
    Fails([&] { EncodeBlockTreeDirectory(d); }, milvus::UnexpectedError);

    const std::array<BlockTreeIndexFloor, 2> floors{
        {{{}, 0}, {uint8_t{'a'}, 1}}};
    const std::array<BlockTreeIndexEntry, 1> floor_entry{{{"", floors}}};
    const auto floor_index = BuildBlockTreeTermIndex(floor_entry, 13);
    d.terms_index = floor_index;
    Fails([&] { EncodeBlockTreeDirectory(d); }, milvus::UnexpectedError);

    for (const auto* invalid : {&extra_index, &floor_index}) {
        auto bytes = kHeader;
        Write(bytes, 48, invalid->size(), 8);
        bytes.insert(bytes.end(), invalid->begin(), invalid->end());
        Fails([&] { BlockTreeDirectoryView view(bytes); },
              milvus::DataFormatBroken);
    }
}

void
HeaderOnlyReads() {
    const auto page_size = sysconf(_SC_PAGESIZE);
    Require(page_size >= 64, "page size unavailable");
    const auto page = static_cast<size_t>(page_size);
    void* address = mmap(nullptr,
                         page * 2,
                         PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS,
                         -1,
                         0);
    Require(address != MAP_FAILED, "header mmap failed");

    struct Unmap {
        void* p;
        size_t n;

        ~Unmap() {
            munmap(p, n);
        }
    } unmap{address, page * 2};

    Require(
        mprotect(static_cast<uint8_t*>(address) + page, page, PROT_NONE) == 0,
        "payload protection failed");
    for (bool positioned : {false, true}) {
        auto bytes = EncodeBlockTreeDirectory(
            {7,
             0,
             13,
             0,
             kIndex,
             ByteKeyType::Utf8,
             positioned ? std::optional<uint64_t>(0) : std::nullopt});
        const auto header = positioned ? 64u : 56u;
        auto* start = static_cast<uint8_t*>(address) + page - header;
        std::memcpy(start, bytes.data(), header);
        Require(BlockTreeDirectoryEncodedSize({start, bytes.size()}) ==
                    bytes.size(),
                "size discovery read payload or differed");
    }
}

void
ResourcesAndLifetime() {
    const std::string prefix((1 << 20) + 3, 'p');
    const std::array<BlockTreeIndexFloor, 1> root{{{{}, 2 * prefix.size()}}},
        child{{{{}, 0}}};
    const std::array<BlockTreeIndexEntry, 2> entries{
        {{"", root}, {prefix, child}}};

    const auto index = BuildBlockTreeTermIndex(entries, 3 * prefix.size());
    const BlockTreeIndexDirectory description{
        1, 1, 3 * prefix.size(), 0, index, ByteKeyType::Bytes, {}};

    const auto before = allocations;
    const auto bytes = EncodeBlockTreeDirectory(description);
    const auto count = allocations - before;
    Require(count == 1,
            "directory output was not reserved to its complete size");

    Check(bytes, description, root[0].offset);

    for (size_t i = 1; i <= count; ++i) {
        allocations = 0;
        fail_at = i;
        bool failed = false;
        try {
            EncodeBlockTreeDirectory(description);
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        fail_at = 0;
        Require(failed, "directory allocation failure swallowed");
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        cancel_on_allocation = &source;
        Fails([&] { EncodeBlockTreeDirectory(description, &context); },
              milvus::FollyCancel);
        cancel_on_allocation = nullptr;
        Require(EncodeBlockTreeDirectory(description) == bytes,
                "retry after cancellation differs");
    }

    std::optional<BlockTreeDirectoryView> detached;
    {
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        detached.emplace(bytes, &context);
        source.requestCancellation();
        Fails([&] { EncodeBlockTreeDirectory(description, &context); },
              milvus::FollyCancel);
        Fails([&] { BlockTreeDirectoryView view(bytes, &context); },
              milvus::FollyCancel);
    }

    Require(detached->RootOffset() == root[0].offset,
            "directory retained open context");

    std::array<std::future<void>, 4> readers;
    for (auto& reader : readers)
        reader = std::async(std::launch::async, [&] {
            const auto before = allocations;
            for (size_t i = 0; i < 1000; ++i)
                Require(detached->RootOffset() == root[0].offset &&
                            detached->TermCount() == 1 &&
                            detached->KeyType() == description.key_type,
                        "concurrent directory getters differ");
            Require(allocations == before,
                    "concurrent directory getters allocated");
        });
    for (auto& reader : readers) reader.get();
}
}  // namespace

TEST(AvocetBlockTreeDirectory, Contracts) {
    try {
        FixedTypesAndVersions();
        ActualTrees();
        Corruption();
        InvalidDescriptions();
        HeaderOnlyReads();
        ResourcesAndLifetime();
        std::cout << "BlockTree directories, 9 key types, 120 real trees, "
                     "corruption and resource failures passed\n";
    } catch (...) {
        fail_at = 0;
        cancel_on_allocation = nullptr;
        throw;
    }
}
