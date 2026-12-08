// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/blocktree/block_tree_block.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include <algorithm>
#include <array>
#include <future>
#include <iostream>
#include <random>
#include <stdexcept>

namespace {
thread_local size_t allocations = 0, fail_at = 0, cancel_at = 0;
thread_local folly::CancellationSource* cancellation = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    ++allocations;
    if (allocations == fail_at)
        throw std::bad_alloc();
    if (allocations == cancel_at && cancellation)
        cancellation->requestCancellation();
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;
using Bytes = std::vector<uint8_t>;
using Entries = std::vector<BlockTreeEntry>;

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
        Require(e.get_error_code() == code, "wrong block error category");
        return;
    }
    throw std::runtime_error("expected block failure");
}

DictionaryTermMetadata
Term(uint32_t doc) {
    return {1, 0, doc, {}};
}

void
Write(Bytes& bytes, size_t offset, uint64_t value, size_t width) {
    for (size_t i = 0; i < width; ++i) {
        bytes[offset + i] = value % 256;
        value /= 256;
    }
}

Bytes
Words(std::initializer_list<uint64_t> values) {
    Bytes out;
    for (auto value : values) do {
            const auto digit = value % 128;
            value /= 128;
            out.push_back(static_cast<uint8_t>(digit + (value ? 128 : 0)));
        } while (value);
    return out;
}

Bytes
RawBlock(std::string_view prefix,
         size_t count,
         bool last,
         const Bytes& suffix,
         const Bytes& stats = {},
         const Bytes& meta = {}) {
    Bytes out(13, 0);
    out[0] = count * 2 + last;
    Write(out, 1, prefix.size(), 4);
    Write(out, 5, suffix.size(), 4);
    Write(out, 9, stats.size(), 2);
    Write(out, 11, meta.size(), 2);

    out.insert(out.end(), prefix.begin(), prefix.end());
    out.insert(out.end(), suffix.begin(), suffix.end());
    out.insert(out.end(), stats.begin(), stats.end());
    out.insert(out.end(), meta.begin(), meta.end());
    return out;
}

void
CheckRead(const Bytes& bytes,
          std::string_view prefix,
          const Entries& entries,
          uint64_t offset,
          DictionaryDomain domain,
          bool last = true) {
    const size_t before = allocations;
    const BlockTreeBlockView view(bytes, offset, domain);

    Require(view.Prefix() == prefix && view.EntryCount() == entries.size() &&
                view.LastInFloor() == last,
            "block header differs");
    Require(
        BlockTreeBlockEncodedSize(std::span(bytes).first(13)) == bytes.size(),
        "header extent differs");

    size_t terms = 0;
    auto cursor = view.Iterate();
    for (const auto& entry : entries) {
        Require(cursor.Next() == entry, "block cursor differs");
        terms += std::holds_alternative<DictionaryTermMetadata>(entry.value);
    }
    Require(view.TermCount() == terms && !cursor.Next() && !cursor.Next(),
            "term count or sticky EOF differs");
    Require(allocations == before,
            "block validation or iteration allocated heap memory");

    for (const auto& entry : entries) {
        const auto full = std::string(prefix) + std::string(entry.suffix);
        const size_t previous = allocations;
        Require(view.FindEntry(full) == entry,
                "exact term/child lookup differs");
        Require(allocations == previous, "block lookup allocated heap memory");
    }
}

void
Check(std::string_view prefix,
      const Entries& entries,
      uint64_t offset,
      DictionaryDomain domain,
      bool last = true) {
    CheckRead(EncodeBlockTreeBlock(prefix, entries, offset, domain, last),
              prefix,
              entries,
              offset,
              domain,
              last);
}

void
SuffixTokenBoundaries() {
    for (size_t length = 0; length < 128; ++length) {
        const std::string suffix(length, 'x');
        for (bool child : {false, true}) {
            if (child && length == 0)
                continue;
            auto column = Words({length * 2 + child});
            column.insert(column.end(), suffix.begin(), suffix.end());
            if (child) {
                const auto delta = Words({1000});
                column.insert(column.end(), delta.begin(), delta.end());
            }

            const auto bytes = RawBlock("",
                                        1,
                                        true,
                                        column,
                                        child ? Bytes{} : Words({1}),
                                        child ? Bytes{} : Words({0, 7}));
            const Entries entries{
                {suffix,
                 child ? std::variant<DictionaryTermMetadata, BlockTreeChild>(
                             BlockTreeChild{0})
                       : std::variant<DictionaryTermMetadata, BlockTreeChild>(
                             Term(7))}};
            CheckRead(bytes, "", entries, 1000, {10, 0, {}});

            if (!child && length) {
                column.pop_back();
                const auto truncated =
                    RawBlock("", 1, true, column, Words({1}), Words({0, 7}));
                Fails(
                    [&] {
                        BlockTreeBlockView invalid(
                            truncated, 1000, {10, 0, {}});
                    },
                    milvus::DataFormatBroken);
            }
        }
    }
    const std::array<std::string, 8> keys{"",
                                          std::string(63, 'a'),
                                          std::string(64, 'b'),
                                          std::string(63, 'c'),
                                          std::string(64, 'd'),
                                          std::string(127, 'e'),
                                          std::string(128, 'f'),
                                          "z"};
    const Entries entries{{keys[0], Term(7)},
                          {keys[1], Term(1)},
                          {keys[2], Term(9)},
                          {keys[3], BlockTreeChild{0}},
                          {keys[4], BlockTreeChild{999}},
                          {keys[5], Term(2)},
                          {keys[6], Term(6)},
                          {keys[7], Term(0)}};

    Check("prefix", entries, 1000, {10, 0, {}});
}

void
Fixtures() {
    const Entries entries{
        {"", Term(7)}, {"n", BlockTreeChild{20}}, {"rror", Term(9)}};
    const Bytes expected{7,   2,   0,   0,   0,   9, 0, 0,   0,  1,
                         0,   3,   0,   'm', 'i', 0, 3, 'n', 80, 8,
                         'r', 'r', 'o', 'r', 3,   0, 7, 9};

    const auto encoded = EncodeBlockTreeBlock("mi", entries, 100, {10, 0, {}});
    Require(encoded == expected, "mixed BlockTree block byte fixture differs");
    CheckRead(expected, "mi", entries, 100, {10, 0, {}});

    const BlockTreeBlockView view(expected, 100, {10, 0, {}});
    for (auto key : {"min", "mint", "minx"})
        Require(view.FindEntry(key) == entries[1], "child lookup differs");
    for (auto key : {"", "m", "mia", "mirrors", "mix", "n"})
        Require(!view.FindEntry(key), "absent term found");

    const Entries children{{"a", BlockTreeChild{0}}, {"z", BlockTreeChild{99}}};
    const Bytes all_child{
        5, 0, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, 3, 'a', 100, 3, 'z', 1};
    Require(EncodeBlockTreeBlock("", children, 100, {0, 0, 0}) == all_child,
            "all-child fixture differs");
    CheckRead(all_child, "", children, 100, {0, 0, 0});

    const Bytes empty{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
    Require(EncodeBlockTreeBlock("", {}, 0, {0, 0, {}}) == empty,
            "empty root fixture differs");
    CheckRead(empty, "", {}, 0, {0, 0, {}});

    Check("", {{"", Term(0)}, {"a", Term(1)}, {"ab", Term(2)}}, 0, {3, 0, {}});
    Check(
        "p", {{"a", BlockTreeChild{0}}}, UINT64_MAX - 1024, {0, 0, {}}, false);
    Check("",
          {{"",
            DictionaryTermMetadata{
                uint64_t{1} << 32, UINT64_MAX / 2, {}, UINT64_MAX - 1}}},
          0,
          {uint64_t{1} << 32, UINT64_MAX, UINT64_MAX});
    Check("pos",
          {{"", DictionaryTermMetadata{1, 0, 8, 0}},
           {"a", BlockTreeChild{0}},
           {"b", DictionaryTermMetadata{2, 127, {}, 128}},
           {"z", DictionaryTermMetadata{1, 128, 1, 255}}},
          200,
          {10, 128, 256});

    const std::string zero(1, '\0'), high(1, static_cast<char>(0xff));
    Check(zero,
          {{"", Term(0)}, {zero, Term(1)}, {"a", Term(2)}, {high, Term(3)}},
          0,
          {4, 0, {}});
    Check(std::string_view("\xe4", 1),
          {{std::string_view("\xb8\xad", 2), Term(0)}},
          0,
          {1, 0, {}});

    for (size_t length : {63u, 64u, 127u, 128u, 8191u, 8192u, 2097153u}) {
        const std::string suffix(length, 'x');
        Check("long", {{suffix, Term(0)}}, 0, {1, 0, {}});
    }

    const std::string prefix((1 << 20) + 3, 'p');
    Check(prefix, {{"", Term(0)}, {"a", Term(1)}}, 0, {2, 0, {}});

    Entries maximum;
    std::array<std::string, 48> keys;
    for (size_t i = 0; i < 48; ++i) {
        keys[i] = std::string(1, static_cast<char>(i));
        maximum.push_back({keys[i], Term(i)});
    }

    Check("", maximum, 0, {48, 0, {}}, false);
    const auto first = EncodeBlockTreeBlock(
        "p", std::span(maximum).first(24), 0, {48, 0, {}}, false);
    const auto second = EncodeBlockTreeBlock(
        "p", std::span(maximum).subspan(24), first.size(), {48, 0, {}});
    auto floors = first;
    floors.insert(floors.end(), second.begin(), second.end());

    const auto split = BlockTreeBlockEncodedSize(floors);
    const BlockTreeBlockView left{
        std::span(floors).first(split), 0, {48, 0, {}}};
    const BlockTreeBlockView right{
        std::span(floors).subspan(split), split, {48, 0, {}}};

    Require(!left.LastInFloor() && right.LastInFloor(),
            "floor boundary flags differ");
    Require(!left.FindEntry(std::string("p") + keys[47]) &&
                right.FindEntry(std::string("p") + keys[47]) == maximum[47],
            "floor block boundary differs");
}

// Exact lookups must retain delta state across skipped terms and child entries.
void
MixedMetadataBlocks() {
    for (bool positions : {false, true}) {
        std::array<std::string, kBlockTreeMaxEntries> keys;
        Entries entries;
        entries.reserve(keys.size());
        uint64_t pointer = 0, position = 0;
        for (size_t i = 0; i < keys.size(); ++i) {
            keys[i] = std::string(1, static_cast<char>(i + 1));
            if (i % 7 == 3) {
                entries.push_back({keys[i], BlockTreeChild{i}});
                continue;
            }
            const bool singleton = i % 9 != 0;
            if (!singleton || i % 5 == 0)
                pointer += 16385 + i;
            position += 127 + i;
            entries.push_back(
                {keys[i],
                 DictionaryTermMetadata{
                     singleton ? 1 : uint64_t{2 + i},
                     pointer,
                     singleton ? std::optional<uint32_t>(i % 2 ? 999 - i : i)
                               : std::nullopt,
                     positions ? std::optional(position) : std::nullopt}});
        }

        Check("mixed",
              entries,
              1000,
              {1000,
               1 << 24,
               positions ? std::optional<uint64_t>(1 << 25) : std::nullopt});
    }
}

void
Broken(const Bytes& bytes,
       uint64_t offset = 100,
       DictionaryDomain domain = {10, 0, {}}) {
    Fails([&] { BlockTreeBlockView view(bytes, offset, domain); },
          milvus::DataFormatBroken);
}

void
Corruption() {
    const auto valid = EncodeBlockTreeBlock(
        "mi",
        Entries{{"", Term(7)}, {"n", BlockTreeChild{20}}, {"rror", Term(9)}},
        100,
        {10, 0, {}});

    for (size_t length = 0; length < valid.size(); ++length)
        Broken(Bytes(valid.begin(), valid.begin() + length));

    auto bad = valid;
    bad.push_back(0);
    Broken(bad);

    for (size_t field : {1u, 5u, 9u, 11u}) {
        bad = valid;
        ++bad[field];
        Broken(bad);
        bad = valid;
        --bad[field];
        Broken(bad);
    }

    bad = valid;
    bad[0] = 99;
    Broken(bad);

    bad = valid;
    bad[0] = 5;
    Broken(bad);

    bad = valid;
    bad[0] = 9;
    Broken(bad);

    bad = valid;
    Write(bad, 1, UINT32_MAX, 4);
    Broken(bad);

    bad = valid;
    Write(bad, 5, UINT32_MAX, 4);
    Broken(bad);

    Broken(valid, UINT64_MAX);
    Broken(RawBlock("", 0, false, {}));
    Broken(RawBlock("", 1, true, {0, 0}, {1}, {0, 0}));  // extra suffix bytes
    Broken(
        RawBlock("", 2, true, {2, 'a', 2, 'a'}, {3}, {0, 0, 1}));  // duplicate
    Broken(
        RawBlock("", 2, true, {2, 'b', 2, 'a'}, {3}, {0, 0, 1}));  // decreasing
    Broken(RawBlock("",
                    2,
                    true,
                    {3, 'a', 1, 4, 'a', 'b'},
                    {1},
                    {0, 0}));  // child covers term
    Broken(RawBlock(
        "", 2, true, {3, 'a', 1, 5, 'a', 'b', 2}));  // child covers child
    Broken(RawBlock("", 1, true, {1, 1}));           // empty child suffix
    Broken(RawBlock("", 1, true, {3, 'a', 0}));      // self reference
    Broken(RawBlock("", 1, true, {3, 'a', 101}));   // backwards delta underflow
    Broken(RawBlock("", 1, true, {3, 'a', 1}), 0);  // child in first block
    Broken(RawBlock("", 1, true, {0}));             // term lacks metadata
    Broken(RawBlock("",
                    1,
                    true,
                    {3, 'a', 1},
                    {1},
                    {0, 0}));  // child has unwanted term metadata
    Broken(RawBlock("", 1, true, {0}, {1}, {0, 10}));  // wrong doc domain
    Broken(RawBlock("", 1, true, {0}, {1}, {0, 0, 0}),
           100,
           {10, 0, 0});  // invalid position

    const std::array<Bytes, 4> varints{
        {{0x80},
         {0x80, 0},
         Bytes(10, 0xff),
         {0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 2}}};
    for (const auto& word : varints) {
        Broken(RawBlock("", 1, true, word));
        Bytes child{3, 'a'};
        child.insert(child.end(), word.begin(), word.end());
        Broken(RawBlock("", 1, true, child));
    }

    Broken(RawBlock("", 1, true, Words({(uint64_t{UINT32_MAX} + 1) * 2})));
    Broken(RawBlock("", 1, true, {4, 'a'}, {1}, {0, 0}));
}

void
InvalidBuilds() {
    constexpr auto code = milvus::UnexpectedError;
    const auto bad = [&](const Entries& entries,
                         uint64_t offset = 100,
                         bool last = true) {
        Fails(
            [&] {
                EncodeBlockTreeBlock("", entries, offset, {10, 0, {}}, last);
            },
            code);
    };

    bad(Entries(49, {"a", Term(0)}));
    bad({}, 0, false);
    bad({{"a", Term(0)}, {"a", Term(1)}});
    bad({{"b", Term(0)}, {"a", Term(1)}});
    bad({{"a", BlockTreeChild{0}}, {"ab", Term(1)}});
    bad({{"a", BlockTreeChild{0}}, {"ab", BlockTreeChild{1}}});
    bad({{"", BlockTreeChild{0}}});
    bad({{"a", BlockTreeChild{100}}});
    bad({{"a", BlockTreeChild{101}}});
    bad({{"a", BlockTreeChild{0}}}, 0);
    bad({{"a", Term(10)}});
    bad({{"a", Term(0)}}, UINT64_MAX);

    Fails(
        [] {
            EncodeBlockTreeBlock("", {}, 0, {(uint64_t{1} << 32) + 1, 0, {}});
        },
        code);
}

void
RandomBlocks() {
    std::mt19937_64 random(723491);
    for (size_t trial = 0; trial < 1500; ++trial) {
        const size_t count = random() % 49;
        std::vector<std::string> keys;
        for (size_t i = 0; i < count; ++i) {
            std::string key(1, static_cast<char>(i * 5));
            for (size_t j = random() % 12; j; --j)
                key.push_back(static_cast<char>(random()));
            keys.push_back(std::move(key));
        }
        Entries entries;
        Bytes suffixes;

        auto append_word = [&](uint64_t value) {
            auto word = Words({value});
            suffixes.insert(suffixes.end(), word.begin(), word.end());
        };
        size_t term_count = 0;
        Bytes metadata;
        uint64_t position = 0;

        const bool positions = trial % 2;
        for (const auto& key : keys) {
            const bool child = random() % 2;
            append_word(key.size() * 2 + child);
            suffixes.insert(suffixes.end(), key.begin(), key.end());
            if (child) {
                const auto delta = 1 + random() % 1000;
                append_word(delta);
                entries.push_back({key, BlockTreeChild{1000 - delta}});
            } else {
                // All singleton docIDs equal 7: first is absolute, later zigzag zero.
                if (!term_count++) {
                    metadata.push_back(0);
                    metadata.push_back(7);
                } else
                    metadata.push_back(1);
                if (positions)
                    metadata.push_back(1);
                entries.push_back({key,
                                   DictionaryTermMetadata{
                                       1,
                                       0,
                                       7,
                                       positions ? std::optional(++position)
                                                 : std::nullopt}});
            }
        }

        const Bytes stats =
            term_count ? Words({(term_count - 1) * 2 + 1}) : Bytes{};
        const bool last = count == 0 || random() % 2;
        const auto expected =
            RawBlock("pre", count, last, suffixes, stats, metadata);
        const DictionaryDomain domain{
            10, 0, positions ? std::optional<uint64_t>(100) : std::nullopt};

        Require(EncodeBlockTreeBlock("pre", entries, 1000, domain, last) ==
                    expected,
                "independent randomized block bytes differ");
        CheckRead(expected, "pre", entries, 1000, domain, last);

        const BlockTreeBlockView view(expected, 1000, domain);
        for (size_t query = 0; query < 100; ++query) {
            std::string suffix(1, static_cast<char>(random()));
            if (count && query % 2)
                suffix = keys[random() % count];
            if (query % 3)
                suffix.push_back('x');

            std::optional<BlockTreeEntry> wanted;
            for (const auto& entry : entries) {
                if ((std::holds_alternative<BlockTreeChild>(entry.value) &&
                     suffix.starts_with(entry.suffix)) ||
                    (std::holds_alternative<DictionaryTermMetadata>(
                         entry.value) &&
                     suffix == entry.suffix))
                    wanted = entry;
            }
            Require(view.FindEntry(std::string("pre") + suffix) == wanted,
                    "random block lookup differs from flat model");
        }
    }
}

void
LifetimeAndFailures() {
    const Entries entries{
        {"", Term(7)}, {"n", BlockTreeChild{20}}, {"rror", Term(9)}};

    const auto bytes = EncodeBlockTreeBlock("mi", entries, 100, {10, 0, {}});
    const BlockTreeBlockView view(bytes, 100, {10, 0, {}});

    auto cursor = [&] {
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        BlockTreeBlockView temporary(bytes, 100, {10, 0, {}}, &context);
        auto detached = temporary.Iterate();
        source.requestCancellation();
        return detached;
    }();

    for (const auto& entry : entries)
        Require(cursor.Next() == entry, "cursor retained View or open context");

    auto first = view.Iterate();
    first.Next();
    auto copy = first;
    Require(first.Next() == entries[1] && copy.Next() == entries[1],
            "cursor copies share progress");

    std::array<std::future<void>, 4> readers;
    for (auto& reader : readers)
        reader = std::async(std::launch::async, [&] {
            for (size_t i = 0; i < 1000; ++i)
                Require(view.FindEntry("mirror") == entries[2],
                        "concurrent lookup differs");
        });
    for (auto& reader : readers) reader.get();

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    auto cancelled = view.Iterate(&context);
    cancelled.Next();
    source.requestCancellation();

    Fails([&] { cancelled.Next(); }, milvus::FollyCancel);
    Fails([&] { view.FindEntry("outside", &context); }, milvus::FollyCancel);
    Fails(
        [&] {
            BlockTreeBlockView cancelled_view(
                bytes, 100, {10, 0, {}}, &context);
        },
        milvus::FollyCancel);
    Fails(
        [&] {
            EncodeBlockTreeBlock(
                "mi", entries, 100, {10, 0, {}}, true, &context);
        },
        milvus::FollyCancel);

    const size_t before = allocations;
    EncodeBlockTreeBlock("mi", entries, 100, {10, 0, {}});
    const size_t count = allocations - before;
    Require(count == 3, "unexpected block encoder allocation count");

    for (size_t i = 1; i <= count; ++i) {
        allocations = 0;
        fail_at = i;
        bool failed = false;
        try {
            EncodeBlockTreeBlock("mi", entries, 100, {10, 0, {}});
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        fail_at = 0;
        Require(failed, "allocation failure was swallowed");
        Check("mi", entries, 100, {10, 0, {}});
        folly::CancellationSource during;
        milvus::OpContext during_context(during.getToken());
        allocations = 0;
        cancel_at = i;
        cancellation = &during;
        Fails(
            [&] {
                EncodeBlockTreeBlock(
                    "mi", entries, 100, {10, 0, {}}, true, &during_context);
            },
            milvus::FollyCancel);
        cancellation = nullptr;
        cancel_at = 0;
        Check("mi", entries, 100, {10, 0, {}});
    }
}
}  // namespace

TEST(AvocetBlockTreeBlock, Contracts) {
    try {
        SuffixTokenBoundaries();
        Fixtures();
        MixedMetadataBlocks();
        Corruption();
        InvalidBuilds();
        RandomBlocks();
        LifetimeAndFailures();
        std::cout << "BlockTree block fixtures, 1500 independent blocks and "
                     "150000 lookups passed\n";
    } catch (...) {
        fail_at = cancel_at = 0;
        cancellation = nullptr;
        throw;
    }
}
