// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/bytes/byte_block.h"
#include "engine/built/byte_dictionary.h"
#include "dictionary/bytes/byte_directory.h"
#include "base/query_memory.h"
#include "support/query_memory_fixture.h"
#include "base/utf8.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <string>

namespace {
using namespace avocet::detail;

void
Require(bool value, const char* message) {
    if (!value)
        throw std::runtime_error(message);
}

template <class Action>
void
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code, "wrong error category");
        return;
    }
    throw std::runtime_error("expected failure");
}

const std::array<ByteTermDescriptor, 3> kTerms{{{"prefix", 1, 0, 0, {0, 0}},
                                                {"prefixA", 1, 1, 1, {0, 0}},
                                                {"prefixB", 1, 2, 2, {0, 0}}}};

void
Check(const ByteBlockView& view) {
    Require(view.CompareFirstKey("prefix") == 0 &&
                view.CompareLastKey("prefixB") == 0,
            "boundary differs");
    Require(
        view.CompareFirstKey("prefi") > 0 && view.CompareLastKey("prefixC") < 0,
        "boundary ordering differs");

    for (const auto& expected : kTerms) {
        const auto found = view.Find(expected.key);
        Require(found && found->key == expected.key &&
                    found->max_docid == expected.max_docid,
                "point differs");
    }
    Require(!view.Find("prefi") && !view.Find("prefixAA"), "false hit");

    std::pmr::string scratch, independent_scratch;
    auto cursor = view.Select({}), other = cursor;
    for (const auto& expected : kTerms) {
        const auto first = cursor.Next(scratch),
                   second = other.Next(independent_scratch);
        Require(first && second && first->key == expected.key &&
                    second->key == expected.key &&
                    first->max_docid == expected.max_docid,
                "range differs");
    }
    Require(!cursor.Next(scratch) && !other.Next(independent_scratch),
            "extra result");

    auto postings = view.Select({});
    for (size_t i = 0; i < kTerms.size(); ++i) {
        const auto term = postings.NextPosting();
        const auto expected = view.Find(kTerms[i].key);
        Require(
            term && term->key.empty() &&
                term->document_frequency == expected->document_frequency &&
                term->min_docid == expected->min_docid &&
                term->max_docid == expected->max_docid &&
                term->posting.offset == expected->posting.offset &&
                term->posting.length == expected->posting.length &&
                term->positions.has_value() == expected->positions.has_value(),
            "keyless posting differs");
        if (term->positions)
            Require(term->positions->offset == expected->positions->offset &&
                        term->positions->length == expected->positions->length,
                    "keyless positions differ");
    }
    Require(!postings.NextPosting(), "extra posting");

    auto mixed = view.Select({});
    Require(mixed.NextPosting()->max_docid == 0 &&
                mixed.Next(scratch)->key == kTerms[1].key &&
                mixed.NextPosting()->max_docid == 2 && !mixed.Next(scratch),
            "mixed cursor advancement differs");

    for (bool lower : {false, true})
        for (bool upper : {false, true}) {
            auto bounded = view.Select(
                {avocet::RangeBound<std::string_view>{"prefix", lower},
                 avocet::RangeBound<std::string_view>{"prefixB", upper}});
            for (size_t i = lower ? 0 : 1; i < (upper ? 3 : 2); ++i) {
                const auto next = bounded.Next(scratch);
                Require(next && next->key == kTerms[i].key,
                        "bounded range differs");
            }
            Require(!bounded.Next(scratch), "extra bounded result");
        }
}

void
FormatAndLegacy() {
    for (bool positioned : {false, true}) {
        auto terms = kTerms;
        if (positioned)
            for (size_t i = 0; i < 3; ++i)
                terms[i].positions = Region{i * 28, 28};
        const std::optional<uint64_t> positions =
            positioned ? std::optional<uint64_t>{84} : std::nullopt;

        const auto bytes = EncodeByteBlock(terms, 3, 0, positions);
        Require(bytes.size() == 87 + (positioned ? 48 : 0) && bytes[0] == 2,
                "L2 block still repeats complete keys");
        Check(ByteBlockView(bytes, 3, 0, positions));

        const std::array<std::string_view, 3> keys{
            "prefix", "prefixA", "prefixB"};
        auto legacy = EncodeByteKeys(keys);
        const auto column = PrefixByteKeysEncodedSize(bytes);
        legacy.insert(legacy.end(), bytes.begin() + column, bytes.end());
        Check(ByteBlockView(legacy, 3, 0, positions));

        for (size_t i = 0; i < 3; ++i) {
            const auto found =
                ByteBlockView(bytes, 3, 0, positions).Find(keys[i]);
            Require(found->positions.has_value() == positioned,
                    "lost positions capability");
            if (positioned)
                Require(found->positions->offset == i * 28 &&
                            found->positions->length == 28,
                        "position reference differs");
        }

        for (size_t n = 0; n < bytes.size(); ++n)
            Fails(
                [&] {
                    ByteBlockView bad{
                        std::span(bytes).first(n), 3, 0, positions};
                },
                milvus::DataFormatBroken);

        auto bad = bytes;
        bad[column + 2] = 255;
        Fails([&] { ByteBlockView invalid(bad, 3, 0, positions); },
              milvus::DataFormatBroken);
        bad = bytes;
        bad[column + 8 + 8] = 0;
        Fails([&] { ByteBlockView invalid(bad, 3, 0, positions); },
              milvus::DataFormatBroken);
    }
}

void
Utf8AndBudget() {
    const std::string prefix(70001, 'x');
    const std::array<std::string, 3> keys{
        prefix + "/中", prefix + "/丰", prefix + "/串"};
    const std::array<ByteTermDescriptor, 3> terms{{{keys[0], 1, 0, 0, {0, 0}},
                                                   {keys[1], 1, 1, 1, {0, 0}},
                                                   {keys[2], 1, 2, 2, {0, 0}}}};

    const auto bytes = EncodeByteBlock(terms, 3, 0);
    const ByteBlockView view(bytes, 3, 0);

    avocet::test::Trace trace;
    QueryMemoryResource memory(100000, &trace), denied(0);

    {
        std::pmr::string scratch(&memory), small(&denied);
        Fails([&] { view.Select({}).Next(small); },
              milvus::InsufficientResource);
        view.ValidateUtf8(nullptr, small);
        Require(!denied.Used(), "denied allocation retained bytes");
        view.ValidateUtf8(nullptr, scratch);
        Require(!trace.calls && !memory.Used(),
                "UTF-8 validation copied the shared prefix");
        auto cursor = view.Select({});
        for (const auto& key : keys) {
            const auto found = cursor.Next(scratch);
            Require(found && found->key == key,
                    "split UTF-8 reconstruction differs");
        }
        Require(trace.calls == 1 && memory.Used() >= keys[0].size() + 1 &&
                    memory.Used() <= 2 * (keys[0].size() + 1),
                "range scratch was not bounded and reused");
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        source.requestCancellation();
        Fails([&] { view.ValidateUtf8(&context, small); }, milvus::FollyCancel);
        Require(!denied.Used(), "pre-cancelled validation allocated");
        auto corrupted = bytes;
        corrupted[PrefixByteKeysEncodedSize(corrupted) - 1] = 0xff;
        const ByteBlockView structural(corrupted, 3, 0);
        Fails([&] { structural.ValidateUtf8(nullptr, scratch); },
              milvus::DataFormatBroken);
        view.ValidateUtf8(nullptr, scratch);
    }
    Require(!trace.used && !memory.Used(), "scratch leaked");
}

// Compare every legal prefix/suffix partition against validating the full keys.
void
VerifyUtf8Partitions(std::array<std::string, 3> keys) {
    std::sort(keys.begin(), keys.end());
    bool expected = true;
    for (const auto& key : keys) {
        try {
            ValidateUtf8(key, milvus::DataFormatBroken);
        } catch (const milvus::SegcoreError& error) {
            Require(error.get_error_code() == milvus::DataFormatBroken,
                    "wrong reference UTF-8 error");
            expected = false;
        }
    }

    std::array<ByteTermDescriptor, 3> terms;
    for (uint32_t i = 0; i < keys.size(); ++i)
        terms[i] = {{keys[i], 1, i, i, {0, 0}}, std::nullopt};

    const auto block = EncodeByteBlock(terms, keys.size(), 0);
    const auto descriptors =
        std::span(block).subspan(PrefixByteKeysEncodedSize(block));

    size_t common = 0;
    while (common < keys.front().size() && common < keys.back().size() &&
           keys.front()[common] == keys.back()[common])
        ++common;

    for (size_t cut = 0; cut <= common; ++cut) {
        const std::array<std::string_view, 3> suffixes{
            std::string_view(keys[0]).substr(cut),
            std::string_view(keys[1]).substr(cut),
            std::string_view(keys[2]).substr(cut)};
        auto encoded = EncodeByteKeys(suffixes);
        if (cut) {
            encoded.insert(encoded.begin(), 8 + cut, uint8_t{0});
            encoded[0] = 2;
            for (size_t i = 0; i < 4; ++i)
                encoded[4 + i] = static_cast<uint8_t>(cut >> (8 * i));
            std::copy_n(keys[0].begin(), cut, encoded.begin() + 8);
        }
        encoded.insert(encoded.end(), descriptors.begin(), descriptors.end());
        const ByteBlockView view(encoded, keys.size(), 0);
        std::pmr::string scratch;
        bool actual = true;
        try {
            view.ValidateUtf8(nullptr, scratch);
        } catch (const milvus::SegcoreError& error) {
            Require(error.get_error_code() == milvus::DataFormatBroken,
                    "wrong partition UTF-8 error");
            actual = false;
        }
        Require(actual == expected, "partition changed UTF-8 validity");
    }
}

void
Utf8Partitions() {
    for (const auto& token : std::vector<std::string>{"",
                                                      "a",
                                                      std::string(1, '\0'),
                                                      "¢",
                                                      "中",
                                                      "😀",
                                                      "\xf4\x8f\xbf\xbf",
                                                      "\x80",
                                                      "\xbf",
                                                      "\xc0\x80",
                                                      "\xc1\xbf",
                                                      "\xc2",
                                                      "\xc2\x7f",
                                                      "\xe0\x80\x80",
                                                      "\xe0\x9f\xbf",
                                                      "\xed\xa0\x80",
                                                      "\xed\xbf\xbf",
                                                      "\xf0\x80\x80\x80",
                                                      "\xf0\x8f\xbf\xbf",
                                                      "\xf4\x90\x80\x80",
                                                      "\xf5\x80\x80\x80",
                                                      "\xf8\x88\x80\x80\x80",
                                                      "\xff",
                                                      std::string(9, '\x80')}) {
        const auto prefix = std::string("共享目录/😀/") + token;
        VerifyUtf8Partitions({prefix, prefix + 'b', prefix + 'c'});
        VerifyUtf8Partitions({prefix + 'a', prefix + 'b', prefix + 'c'});
    }

    VerifyUtf8Partitions({"共享目录/a", "共享目录/b", "共享目录/\xff"});
    VerifyUtf8Partitions({"", "a", "中"});
    VerifyUtf8Partitions({"中", "丰", "串"});
    VerifyUtf8Partitions({"😀", "😁", "😂"});
}

void
DictionaryAndMove() {
    std::vector<std::string> keys;
    keys.reserve(1025);
    for (size_t i = 0; i < 1025; ++i)
        keys.push_back("tenant/catalog/common-prefix/" +
                       std::to_string(10000 + i));

    std::vector<ByteKeyDocument> records;
    records.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i)
        records.push_back({keys[i], static_cast<uint32_t>(i), 0});

    const ByteDictionary dictionary(std::move(records),
                                    keys.size(),
                                    1 << 20,
                                    nullptr,
                                    ByteKeyType::Utf8,
                                    false,
                                    DictionaryKind::Sorted,
                                    0);

    const ByteDirectoryView directory(dictionary.DirectoryData());
    Require(directory.BlockCount() == 3, "unexpected block grouping");
    for (size_t i = 0; i < 3; ++i) {
        const auto block = directory.Block(i);
        Require(
            dictionary.DictionaryData()[block.region.offset] == (i < 2 ? 2 : 3),
            "compression/fallback differs");
    }

    QueryMemoryResource memory(256), denied(0);
    const ByteDictionaryView view(dictionary.DirectoryData(),
                                  dictionary.DictionaryData(),
                                  dictionary.PostingData(),
                                  {},
                                  ByteKeyType::Utf8);

    Fails([&] { view.Select({}, nullptr, &denied).Next(); },
          milvus::InsufficientResource);

    {
        auto cursor = view.Select({}, nullptr, &memory);
        Require(cursor.Next()->key == keys[0], "first key differs");
        auto moved = std::move(cursor);
        for (size_t i = 1; i < keys.size(); ++i) {
            const auto term = moved.Next();
            Require(term && term->key == keys[i] && term->max_docid == i,
                    "moved/cross-block cursor differs");
        }
        Require(!moved.Next(), "extra key");
    }
    Require(!memory.Used(), "moved cursor leaked");
}
}  // namespace

TEST(AvocetPrefixByteBlock, Contracts) {
    FormatAndLegacy();
    Utf8Partitions();
    Utf8AndBudget();
    DictionaryAndMove();
}
