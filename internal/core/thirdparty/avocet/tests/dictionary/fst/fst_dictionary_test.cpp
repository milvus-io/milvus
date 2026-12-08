// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/fst/fst_dictionary.h"
#include "dictionary/fst/fst_map.h"
#include "dictionary/blocktree/block_tree_dictionary.h"
#include "base/query_memory.h"
#include "support/query_memory_fixture.h"
#include "base/byte_codec.h"
#include <iostream>
#include <map>
#include <random>
#include <stdexcept>
#include <source_location>

namespace {
using namespace avocet::detail;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

// Same abstract terms/domain go through both dictionaries; neither oracle uses
// the candidate writer to decide expected keys, values or range membership.
void
Compare(bool positions) {
    const DictionaryDomain domain{
        10000,
        1000000,
        positions ? std::optional<uint64_t>(2000000) : std::nullopt};
    std::map<std::string, DictionaryTermMetadata> model;
    std::mt19937_64 random(53526);
    for (size_t i = 0; i < 12000; ++i) {
        std::string key(random() % 40, '\0');
        for (auto& byte : key) byte = static_cast<char>(random());
        model.try_emplace(key);
    }

    std::vector<DictionaryTerm> terms;
    size_t i = 0;
    for (auto& [key, value] : model) {
        const auto df = ++i % 7 == 0 ? 1 : 2 + i % 1000;
        value = {df,
                 i * 10,
                 df == 1 ? std::optional<uint32_t>(i % 10000) : std::nullopt,
                 positions ? std::optional<uint64_t>(i * 20) : std::nullopt};
        terms.push_back({key, value});
    }

    const auto encoded = BuildFstDictionary(terms, domain);
    Require(!encoded.bytes.empty(), "FST dictionary encoding is missing");

    // Reconstruct the previous metadata + vector-map layout independently.
    std::vector<uint8_t> expected;
    std::vector<FstMapEntry> entries;
    entries.reserve(terms.size());
    for (const auto& term : terms) {
        entries.push_back({term.key, expected.size()});
        byte_codec::AppendVarint(expected, term.metadata.document_frequency);
        byte_codec::AppendVarint(expected,
                                 term.metadata.singleton_docid
                                     ? *term.metadata.singleton_docid
                                     : term.metadata.doc_file_pointer);
        if (term.metadata.position_file_pointer)
            byte_codec::AppendVarint(expected,
                                     *term.metadata.position_file_pointer);
    }
    Require(encoded.metadata_bytes == expected.size(),
            "metadata extent changed");
    if (positions)
        Require(encoded.metadata_bytes > 64 * 1024,
                "metadata batch boundary not exercised");
    const auto map = BuildFstMap(entries);
    expected.insert(expected.end(), map.begin(), map.end());
    Require(encoded.bytes == expected,
            "streamed dictionary wire bytes changed");

    QueryMemoryResource memory(16 * 1024 * 1024);
    const FstDictionaryView view(encoded.bytes,
                                 encoded.metadata_bytes,
                                 terms.size(),
                                 domain,
                                 nullptr,
                                 &memory);
    Require(memory.Used() == 0 && view.TermCount() == model.size(),
            "FST dictionary count/scratch differs");

    const auto tree = BuildBlockTree(terms, domain);
    const BlockTreeDictionaryView reference(
        tree.bytes, tree.root_offset, tree.terms_index, domain);

    auto cursor = view.Select({});
    for (const auto& [key, expected] : model) {
        auto actual = view.Find(key);
        auto other = reference.Find(key);
        Require(actual && other, "dictionary lost a term");

        // Singleton posting-pointer state is unused and intentionally not stored.
        if (actual->singleton_docid)
            other->doc_file_pointer = 0;
        Require(actual == other, "FST metadata differs from BlockTree");
        const auto term = cursor.Next();
        Require(term && term->key == key && term->metadata == *actual,
                "FST ordered metadata differs");
    }
    Require(!cursor.Next(), "FST dictionary cursor returned extra terms");

    for (size_t probe = 0; probe < 100; ++probe) {
        const auto lower = terms[random() % terms.size()].key;
        const auto upper = terms[random() % terms.size()].key;
        const avocet::Range<std::string_view> range{{{lower, probe % 2 == 0}},
                                                    {{upper, probe % 3 == 0}}};
        auto actual = view.Select(range);
        auto expected = reference.Select(range);
        for (;;) {
            const auto a = actual.Next(), b = expected.Next();
            Require(a.has_value() == b.has_value(), "FST range length differs");
            if (!a)
                break;
            Require(a->key == b->key, "FST range key differs");
        }
    }
}

template <class F>
void
Fails(F action,
      milvus::ErrorCode code,
      std::source_location where = std::source_location::current()) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code,
                "wrong FST dictionary error category");
        return;
    }
    throw std::runtime_error("expected FST dictionary failure at line " +
                             std::to_string(where.line()));
}

// Independently form metadata and FST offsets, including invalid record aliases.
std::vector<uint8_t>
Fixture(std::vector<uint8_t> metadata, std::span<const FstMapEntry> entries) {
    const auto fst = BuildFstMap(entries);
    metadata.insert(metadata.end(), fst.begin(), fst.end());
    return metadata;
}

// Error cases do not depend on the candidate dictionary writer accepting them.
void
Invalid() {
    const DictionaryDomain domain{100, 1000, std::nullopt};
    const std::array<FstMapEntry, 2> entries{{{"a", 0}, {"b", 2}}};

    const auto bytes = Fixture({1, 3, 2, 10}, entries);
    const FstDictionaryView valid(bytes, 4, 2, domain);
    Require(valid.Find("a")->singleton_docid == 3 &&
                valid.Find("b")->doc_file_pointer == 10,
            "independent metadata fixture differs");

    for (const uint64_t wrong_offset : {0, 1, 3, 4, 100}) {
        const std::array<FstMapEntry, 2> wrong{{{"a", 0}, {"b", wrong_offset}}};
        const auto bad = Fixture({1, 3, 2, 10}, wrong);
        Fails([&] { FstDictionaryView view(bad, 4, 2, domain); },
              milvus::DataFormatBroken);
    }

    for (const auto& metadata :
         std::vector<std::vector<uint8_t>>{{0, 3, 2, 10},
                                           {1, 100, 2, 10},
                                           {101, 3, 2, 10},
                                           {1, 3, 2, 10, 0},
                                           {1, 3, 2}}) {
        const auto bad = Fixture(metadata, entries);
        Fails([&] { FstDictionaryView view(bad, metadata.size(), 2, domain); },
              milvus::DataFormatBroken);
    }

    Fails([&] { FstDictionaryView view(bytes, bytes.size() + 1, 2, domain); },
          milvus::DataFormatBroken);
    Fails([&] { FstDictionaryView view(bytes, 4, 1, domain); },
          milvus::DataFormatBroken);
    Fails(
        [&] {
            FstDictionaryView view(
                bytes, 4, 2, {uint64_t{UINT32_MAX} + 2, 1000, {}});
        },
        milvus::DataFormatBroken);

    // A repaired checksum does not make a false FST header count trustworthy.
    auto false_count = bytes;
    false_count[false_count.size() - 20] = 1;
    uint32_t crc = UINT32_MAX;
    for (size_t i = 4; i < false_count.size() - 4; ++i) {
        crc ^= false_count[i];
        for (size_t bit = 0; bit < 8; ++bit)
            crc = (crc >> 1) ^ ((crc & 1) ? 0x82f63b78U : 0);
    }
    crc = ~crc;
    crc = ((crc >> 15) | (crc << 17)) + 0xa282ead8U;
    for (size_t i = 0; i < 4; ++i)
        false_count[false_count.size() - 4 + i] =
            static_cast<uint8_t>(crc >> (8 * i));

    const FstMapView mismatched_count{std::span(false_count).subspan(4)};
    Require(
        mismatched_count.TermCount() == 1 && mismatched_count.Find("b") == 2,
        "false-count fixture did not pass FST checksum/node validation");
    Fails([&] { FstDictionaryView view(false_count, 4, 1, domain); },
          milvus::DataFormatBroken);

    // Canonical varint validation includes values wider than uint32 docIDs.
    std::vector<uint8_t> metadata{1};
    byte_codec::AppendVarint(metadata, uint64_t{UINT32_MAX} + 1);
    const std::array<FstMapEntry, 1> one{{{"a", 0}}};
    const auto bad = Fixture(metadata, one);
    Fails([&] { FstDictionaryView view(bad, metadata.size(), 1, domain); },
          milvus::DataFormatBroken);

    for (auto term : std::vector<DictionaryTermMetadata>{{0, 0, {}, {}},
                                                         {1, 0, 100, {}},
                                                         {2, 1000, {}, {}},
                                                         {2, 0, 3, {}},
                                                         {2, 0, {}, 1}}) {
        const std::array<DictionaryTerm, 1> input{{{"x", term}}};
        Fails([&] { BuildFstDictionary(input, domain); },
              milvus::UnexpectedError);
    }

    // Empty dictionaries and singleton-only components may have no payload bytes.
    const auto empty = BuildFstDictionary({}, {0, 0, {}});
    const FstDictionaryView empty_view(
        empty.bytes, empty.metadata_bytes, 0, {0, 0, {}});
    Require(!empty_view.Find("a") && !empty_view.Select({}).Next(),
            "empty dictionary produced a term");

    const std::array<DictionaryTerm, 1> singleton{{{"", {1, 0, 0, {}}}}};
    const auto small = BuildFstDictionary(singleton, {1, 0, {}});
    const FstDictionaryView small_view(
        small.bytes, small.metadata_bytes, 1, {1, 0, {}});
    Require(small_view.Find("")->singleton_docid == 0,
            "empty-key singleton differs");
}

// Fail each charged open allocation and cancel inside logical-key validation and
// a caller predicate, not merely before entering the codec.
void
Resources() {
    const DictionaryDomain domain{100, 1000, {}};
    const std::string long_key(200, 'x');
    const std::array<DictionaryTerm, 2> terms{
        {{"a", {1, 0, 3, {}}}, {long_key, {2, 10, {}, {}}}}};

    const auto data = BuildFstDictionary(terms, domain);

    avocet::test::Trace trace;
    {
        FstDictionaryView view(
            data.bytes, data.metadata_bytes, 2, domain, nullptr, &trace);
    }

    Require(trace.used == 0, "open retained temporary scratch");
    const auto calls = trace.calls;

    for (size_t i = 0; i < calls; ++i) {
        trace.Reset();
        trace.fail_at = i;
        Fails(
            [&] {
                FstDictionaryView view(data.bytes,
                                       data.metadata_bytes,
                                       2,
                                       domain,
                                       nullptr,
                                       &trace);
            },
            milvus::InsufficientResource);
        Require(trace.used == 0, "failed open leaked temporary scratch");
    }

    trace.Reset();
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    size_t keys = 0;
    const auto validate = [&](std::string_view) {
        if (++keys == 2)
            cancellation.requestCancellation();
    };

    Fails(
        [&] {
            FstDictionaryView view(data.bytes,
                                   data.metadata_bytes,
                                   2,
                                   domain,
                                   &context,
                                   &trace,
                                   validate);
        },
        milvus::FollyCancel);

    Require(keys == 2 && trace.used == 0,
            "cancelled validation leaked scratch or skipped keys");

    const FstDictionaryView view(data.bytes, data.metadata_bytes, 2, domain);
    QueryMemoryResource none(0);
    Fails([&] { view.Select({}, nullptr, &none); },
          milvus::InsufficientResource);
    Require(none.Used() == 0, "failed range retained scratch");

    folly::CancellationSource during_predicate;
    milvus::OpContext query(during_predicate.getToken());
    auto cursor = view.Select({}, &query);
    const KeyFilter predicate = [&](std::string_view) {
        during_predicate.requestCancellation();
        return true;
    };

    Fails([&] { cursor.Next(predicate); }, milvus::FollyCancel);
}
}  // namespace

TEST(AvocetFstDictionary, Contracts) {
    Compare(false);
    Compare(true);
    Invalid();
    Resources();

    std::cout << "FST dictionary tests passed\n";
}
