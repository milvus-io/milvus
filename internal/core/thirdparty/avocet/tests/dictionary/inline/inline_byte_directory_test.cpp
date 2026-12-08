// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/inline/inline_byte_directory.h"
#include "common/OpContext.h"
#include <algorithm>
#include <array>
#include <random>
#include <tuple>
#include <iostream>
#include <stdexcept>

namespace {
thread_local size_t allocations = 0;
thread_local bool fail_next = false;
thread_local folly::CancellationSource* cancel_next = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    ++allocations;
    if (fail_next) {
        fail_next = false;
        throw std::bad_alloc();
    }
    if (cancel_next) {
        auto* source = cancel_next;
        cancel_next = nullptr;
        source->requestCancellation();
    }
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;

void
Require(bool value, const char* message) {
    if (!value)
        throw std::runtime_error(message);
}

void
Golden() {
    const std::array<ByteTermDescriptor, 1> terms{
        {{{"a", 1, 2, 2, {}}, std::nullopt}}};
    const std::vector<uint8_t> expected{
        'A', 'V', 'O', 'C', 'E', 'T', 'I', 'X', 1, 0, 0, 0, 3,  8, 1, 0, 3, 0,
        0,   0,   0,   0,   0,   0,   1,   0,   0, 0, 0, 0, 0,  0, 0, 0, 0, 0,
        0,   0,   0,   0,   0,   0,   0,   0,   0, 0, 0, 0, 18, 0, 0, 0, 1, 0,
        0,   0,   'a', 1,   0,   0,   0,   0,   0, 0, 0, 1, 2,  0, 0, 0};

    Require(EncodeInlineByteDirectory(
                terms, 3, 0, ByteKeyType::Bytes, DictionaryKind::Inline) ==
                expected,
            "small byte directory must embed key and singleton without blocks");

    auto positioned = terms;
    positioned[0].positions = Region{0, 28};
    auto expected_positions = expected;
    expected_positions[8] = 2;
    expected_positions[12] = 4;
    expected_positions[13] = 9;
    expected_positions[48] = 34;
    expected_positions.insert(expected_positions.begin() + 52,
                              {28, 0, 0, 0, 0, 0, 0, 0});
    expected_positions.insert(
        expected_positions.end(),
        {0, 0, 0, 0, 0, 0, 0, 0, 28, 0, 0, 0, 0, 0, 0, 0});

    Require(EncodeInlineByteDirectory(positioned,
                                      3,
                                      0,
                                      ByteKeyType::Utf8,
                                      DictionaryKind::InlineResident,
                                      28) == expected_positions,
            "positioned directory must embed references, not position bodies");
}

template <class Action>
void
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code, "wrong inline byte error category");
        return;
    }
    throw std::runtime_error("expected inline byte rejection");
}

bool
Same(const ByteTermDescriptor& a, const ByteTermDescriptor& b) {
    return a.key == b.key && a.document_frequency == b.document_frequency &&
           a.min_docid == b.min_docid && a.max_docid == b.max_docid &&
           a.posting.offset == b.posting.offset &&
           a.posting.length == b.posting.length &&
           a.positions.has_value() == b.positions.has_value() &&
           (!a.positions || (a.positions->offset == b.positions->offset &&
                             a.positions->length == b.positions->length));
}

void
Set(std::vector<uint8_t>& bytes,
    size_t offset,
    uint64_t value,
    unsigned width) {
    for (unsigned i = 0; i < width; ++i)
        bytes.at(offset + i) = value >> (8 * i);
}

void
Check(std::vector<std::string> keys,
      ByteKeyType type,
      bool positions,
      DictionaryKind kind) {
    std::sort(keys.begin(), keys.end());
    keys.erase(std::unique(keys.begin(), keys.end()), keys.end());

    std::vector<ByteTermDescriptor> terms;
    size_t expected_size = positions ? 60 : 52;
    for (const auto& key : keys) {
        const bool single = terms.size() % 2 == 0;
        const auto i = terms.size();
        terms.push_back(
            {{key,
              single ? 1u : 2u,
              0,
              single ? 0u : 2u,
              single ? Region{} : Region{i * 128, 128}},
             positions ? std::optional(Region{i * 128, 128}) : std::nullopt});
        expected_size +=
            4 + key.size() + (single ? 13 : 33) + (positions ? 16 : 0);
    }

    const uint64_t posting_bytes = terms.empty() ? 0 : terms.size() * 128;
    const auto position_bytes =
        positions ? std::optional(posting_bytes) : std::nullopt;

    const auto bytes = EncodeInlineByteDirectory(
        terms, 3, posting_bytes, type, kind, position_bytes);
    Require(
        bytes.size() == expected_size &&
            MeasureInlineByteDirectory(
                terms, 3, posting_bytes, type, position_bytes) == expected_size,
        "inline byte measurement differs");
    Require(InlineByteDirectoryEncodedSize(
                std::span(bytes).first(positions ? 60 : 52)) == bytes.size(),
            "fixed header cannot inspect length");

    const auto before = allocations;
    Require(MeasureInlineByteDirectory(
                terms, 3, posting_bytes, type, position_bytes) == bytes.size(),
            "no-allocation measurement differs");
    const InlineByteDirectoryView view(bytes);
    Require(view.KeyType() == type && view.Kind() == kind &&
                view.DocumentCount() == 3 && view.TermCount() == terms.size() &&
                view.DictionaryBytes() == 0 &&
                view.PostingBytes() == posting_bytes &&
                view.PositionBytes() == position_bytes,
            "inline byte header fields differ");

    auto cursor = view.Select({});
    for (const auto& term : terms) {
        const auto next = cursor.Next(), found = view.Find(term.key);
        Require(next && found && Same(*next, term) && Same(*found, term),
                "inline byte lookup/iteration differs");
        Require(
            found->key.data() >= reinterpret_cast<const char*>(bytes.data()) &&
                found->key.data() <
                    reinterpret_cast<const char*>(bytes.data() + bytes.size()),
            "inline key does not borrow metadata");
    }
    Require(!cursor.Next() && !cursor.Next() && !view.Find("absent-key"),
            "inline EOF or absent key differs");

    for (const auto& lower : keys)
        for (const auto& upper : keys)
            for (bool li : {false, true})
                for (bool ui : {false, true}) {
                    auto range = view.Select({{{lower, li}}, {{upper, ui}}});
                    for (const auto& term : terms) {
                        if ((term.key > lower || (li && term.key == lower)) &&
                            (term.key < upper || (ui && term.key == upper))) {
                            const auto next = range.Next();
                            Require(next && Same(*next, term),
                                    "range differs from key oracle");
                        }
                    }
                    Require(!range.Next() && !range.Next(),
                            "range did not end");
                }
    Require(allocations == before,
            "inline view/query expanded keys or descriptors");

    for (size_t n = 0; n < bytes.size(); ++n)
        Fails([&] { InlineByteDirectoryView bad{std::span(bytes).first(n)}; },
              milvus::DataFormatBroken);

    auto trailing = bytes;
    trailing.push_back(0);
    Fails([&] { InlineByteDirectoryView bad(trailing); },
          milvus::DataFormatBroken);

    std::mt19937 random(714);
    for (size_t i = 0; i < 1200; ++i) {
        auto changed = bytes;
        changed[random() % changed.size()] = random();
        try {
            const InlineByteDirectoryView mutated(changed);
            std::vector<ByteTermDescriptor> decoded;
            auto it = mutated.Select({});
            while (auto term = it.Next()) decoded.push_back(*term);
            Require(
                EncodeInlineByteDirectory(decoded,
                                          mutated.DocumentCount(),
                                          mutated.PostingBytes(),
                                          mutated.KeyType(),
                                          mutated.Kind(),
                                          mutated.PositionBytes()) == changed,
                "accepted directory did not re-encode exactly");
        } catch (const milvus::SegcoreError& e) {
            Require(e.get_error_code() == milvus::DataFormatBroken ||
                        e.get_error_code() == milvus::Unsupported,
                    "mutated metadata returned wrong error");
        }
    }
}

void
NoBlockLimit() {
    std::vector<std::string> keys;
    keys.reserve(600);
    for (size_t i = 0; i < 600; ++i) keys.push_back(std::to_string(i));
    std::sort(keys.begin(), keys.end());

    std::vector<ByteTermDescriptor> terms;
    for (const auto& key : keys)
        terms.push_back({{key, 1, 0, 0, {}}, std::nullopt});

    const auto bytes = EncodeInlineByteDirectory(
        terms, 1, 0, ByteKeyType::Bytes, DictionaryKind::Inline);
    const InlineByteDirectoryView view(bytes);

    Require(view.TermCount() == 600,
            "inline directory inherited 512-term block cap");

    auto cursor = view.Select({});
    for (const auto& key : keys) {
        const auto term = cursor.Next();
        Require(term && term->key == key && view.Find(key),
                "large inline term lost");
    }
    Require(!cursor.Next(), "large directory cursor did not end");

    const auto empty = EncodeInlineByteDirectory(
        {}, 0, 0, ByteKeyType::Utf8, DictionaryKind::InlineResident, 0);
    const InlineByteDirectoryView empty_view(empty);
    Require(empty.size() == 60 && !empty_view.Find("") &&
                !empty_view.Select({}).Next(),
            "zero-document positioned directory differs");
}

void
LongKey() {
    const std::string key((size_t{2} << 20) + 7, 'x');
    const std::array<ByteTermDescriptor, 1> terms{
        {{{key, 1, 0, 0, {}}, std::nullopt}}};

    const auto before = allocations;
    const auto bytes = EncodeInlineByteDirectory(
        terms, 1, 0, ByteKeyType::Utf8, DictionaryKind::InlineResident);
    Require(allocations == before + 1,
            "encoder did not reserve exact output once");

    const InlineByteDirectoryView view(bytes);
    const auto found = view.Find(key);
    Require(
        found && found->key == key && bytes.size() == 52 + 4 + key.size() + 13,
        "multi-chunk key copy lost bytes");
}

void
Failures() {
    const std::array<ByteTermDescriptor, 1> terms{
        {{{"a", 1, 0, 0, {}}, std::nullopt}}};
    const auto encode = [&](auto values,
                            uint64_t documents = 1,
                            uint64_t postings = 0,
                            ByteKeyType type = ByteKeyType::Bytes,
                            std::optional<uint64_t> positions = std::nullopt) {
        return EncodeInlineByteDirectory(values,
                                         documents,
                                         postings,
                                         type,
                                         DictionaryKind::Inline,
                                         positions);
    };

    const auto bytes = encode(std::span(terms));
    for (const auto& [offset, value, width, code] :
         std::vector<std::tuple<size_t, uint64_t, unsigned, milvus::ErrorCode>>{
             {8, 0, 4, milvus::Unsupported},
             {8, 3, 4, milvus::Unsupported},
             {12, 1, 1, milvus::Unsupported},
             {12, 255, 1, milvus::Unsupported},
             {13, 1, 1, milvus::Unsupported},
             {14, 2, 2, milvus::Unsupported},
             {16, 0, 8, milvus::DataFormatBroken},
             {16, (uint64_t{1} << 32) + 1, 8, milvus::DataFormatBroken},
             {24, UINT64_MAX, 8, milvus::DataFormatBroken},
             {32, 1, 8, milvus::DataFormatBroken},
             {48, UINT32_MAX, 4, milvus::DataFormatBroken},
             {52, UINT32_MAX, 4, milvus::DataFormatBroken},
             {57, 0, 8, milvus::DataFormatBroken},
             {65, 0, 1, milvus::DataFormatBroken},
             {66, 1, 4, milvus::DataFormatBroken}}) {
        auto changed = bytes;
        Set(changed, offset, value, width);
        Fails([&] { InlineByteDirectoryView bad(changed); }, code);
    }

    Fails([&] { encode(std::span(terms), 0); }, milvus::UnexpectedError);
    Fails([&] { encode(std::span(terms), (uint64_t{1} << 32) + 1); },
          milvus::UnexpectedError);
    Fails([&] { encode(std::span(terms), 1, 0, ByteKeyType(99)); },
          milvus::UnexpectedError);
    Fails(
        [&] {
            EncodeInlineByteDirectory(
                terms, 1, 0, ByteKeyType::Bytes, DictionaryKind::Sorted);
        },
        milvus::UnexpectedError);
    Fails([&] { encode(std::span(terms), 1, 0, ByteKeyType::Utf8, 128); },
          milvus::UnexpectedError);
    Fails([&] { encode(std::span<const ByteTermDescriptor>{}, 0, 1); },
          milvus::UnexpectedError);

    auto duplicate = std::vector<ByteTermDescriptor>{terms[0], terms[0]};
    Fails([&] { encode(std::span(duplicate)); }, milvus::UnexpectedError);
    duplicate[1].key = "";
    Fails([&] { encode(std::span(duplicate)); }, milvus::UnexpectedError);

    duplicate[0].key = "b";
    duplicate[1].key = "c";
    auto unsorted = encode(std::span(duplicate));
    unsorted[56] = 'd';
    Fails([&] { InlineByteDirectoryView bad(unsorted); },
          milvus::DataFormatBroken);

    unsorted[56] = 'c';
    Fails([&] { InlineByteDirectoryView bad(unsorted); },
          milvus::DataFormatBroken);

    auto bad_term = terms;
    bad_term[0].key = std::string_view("\xc0\x80", 2);
    Fails([&] { encode(std::span(bad_term), 1, 0, ByteKeyType::Utf8); },
          milvus::UnexpectedError);

    auto raw = encode(std::span(bad_term));
    raw[13] = uint8_t(ByteKeyType::Utf8);
    Fails([&] { InlineByteDirectoryView bad(raw); }, milvus::DataFormatBroken);

    bad_term = terms;
    bad_term[0].min_docid = bad_term[0].max_docid = UINT32_MAX;
    const auto highest = encode(std::span(bad_term), uint64_t{1} << 32);
    Require(InlineByteDirectoryView(highest).Find("a")->max_docid == UINT32_MAX,
            "full document domain lost");

    bad_term = terms;
    bad_term[0].positions = Region{0, 28};
    const auto positioned =
        encode(std::span(bad_term), 1, 0, ByteKeyType::Utf8, 28);
    for (const auto& [offset, value] :
         std::array<std::pair<size_t, uint64_t>, 3>{
             {{52, 27}, {78, 1}, {86, 0}}}) {
        auto bad = positioned;
        Set(bad, offset, value, 8);
        Fails([&] { InlineByteDirectoryView view(bad); },
              milvus::DataFormatBroken);
    }

    bad_term[0].document_frequency = 2;
    bad_term[0].max_docid = 1;
    bad_term[0].posting = {0, 11};
    bad_term[0].positions = Region{0, 48};
    Fails([&] { encode(std::span(bad_term), 2, 11, ByteKeyType::Utf8, 48); },
          milvus::UnexpectedError);

    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    cancellation.requestCancellation();
    Fails(
        [&] {
            EncodeInlineByteDirectory(terms,
                                      1,
                                      0,
                                      ByteKeyType::Bytes,
                                      DictionaryKind::Inline,
                                      std::nullopt,
                                      &context);
        },
        milvus::FollyCancel);
    Fails(
        [&] {
            MeasureInlineByteDirectory(
                terms, 1, 0, ByteKeyType::Bytes, std::nullopt, &context);
        },
        milvus::FollyCancel);
    Fails([&] { InlineByteDirectoryView bad(bytes, &context); },
          milvus::FollyCancel);
    const InlineByteDirectoryView view(bytes);
    Fails([&] { view.Find("a", &context); }, milvus::FollyCancel);
    Fails([&] { view.Select({}, &context).Next(); }, milvus::FollyCancel);

    fail_next = true;
    try {
        encode(std::span(terms));
        Require(false, "new failure not injected");
    } catch (const std::bad_alloc&) {
    }

    folly::CancellationSource mid;
    milvus::OpContext mid_context(mid.getToken());
    cancel_next = &mid;
    Fails(
        [&] {
            EncodeInlineByteDirectory(terms,
                                      1,
                                      0,
                                      ByteKeyType::Bytes,
                                      DictionaryKind::Inline,
                                      std::nullopt,
                                      &mid_context);
        },
        milvus::FollyCancel);

    Require(encode(std::span(terms)) == bytes,
            "retry after failure changed bytes");
}
}  // namespace

TEST(AvocetInlineByteDirectory, Contracts) {
    Golden();
    for (const auto type : {ByteKeyType::Bytes, ByteKeyType::Utf8})
        for (bool positions : {false, true})
            for (auto kind :
                 {DictionaryKind::Inline, DictionaryKind::InlineResident}) {
                Check({}, type, positions, kind);
                Check({"", "a", "ab", "b", "中国", std::string("a\0b", 3)},
                      type,
                      positions,
                      kind);
            }

    Check({std::string("\xff", 1), std::string("\x80", 1), ""},
          ByteKeyType::Bytes,
          false,
          DictionaryKind::Inline);

    NoBlockLimit();
    LongKey();
    Failures();
    std::cout << "inline byte directory checks passed\n";
}
