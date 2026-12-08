// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/bytes/byte_block.h"
#include "dictionary/bytes/byte_directory.h"
#include "posting/posting_list.h"
#include <array>
#include <iostream>
#include <new>
#include <random>

namespace {
bool fail_allocation = false;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (fail_allocation)
        throw std::bad_alloc();
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;
static_assert(sizeof(TermDescriptor) == 40);

template <class F>
bool
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        return e.get_error_code() == code;
    }
    return false;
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
Write(std::vector<uint8_t>& bytes,
      size_t offset,
      uint64_t value,
      unsigned width) {
    for (unsigned i = 0; i < width; ++i) bytes[offset + i] = value >> (8 * i);
}

bool
Fixed() {
    const std::array<ByteTermDescriptor, 1> terms{
        {{"", 1, 4, 4, {0, 0}, Region{0, 28}}}};
    const std::vector<uint8_t> expected{1, 0, 1,  0, 0, 0,  0, 0, 0, 0, 0, 0, 0,
                                        0, 0, 0,  0, 0, 29, 0, 1, 0, 0, 0, 0, 0,
                                        0, 0, 1,  4, 0, 0,  0, 0, 0, 0, 0, 0, 0,
                                        0, 0, 28, 0, 0, 0,  0, 0, 0, 0};

    if (EncodeByteBlock(terms, 5, 0, uint64_t{28}) != expected)
        return false;

    const ByteBlockView view(expected, 5, 0, uint64_t{28});
    const auto term = view.Find("");
    if (!term || !Same(*term, terms[0]))
        return false;

    auto missing = terms;
    missing[0].positions.reset();
    if (!Fails([&] { EncodeByteBlock(missing, 5, 0, uint64_t{28}); },
               milvus::UnexpectedError) ||
        !Fails([&] { EncodeByteBlock(terms, 5, 0); },
               milvus::UnexpectedError) ||
        !Fails([&] { ByteBlockView bad(expected, 5, 0); },
               milvus::DataFormatBroken))
        return false;

    const auto old = EncodeByteBlock(missing, 5, 0);
    if (ByteBlockView(old, 5, 0).Find("")->positions ||
        !Fails([&] { ByteBlockView bad(old, 5, 0, uint64_t{28}); },
               milvus::DataFormatBroken))
        return false;

    for (size_t n = 0; n < expected.size(); ++n)
        if (!Fails(
                [&] {
                    ByteBlockView bad{
                        std::span(expected).first(n), 5, 0, uint64_t{28}};
                },
                milvus::DataFormatBroken))
            return false;

    for (size_t offset : {size_t{18}, size_t{28}, size_t{33}, size_t{41}}) {
        auto bad = expected;
        bad[offset] = 255;
        if (!Fails([&] { ByteBlockView invalid(bad, 5, 0, uint64_t{28}); },
                   milvus::DataFormatBroken))
            return false;
    }
    return true;
}

bool
RangesAndReferences() {
    const std::array<uint32_t, 3> documents{1, 3, 7};
    const std::array<uint64_t, 1> lengths{68};
    const auto postings =
        EncodePostingList(documents, std::span<const uint64_t>(lengths));
    for (size_t count : {1, 2, 511, 512}) {
        std::vector<std::string> keys;
        keys.reserve(count);
        for (size_t i = 0; i < count; ++i)
            keys.push_back(std::to_string(1000 + i));
        if (count > 2)
            keys.back() = std::string(70001, 'z');

        std::vector<ByteTermDescriptor> terms;
        terms.reserve(count);
        uint64_t position_bytes = 0;
        for (size_t i = 0; i < count; ++i) {
            if (i % 2)
                terms.push_back({keys[i],
                                 3,
                                 1,
                                 7,
                                 {0, postings.size()},
                                 Region{position_bytes, 68}});
            else
                terms.push_back(
                    {keys[i], 1, 4, 4, {0, 0}, Region{position_bytes, 28}});
            position_bytes += terms.back().positions->length;
        }

        const auto bytes =
            EncodeByteBlock(terms, 10, postings.size(), position_bytes);
        const std::array<ByteDictionaryBlock, 1> blocks{
            {{keys[0], {0, bytes.size()}}}};
        const auto directory = EncodeByteDirectory({10,
                                                    count,
                                                    bytes.size(),
                                                    postings.size(),
                                                    blocks,
                                                    ByteKeyType::Utf8,
                                                    position_bytes});
        if (ByteDirectoryView(directory).PositionBytes() != position_bytes)
            return false;

        std::pmr::string scratch, other_scratch;
        fail_allocation = true;
        try {
            ByteBlockView view(bytes, 10, postings.size(), position_bytes);
            view.ValidateUtf8(nullptr, scratch);
            auto cursor =
                ByteBlockView(bytes, 10, postings.size(), position_bytes)
                    .Select({});
            auto independent = cursor;
            for (const auto& term : terms) {
                const auto found = view.Find(term.key),
                           next = cursor.Next(scratch),
                           copy = independent.Next(other_scratch);
                if (!found || !next || !copy || !Same(*found, term) ||
                    !Same(*next, term) || !Same(*copy, term))
                    throw std::runtime_error("positioned lookup/range differs");
                if (term.document_frequency > 1) {
                    PostingCursor posting(postings,
                                          term.document_frequency,
                                          term.max_docid,
                                          term.positions->length);
                    for (auto document : documents)
                        if (posting.Next() != document)
                            throw std::runtime_error("posting differs");
                    if (posting.Next())
                        throw std::runtime_error("extra posting");
                }
            }
            if (cursor.Next(scratch) || independent.Next(other_scratch) ||
                view.Find("absent"))
                throw std::runtime_error("range EOF differs");

            auto bounded = view.Select(
                {avocet::RangeBound<std::string_view>{keys.front(), false},
                 avocet::RangeBound<std::string_view>{keys.back(), false}});
            for (size_t i = 1; i + 1 < count; ++i) {
                const auto term = bounded.Next(scratch);
                if (!term || !Same(*term, terms[i]))
                    throw std::runtime_error("bounded range differs");
            }
            if (bounded.Next(scratch))
                throw std::runtime_error("extra bounded result");
        } catch (...) {
            fail_allocation = false;
            throw;
        }
        fail_allocation = false;
    }
    return true;
}

bool
InvalidAndWide() {
    std::array<ByteTermDescriptor, 1> terms{
        {{"a", 1, 0, 0, {0, 0}, Region{UINT64_MAX - 28, 28}}}};
    const auto good = EncodeByteBlock(terms, 1, 0, UINT64_MAX);
    if (!Same(*ByteBlockView(good, 1, 0, UINT64_MAX).Find("a"), terms[0]))
        return false;

    terms[0].positions->length = 29;
    if (!Fails([&] { EncodeByteBlock(terms, 1, 0, UINT64_MAX); },
               milvus::UnexpectedError))
        return false;

    terms[0].positions = Region{0, 0};
    if (!Fails([&] { EncodeByteBlock(terms, 1, 0, uint64_t{28}); },
               milvus::UnexpectedError))
        return false;

    terms[0] = {"a", 2, 0, 1, {0, 11}, Region{0, 48}};
    if (!Fails([&] { EncodeByteBlock(terms, 2, 11, uint64_t{48}); },
               milvus::UnexpectedError))
        return false;

    terms[0].posting.length = 19;
    const auto external = EncodeByteBlock(terms, 2, 19, uint64_t{48});
    const auto record = PrefixByteKeysEncodedSize(external) + 4;
    for (const auto [offset, value] :
         std::array<std::pair<size_t, uint64_t>, 4>{{{record, UINT64_MAX},
                                                     {record + 17, 18},
                                                     {record + 33, 1},
                                                     {record + 41, 0}}}) {
        auto bad = external;
        Write(bad, offset, value, 8);
        if (!Fails([&] { ByteBlockView invalid(bad, 2, 19, uint64_t{48}); },
                   milvus::DataFormatBroken))
            return false;
    }

    constexpr uint64_t full_domain = uint64_t{1} << 32;
    constexpr uint64_t blocks = full_domain / 256;
    const auto min_posting =
        PostingListHeaderSize(full_domain, true) + 15 * blocks;
    constexpr auto min_positions = 20 * full_domain + 8 * blocks;
    terms[0] = {"a",
                full_domain,
                0,
                UINT32_MAX,
                {0, min_posting},
                Region{0, min_positions}};

    const auto wide =
        EncodeByteBlock(terms, full_domain, min_posting, min_positions);
    if (!Same(*ByteBlockView(wide, full_domain, min_posting, min_positions)
                   .Find("a"),
              terms[0]))
        return false;

    terms[0] = {"a", 1, 0, 0, {0, 0}, Region{0, 28}};
    const auto bytes = EncodeByteBlock(terms, 1, 0, uint64_t{28});

    std::mt19937_64 random(7721);
    for (size_t trial = 0; trial < 10000; ++trial) {
        auto changed = bytes;
        changed[random() % changed.size()] ^= 1u << (random() % 8);
        try {
            ByteBlockView view(changed, 1, 0, uint64_t{28});
            std::pmr::string scratch;
            const auto found = view.Select({}).Next(scratch);
            if (!found ||
                EncodeByteBlock(std::span(&*found, 1), 1, 0, uint64_t{28}) !=
                    changed)
                return false;
        } catch (const milvus::SegcoreError& e) {
            if (e.get_error_code() != milvus::DataFormatBroken &&
                e.get_error_code() != milvus::Unsupported)
                return false;
        }
    }

    fail_allocation = true;
    bool failed = false;
    try {
        EncodeByteBlock(terms, 1, 0, uint64_t{28});
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    fail_allocation = false;
    return failed && EncodeByteBlock(terms, 1, 0, uint64_t{28}) == bytes;
}
}  // namespace

TEST(AvocetPositionedByteBlock, Contracts) {
    try {
        if (!Fixed() || !RangesAndReferences() || !InvalidAndWide())
            throw std::runtime_error("positioned byte block contract failed");
    } catch (...) {
        fail_allocation = false;
        throw;
    }
}
