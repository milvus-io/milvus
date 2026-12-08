// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include "base/byte_codec.h"

#include "dictionary/bytes/byte_block.h"
#include "posting/posting_list.h"

#include <algorithm>
#include <array>
#include <iostream>
#include <new>
#include <random>
#include <stdexcept>
#include <string>

namespace {
thread_local bool reject_allocation = false;

struct NoAllocation {
    NoAllocation() {
        reject_allocation = true;
    }

    ~NoAllocation() {
        reject_allocation = false;
    }
};
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t bytes) {
    if (reject_allocation)
        throw std::bad_alloc();
    return __real__Znwm(bytes);
}

namespace {
using namespace avocet::detail;
using namespace std::literals;
using Range = avocet::Range<std::string_view>;
using Bound = avocet::RangeBound<std::string_view>;

template <class Action>
bool
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& error) {
        return error.get_error_code() == code;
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

int
Compare(std::string_view a, std::string_view b) {
    for (size_t i = 0; i < std::min(a.size(), b.size()); ++i) {
        const auto x = static_cast<unsigned char>(a[i]),
                   y = static_cast<unsigned char>(b[i]);
        if (x != y)
            return x < y ? -1 : 1;
    }
    return a.size() == b.size() ? 0 : (a.size() < b.size() ? -1 : 1);
}

bool
Contains(const Range& range, std::string_view key) {
    return (!range.lower || Compare(key, range.lower->value) > 0 ||
            (range.lower->inclusive && key == range.lower->value)) &&
           (!range.upper || Compare(key, range.upper->value) < 0 ||
            (range.upper->inclusive && key == range.upper->value));
}

const std::array<ByteTermDescriptor, 1> kSingleton{{{"", 1, 4, 4, {0, 0}}}};
const std::vector<uint8_t> kSingletonBytes{
    1, 0, 1,  0, 0, 0, 0, 0,  // Key-column header.
    0, 0, 0,  0, 0, 0, 0, 0,  // Empty key offsets.
    0, 0, 13, 0,              // Descriptor offsets.
    1, 0, 0,  0, 0, 0, 0, 0, 1, 4, 0, 0, 0};

bool
CheckNarrowOffsets() {
    const std::array<std::string_view, 3> keys{"a", "bb", "ccc"};
    for (bool positioned : {false, true}) {
        const auto positions =
            positioned ? std::optional<uint64_t>(84) : std::nullopt;
        std::array<ByteTermDescriptor, 3> terms;
        for (size_t i = 0; i < terms.size(); ++i)
            terms[i] = {
                keys[i],
                1,
                uint32_t(i),
                uint32_t(i),
                {0, 0},
                positioned ? std::optional(Region{28 * i, 28}) : std::nullopt};

        const auto bytes =
            EncodeByteBlock(terms, 3, 0, positions, true, true, true);
        if (bytes[0] != 4 ||
            !Fails(
                [&] {
                    ByteBlockView rejected(
                        bytes, 3, 0, positions, true, true, false);
                },
                milvus::DataFormatBroken))
            return false;

        const ByteBlockView view(bytes, 3, 0, positions);
        std::pmr::string scratch;
        scratch.reserve(8);
        NoAllocation guard;

        auto cursor = view.Select({});
        for (const auto& expected : terms) {
            auto actual = cursor.Next(scratch), found = view.Find(expected.key);
            if (!actual || !found || !Same(*actual, expected) ||
                !Same(*found, expected))
                return false;
        }
        if (cursor.Next(scratch))
            return false;
    }
    return true;
}

bool
CheckFixed() {
    if (EncodeByteBlock(kSingleton, 5, 0) != kSingletonBytes)
        return false;

    std::pmr::string scratch;
    NoAllocation guard;
    const ByteBlockView view(kSingletonBytes, 5, 0);
    auto found = view.Find("");
    auto cursor = view.Select({});
    auto next = cursor.Next(scratch);

    return view.TermCount() == 1 && view.CompareFirstKey("") == 0 &&
           view.CompareLastKey("") == 0 && found &&
           Same(*found, kSingleton[0]) && !view.Find("\0"sv) && next &&
           Same(*next, kSingleton[0]) && !cursor.Next(scratch) &&
           !cursor.Next(scratch);
}

// Filtering preserves cursor order and mixed posting-only advancement across encodings.
bool
CheckFiltered() {
    const std::array<std::string_view, 4> keys{
        "prefix-a", "prefix-b", "prefix-c", "prefix-d"};
    for (bool compact : {false, true})
        for (bool positioned : {false, true}) {
            const auto position_bytes =
                positioned ? std::optional<uint64_t>(112) : std::nullopt;
            std::array<ByteTermDescriptor, 4> terms;
            for (size_t i = 0; i < terms.size(); ++i)
                terms[i] = {keys[i],
                            1,
                            static_cast<uint32_t>(i),
                            static_cast<uint32_t>(i),
                            {0, 0},
                            positioned ? std::optional(Region{28 * i, 28})
                                       : std::nullopt};

            const auto bytes =
                EncodeByteBlock(terms, 4, 0, position_bytes, compact);
            const ByteBlockView view(bytes, 4, 0, position_bytes);
            if (view.HasCompactDescriptors() != compact)
                return false;

            std::pmr::string scratch;
            scratch.reserve(64);
            const KeyFilter select = [](auto key) {
                return key == "prefix-a" || key == "prefix-d";
            };

            auto cursor = view.Select({});
            const auto first = cursor.Next(scratch, select);
            if (!first || !Same(*first, terms[0]))
                return false;
            if (cursor.NextPosting()->max_docid != 1)
                return false;
            const auto last = cursor.Next(scratch, select);
            if (!last || !Same(*last, terms[3]) ||
                cursor.Next(scratch, select) || cursor.NextPosting())
                return false;

            auto bounded =
                view.Select({Bound{keys[1], false}, Bound{keys[3], true}});
            const auto selected = bounded.Next(scratch, select);
            if (!selected || !Same(*selected, terms[3]) ||
                bounded.Next(scratch, select))
                return false;

            auto rejected = view.Select({});
            const KeyFilter reject = [](auto) { return false; };
            {
                NoAllocation guard;
                if (rejected.Next(scratch, reject) || rejected.NextPosting())
                    return false;
            }

            auto failed = view.Select({});
            bool threw = false;
            try {
                failed.Next(scratch, [](auto) -> bool {
                    throw std::runtime_error("predicate failure");
                });
            } catch (const std::runtime_error&) {
                threw = true;
            }
            if (!threw || view.Select({}).NextPosting()->max_docid != 0)
                return false;
        }
    return true;
}

// The predicate excludes whole binary prefixes, including NUL and the final 0xff group.
bool
CheckPrefixSkipping() {
    std::vector<std::string> keys;
    keys.reserve(512);
    for (const unsigned prefix : {0U, 1U, 97U, 255U})
        for (unsigned suffix = 0; suffix < 128; ++suffix)
            keys.push_back(std::string{static_cast<char>(prefix),
                                       static_cast<char>(suffix)});

    for (bool compact : {false, true})
        for (bool positioned : {false, true}) {
            const auto position_bytes =
                positioned ? std::optional<uint64_t>(512 * 28) : std::nullopt;
            std::vector<ByteTermDescriptor> terms;
            terms.reserve(keys.size());
            for (size_t i = 0; i < keys.size(); ++i)
                terms.push_back({keys[i],
                                 1,
                                 static_cast<uint32_t>(i),
                                 static_cast<uint32_t>(i),
                                 {0, 0},
                                 positioned ? std::optional(Region{28 * i, 28})
                                            : std::nullopt});

            const auto bytes =
                EncodeByteBlock(terms, 512, 0, position_bytes, compact, true);
            const ByteBlockView view(bytes, 512, 0, position_bytes);

            for (const auto range :
                 {Range{},
                  Range{Bound{keys[5], true}, Bound{keys[500], false}}}) {
                auto cursor = view.Select(range);
                std::pmr::string scratch;
                scratch.reserve(64);
                size_t calls = 0, accepted = 0;
                const KeyFilter filter = [&](std::string_view key) {
                    ++calls;
                    const bool match = key[0] == 1 || key[0] == 97;
                    return KeyFilterResult{match, match ? 0U : 1U};
                };
                {
                    NoAllocation guard;
                    while (const auto term = cursor.Next(scratch, filter)) {
                        if (!cursor.RejectedPrefix().empty())
                            return false;
                        if (!Same(*term, terms[128 + accepted]))
                            return false;
                        ++accepted;
                    }
                }
                if (accepted != 256 || calls != 258 || cursor.NextPosting()) {
                    std::cerr
                        << "prefix filter did not skip rejected keys: " << calls
                        << '\n';
                    return false;
                }
            }
        }
    return true;
}

bool
CheckSharedPrefixSkipping() {
    for (const auto prefix :
         {""sv, "shared-prefix/"sv, "\0\xff/shared/"sv, "路径/\xe4\xb8"sv}) {
        for (bool fixed : {false, true}) {
            std::vector<std::string> keys;
            for (unsigned i = 0; i < 16; ++i)
                keys.push_back(std::string(prefix) + char(0x80 + i / 4) +
                               std::string(fixed ? 1 : 1 + i % 4, char(i % 4)));

            std::vector<ByteTermDescriptor> terms;
            for (size_t i = 0; i < keys.size(); ++i)
                terms.push_back({keys[i],
                                 1,
                                 static_cast<uint32_t>(i),
                                 static_cast<uint32_t>(i),
                                 {0, 0},
                                 std::nullopt});

            const auto bytes =
                EncodeByteBlock(terms, 16, 0, std::nullopt, true, fixed);
            const ByteBlockView view(bytes, 16, 0);

            for (const auto length : {size_t{0},
                                      size_t{1},
                                      prefix.size(),
                                      prefix.size() + 1,
                                      SIZE_MAX}) {
                for (const auto bounds : {std::pair{size_t{0}, size_t{16}},
                                          std::pair{size_t{2}, size_t{11}}}) {
                    const auto [begin, end] = bounds;
                    std::vector<size_t> expected;
                    for (size_t i = begin; i < end;) {
                        expected.push_back(i);
                        const auto rejected =
                            std::string_view(keys[i++]).substr(0, length);
                        if (length)
                            while (i < end && keys[i].starts_with(rejected))
                                ++i;
                    }
                    auto cursor = view.Select(
                        {Bound{keys[begin], true}, Bound{keys[end - 1], true}});
                    size_t calls = 0;
                    bool same = true;
                    const KeyFilter reject = [&](std::string_view key) {
                        same &= calls < expected.size() &&
                                key == keys[expected[calls]];
                        ++calls;
                        return KeyFilterResult{false, length};
                    };
                    std::pmr::string scratch;
                    scratch.reserve(keys.back().size());
                    NoAllocation guard;
                    if (cursor.Next(scratch, reject) || !same ||
                        calls != expected.size() || cursor.NextPosting())
                        return false;
                    if (cursor.RejectedPrefix() !=
                        std::string_view(keys[expected.back()])
                            .substr(0, length))
                        return false;
                    if (cursor.Next(scratch, reject) ||
                        !cursor.RejectedPrefix().empty())
                        return false;
                }
            }
        }
    }
    return true;
}

bool
CheckCompactFixed() {
    const std::array<std::string_view, 8> keys{
        "a", "b", "c", "d", "e", "f", "g", "h"};
    for (bool positioned : {false, true}) {
        const auto positions =
            positioned ? std::optional<uint64_t>(224) : std::nullopt;
        std::array<ByteTermDescriptor, 8> terms;
        for (size_t i = 0; i < keys.size(); ++i)
            terms[i] = {
                keys[i],
                1,
                7,
                7,
                {0, 0},
                positioned ? std::optional(Region{28 * i, 28}) : std::nullopt};

        auto bytes = EncodePrefixByteKeys(keys);
        bytes.push_back(255);
        bytes.push_back(255);
        const auto descriptors = bytes.size();
        bytes.resize(descriptors + 45, 0);
        bytes[descriptors + 9] =
            7;  // All five columns are constant; docID is 7.
        if (positioned)
            for (size_t i = 0; i < keys.size(); ++i) {
                byte_codec::Append(bytes, 28 * i, 8);
                byte_codec::Append(bytes, 28, 8);
            }

        if (EncodeByteBlock(terms, 8, 0, positions, true) != bytes ||
            EncodeByteBlock(terms, 8, 0, positions).size() <= bytes.size())
            return false;
        try {
            const ByteBlockView view(bytes, 8, 0, positions);
            NoAllocation guard;
            const ByteBlockView allocation_free(bytes, 8, 0, positions);
            if (!view.HasCompactDescriptors() ||
                !allocation_free.HasCompactDescriptors())
                return false;
            auto cursor = view.Select({});
            std::pmr::string scratch;
            for (size_t i = 0; i < keys.size(); ++i) {
                const auto point = view.Find(keys[i]),
                           term = cursor.Next(scratch);
                if (!point || !term || !Same(*point, terms[i]) ||
                    !Same(*term, terms[i]))
                    return false;
            }
            if (cursor.Next(scratch) || view.Find("missing"))
                return false;
        } catch (const std::exception& error) {
            std::cerr << error.what() << '\n';
            return false;
        }

        for (size_t n = 0; n < bytes.size(); ++n)
            if (!Fails(
                    [&] {
                        ByteBlockView truncated{
                            std::span(bytes).first(n), 8, 0, positions};
                    },
                    milvus::DataFormatBroken))
                return false;

        for (size_t field = 0; field < 5; ++field) {
            auto bad = bytes;
            bad[descriptors + 9 * field + 8] = 9;
            if (!Fails([&] { ByteBlockView invalid(bad, 8, 0, positions); },
                       milvus::DataFormatBroken))
                return false;
            bad = bytes;
            std::fill_n(bad.begin() + descriptors + 9 * field, 8, uint8_t{255});
            if (!Fails([&] { ByteBlockView invalid(bad, 8, 0, positions); },
                       milvus::DataFormatBroken))
                return false;
        }

        if (positioned) {
            auto bad = bytes;
            bad.back() = 255;
            if (!Fails([&] { ByteBlockView invalid(bad, 8, 0, positions); },
                       milvus::DataFormatBroken))
                return false;
            auto invalid = terms;
            invalid.back().positions->length = 0;
            if (!Fails([&] { EncodeByteBlock(invalid, 8, 0, positions, true); },
                       milvus::UnexpectedError))
                return false;
        }

        std::mt19937 random(7721 + positioned);
        for (unsigned mutation = 0; mutation < 10000; ++mutation) {
            auto changed = bytes;
            changed[random() % changed.size()] ^= uint8_t(1u << (random() % 8));
            try {
                const ByteBlockView view(changed, 8, 0, positions);
                std::vector<ByteTermDescriptor> decoded;
                decoded.reserve(view.TermCount());
                std::pmr::string scratch;
                auto cursor = view.Select({});
                while (auto term = cursor.Next(scratch))
                    decoded.push_back(*term);
                if (EncodeByteBlock(decoded,
                                    8,
                                    0,
                                    positions,
                                    view.HasCompactDescriptors()) != changed)
                    return false;
            } catch (const milvus::SegcoreError& error) {
                if (error.get_error_code() != milvus::DataFormatBroken &&
                    error.get_error_code() != milvus::Unsupported)
                    return false;
            }
        }
    }
    return EncodeByteBlock(kSingleton, 5, 0, std::nullopt, true) ==
           kSingletonBytes;
}

bool
CheckCompactPositions() {
    const std::array<uint32_t, 3> documents{1, 3, 7};
    const std::array<uint64_t, 1> lengths{68};
    const auto postings =
        EncodePostingList(documents, std::span<const uint64_t>(lengths));
    for (size_t count : {4, 31, 512}) {
        std::vector<std::string> keys;
        std::vector<ByteTermDescriptor> terms;
        keys.reserve(count);
        terms.reserve(count);
        uint64_t position_bytes = 0;
        for (size_t i = 0; i < count; ++i) {
            keys.push_back("term" + std::to_string(1000 + i));
            if (i % 2)
                terms.push_back({keys.back(),
                                 3,
                                 1,
                                 7,
                                 {0, postings.size()},
                                 Region{position_bytes, 68}});
            else
                terms.push_back(
                    {keys.back(), 1, 4, 4, {0, 0}, Region{position_bytes, 28}});
            position_bytes += terms.back().positions->length;
        }

        const auto bytes =
            EncodeByteBlock(terms, 10, postings.size(), position_bytes, true);
        if (bytes.size() >=
            EncodeByteBlock(terms, 10, postings.size(), position_bytes).size())
            return false;

        std::pmr::string scratch;
        scratch.reserve(32);
        {
            NoAllocation guard;
            const ByteBlockView view(
                bytes, 10, postings.size(), position_bytes);
            if (!view.HasCompactDescriptors())
                return false;
            auto cursor =
                ByteBlockView(bytes, 10, postings.size(), position_bytes)
                    .Select({});
            auto independent = cursor;
            for (size_t i = 0; i < count; ++i) {
                const auto ordinal = (i * 17) % count;
                const auto point = view.Find(keys[ordinal]);
                const auto next = cursor.Next(scratch);
                auto posting = independent.NextPosting();
                if (!point || !next || !posting ||
                    !Same(*point, terms[ordinal]) || !Same(*next, terms[i]))
                    return false;
                posting->key = terms[i].key;
                if (!Same(*posting, terms[i]))
                    return false;
            }
            if (cursor.Next(scratch) || independent.NextPosting())
                return false;
        }

        auto bad = bytes;
        std::fill_n(bad.end() - 8, 8, uint8_t{0});
        if (!Fails(
                [&] {
                    ByteBlockView invalid(
                        bad, 10, postings.size(), position_bytes);
                },
                milvus::DataFormatBroken))
            return false;
    }
    return true;
}

bool
CheckPostingsAndRanges() {
    const std::vector<uint32_t> small{1, 3, 7};
    std::vector<uint32_t> large(700);
    for (size_t i = 0; i < large.size(); ++i) large[i] = i * 3;

    auto postings = EncodePostingList(small);
    const auto split = postings.size();
    const auto encoded_large = EncodePostingList(large);
    postings.insert(postings.end(), encoded_large.begin(), encoded_large.end());

    std::mt19937 random(0x42595445);
    for (bool compact : {false, true})
        for (size_t count : {1, 2, 511, 512}) {
            std::vector<std::string> keys(count);
            for (size_t i = 1; i < count; ++i) {
                keys[i] = "k";
                keys[i].push_back(static_cast<char>(i >> 8));
                keys[i].push_back(static_cast<char>(i));
            }
            if (count > 2)
                keys.back() = std::string(70001, 'z');

            std::vector<ByteTermDescriptor> terms;
            terms.reserve(count);
            for (size_t i = 0; i < count; ++i) {
                if (i % 3 == 0)
                    terms.push_back({keys[i], 1, 9, 9, {0, 0}});
                else if (i % 3 == 1)
                    terms.push_back({keys[i],
                                     small.size(),
                                     small.front(),
                                     small.back(),
                                     {0, split}});
                else
                    terms.push_back({keys[i],
                                     large.size(),
                                     large.front(),
                                     large.back(),
                                     {split, encoded_large.size()}});
            }

            const auto bytes = EncodeByteBlock(
                terms, 10000, postings.size(), std::nullopt, compact);

            std::vector<Range> ranges{{},
                                      {Bound{""}, Bound{""}},
                                      {Bound{"", false}, {}},
                                      {Bound{"z"}, Bound{"a"}},
                                      {{}, Bound{"\xff"sv, false}}};
            ranges.reserve(505);
            for (size_t i = 0; i < 500; ++i) {
                Range range;
                if (i % 4 != 0)
                    range.lower =
                        Bound{keys[random() % count], bool(random() % 2)};
                if (i % 4 != 1)
                    range.upper =
                        Bound{keys[random() % count], bool(random() % 2)};
                ranges.push_back(range);
            }

            std::pmr::string scratch, other_scratch;
            NoAllocation guard;
            const ByteBlockView view(bytes, 10000, postings.size());
            if (view.TermCount() != count ||
                view.CompareFirstKey(keys.front()) != 0 ||
                view.CompareLastKey(keys.back()) != 0 || view.Find("absent"))
                return false;

            for (size_t i = 0; i < count; ++i) {
                const auto found = view.Find(keys[i]);
                if (!found || !Same(*found, terms[i]))
                    return false;
                if (i % 3 == 0)
                    continue;
                PostingCursor docs{
                    std::span(postings).subspan(found->posting.offset,
                                                found->posting.length),
                    found->document_frequency,
                    found->max_docid};
                for (auto expected : i % 3 == 1 ? small : large)
                    if (docs.Next() != expected)
                        return false;
                if (docs.Next())
                    return false;
            }

            for (const auto& range : ranges) {
                // The source view object may die; the returned cursor borrows bytes.
                auto cursor =
                    ByteBlockView(bytes, 10000, postings.size()).Select(range);
                auto independent = cursor;
                for (const auto& term : terms) {
                    if (!Contains(range, term.key))
                        continue;
                    const auto next = cursor.Next(scratch),
                               other = independent.Next(other_scratch);
                    if (!next || !other || !Same(*next, term) ||
                        !Same(*other, term))
                        return false;
                }
                if (cursor.Next(scratch) || independent.Next(other_scratch) ||
                    cursor.Next(scratch))
                    return false;
            }
        }

    auto corrupt = postings;
    corrupt[0] = 2;  // DF=3 requires one block, not two.
    return Fails(
        [&] {
            PostingCursor cursor{
                std::span(corrupt).first(split), small.size(), small.back()};
        },
        milvus::DataFormatBroken);
}

bool
CheckMalformed() {
    for (size_t length = 0; length < kSingletonBytes.size(); ++length)
        if (!Fails(
                [&] {
                    ByteBlockView view{
                        std::span(kSingletonBytes).first(length), 5, 0};
                },
                milvus::DataFormatBroken))
            return false;

    for (size_t offset : {16, 18, 20, 28, 29}) {
        auto bytes = kSingletonBytes;
        bytes[offset] = 255;
        if (!Fails([&] { ByteBlockView view(bytes, 5, 0); },
                   milvus::DataFormatBroken))
            return false;
    }

    auto trailing = kSingletonBytes;
    trailing.push_back(0);
    if (!Fails([&] { ByteBlockView view(trailing, 5, 0); },
               milvus::DataFormatBroken))
        return false;

    const std::array<ByteTermDescriptor, 1> external{{{"x", 2, 0, 3, {0, 20}}}};
    const auto valid = EncodeByteBlock(external, 5, 20);

    // Record begins after the 17-byte key column and 4-byte offset table.
    for (size_t offset : {21, 29, 30, 38, 46, 50}) {
        auto bytes = valid;
        bytes[offset] = 255;
        if (!Fails([&] { ByteBlockView view(bytes, 5, 20); },
                   milvus::DataFormatBroken))
            return false;
    }

    auto unknown = valid;
    unknown[0] = 99;
    if (!Fails([&] { ByteBlockView view(unknown, 5, 20); },
               milvus::Unsupported))
        return false;

    const auto empty = EncodeByteKeys({});
    if (!Fails([&] { ByteBlockView view(empty, 5, 0); },
               milvus::DataFormatBroken) ||
        !Fails([&] { EncodeByteBlock({}, 5, 0); }, milvus::UnexpectedError))
        return false;

    std::vector<ByteTermDescriptor> excessive(513, kSingleton[0]);
    if (!Fails([&] { EncodeByteBlock(excessive, 5, 0); },
               milvus::UnexpectedError))
        return false;

    for (int mutation = 0; mutation < 5; ++mutation) {
        auto bad = external;
        if (mutation == 0)
            bad[0].document_frequency = 0;
        if (mutation == 1)
            bad[0].min_docid = 4;
        if (mutation == 2)
            bad[0].max_docid = 5;
        if (mutation == 3)
            bad[0].posting.offset = UINT64_MAX;
        if (mutation == 4)
            bad[0].posting.length = 1;
        if (!Fails([&] { EncodeByteBlock(bad, 5, 20); },
                   milvus::UnexpectedError))
            return false;
    }
    return Fails([&] { ByteBlockView view(valid, uint64_t{1} << 33, 20); },
                 milvus::DataFormatBroken);
}

bool
CheckMutations() {
    const std::array<ByteTermDescriptor, 3> terms{{{"", 1, 4, 4, {0, 0}},
                                                   {"a", 2, 0, 3, {0, 20}},
                                                   {"b", 1, 2, 2, {0, 0}}}};

    const auto valid = EncodeByteBlock(terms, 5, 20);

    std::mt19937 random(912847);
    for (size_t i = 0; i < 10000; ++i) {
        auto bytes = valid;
        for (size_t j = 0; j <= i % 4; ++j)
            bytes[random() % bytes.size()] = random();
        try {
            const ByteBlockView view(bytes, 5, 20);
            std::pmr::string scratch;
            std::vector<ByteTermDescriptor> decoded;
            auto cursor = view.Select({});
            while (auto term = cursor.Next(scratch)) {
                const auto found = view.Find(term->key);
                if (!found || !Same(*found, *term))
                    return false;
                decoded.push_back(*term);
            }
            if (decoded.size() != view.TermCount() ||
                EncodeByteBlock(decoded, 5, 20) != bytes)
                return false;
        } catch (const milvus::SegcoreError& error) {
            if (error.get_error_code() != milvus::DataFormatBroken &&
                error.get_error_code() != milvus::Unsupported)
                return false;
        }
    }
    return true;
}
}  // namespace

TEST(AvocetByteBlock, Contracts) {
    for (auto [name, check] :
         {std::pair<const char*, bool (*)()>{"fixed", CheckFixed},
          {"narrow offsets", CheckNarrowOffsets},
          {"compact fixed", CheckCompactFixed},
          {"filtered", CheckFiltered},
          {"prefix skipping", CheckPrefixSkipping},
          {"shared prefix skipping", CheckSharedPrefixSkipping},
          {"compact positions", CheckCompactPositions},
          {"postings/ranges", CheckPostingsAndRanges},
          {"malformed", CheckMalformed},
          {"mutations", CheckMutations}}) {
        if (!check()) {
            std::cerr << name << " failed\n";
            FAIL() << "contract check failed";
        }
    }
}
