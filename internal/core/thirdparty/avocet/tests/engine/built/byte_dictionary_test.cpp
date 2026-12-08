// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "engine/built/byte_dictionary.h"
#include "posting/posting_list.h"
#include "common/OpContext.h"
#include <algorithm>
#include <iostream>
#include <map>
#include <new>
#include <random>
#include <set>
#include <string>
#include <type_traits>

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
static_assert(std::is_nothrow_move_constructible_v<ByteDictionary>);
static_assert(std::is_nothrow_move_assignable_v<ByteDictionary>);

struct Less {
    bool
    operator()(std::string_view a, std::string_view b) const {
        return std::lexicographical_compare(
            a.begin(), a.end(), b.begin(), b.end(), [](char x, char y) {
                return static_cast<unsigned char>(x) <
                       static_cast<unsigned char>(y);
            });
    }
};

using Oracle = std::map<std::string, std::set<uint32_t>, Less>;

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
Contains(const Range& r, std::string_view key) {
    return (!r.lower || Less{}(r.lower->value, key) ||
            (r.lower->inclusive && r.lower->value == key)) &&
           (!r.upper || Less{}(key, r.upper->value) ||
            (r.upper->inclusive && r.upper->value == key));
}

bool
Metadata(const ByteTermDescriptor& t,
         std::string_view key,
         const std::set<uint32_t>& docs) {
    return t.key == key && t.document_frequency == docs.size() &&
           t.min_docid == *docs.begin() && t.max_docid == *docs.rbegin();
}

bool
Documents(const ByteDictionary& dictionary,
          const ByteTermDescriptor& t,
          const std::set<uint32_t>& expected) {
    if (t.document_frequency == 1)
        return t.min_docid == *expected.begin() && t.posting.offset == 0 &&
               t.posting.length == 0;

    PostingCursor cursor{
        dictionary.PostingData().subspan(t.posting.offset, t.posting.length),
        t.document_frequency,
        t.max_docid};
    for (auto document : expected)
        if (cursor.Next() != document)
            return false;
    return !cursor.Next();
}

bool
CheckNarrowOffsets() {
    std::vector<std::string> owned;
    owned.reserve(512);
    std::vector<ByteKeyDocument> records;
    records.reserve(512);
    size_t payload = 0;
    for (uint32_t i = 0; i < 512; ++i) {
        owned.push_back(std::string{char(i >> 8), char(i)} +
                        std::string(i % 2, 'x'));
        payload += owned.back().size();
        records.push_back({owned.back(), i});
    }

    ByteDictionary dictionary(std::move(records), 512);
    if (PrefixByteKeysEncodedSize(dictionary.DictionaryData()) !=
        8 + 2 * 513 + payload) {
        std::cerr << "small variable keys still use 32-bit offsets\n";
        return false;
    }
    if (dictionary.DirectoryData()[8] != 7)
        return false;

    auto legacy = std::vector<uint8_t>(dictionary.DirectoryData().begin(),
                                       dictionary.DirectoryData().end());
    legacy[8] = 5;
    if (!Fails(
            [&] {
                ByteDictionaryView view(legacy,
                                        dictionary.DictionaryData(),
                                        dictionary.PostingData(),
                                        {},
                                        ByteKeyType::Bytes);
            },
            milvus::DataFormatBroken))
        return false;

    for (size_t i = 0; i < owned.size(); ++i) {
        const auto term = dictionary.Find(owned[i]);
        if (!term || !Documents(dictionary, *term, {uint32_t(i)}))
            return false;
    }
    return true;
}

bool
CheckBasic() {
    ByteDictionary d({{"b", 0}, {"a", 2}, {"a", 0}, {"a", 2}, {"", 3}}, 5);
    if (d.DocumentCount() != 5 || d.TermCount() != 3 || d.Find("absent"))
        return false;
    auto a = d.Find("a"), b = d.Find("b"), empty = d.Find("");
    if (!a || !b || !empty || !Documents(d, *a, {0, 2}) ||
        !Documents(d, *b, {0}) || !Documents(d, *empty, {3}))
        return false;

    const ByteDictionary none({}, 7);
    const ByteDirectoryView meta(none.DirectoryData());
    return none.DocumentCount() == 7 && none.TermCount() == 0 &&
           !none.Find("") && !none.Select({}).Next() &&
           none.DictionaryData().empty() && none.PostingData().empty() &&
           meta.BlockCount() == 0;
}

bool
CheckCapsAndRanges() {
    Oracle oracle;
    for (uint32_t i = 0; i < 2051; ++i) {
        std::string key = "key-";
        key.push_back(static_cast<char>(i >> 8));
        key.push_back(static_cast<char>(i));
        oracle[key].insert(i % 97);
        oracle[key].insert((i * 17) % 20003);
    }
    oracle[""].insert(19);
    oracle[std::string(1, '\0')].insert(0);
    oracle[std::string("\0\xff", 2)].insert(0);
    oracle["中文"].insert(2);
    for (uint32_t i = 0; i < 20000; ++i) oracle["shared"].insert(i);

    std::vector<ByteKeyDocument> records;
    for (const auto& [key, docs] : oracle)
        for (auto document : docs) {
            records.push_back({key, document});
            records.push_back({key, document});
        }

    std::mt19937 random(71342);
    std::shuffle(records.begin(), records.end(), random);
    std::vector<std::string_view> keys;
    for (const auto& [key, docs] : oracle) keys.push_back(key);

    std::vector<Range> ranges{{},
                              {Bound{""}, Bound{""}},
                              {{}, Bound{"", false}},
                              {Bound{"zz"}, Bound{"aa"}},
                              {Bound{"missing"}, Bound{"shared", false}}};
    for (size_t i = 0; i < 300; ++i) {
        Range range;
        if (i % 4 != 0)
            range.lower =
                Bound{keys[random() % keys.size()], bool(random() % 2)};
        if (i % 4 != 1)
            range.upper =
                Bound{keys[random() % keys.size()], bool(random() % 2)};
        ranges.push_back(range);
    }

    size_t previous_blocks = SIZE_MAX;
    for (size_t cap : {64, 1024, 1024 * 1024}) {
        const ByteDictionary d(records, 20003, cap);
        const ByteDirectoryView directory(d.DirectoryData());
        if (d.DocumentCount() != 20003 || d.TermCount() != oracle.size() ||
            directory.BlockCount() >= previous_blocks)
            return false;
        previous_blocks = directory.BlockCount();

        NoAllocation guard;
        size_t terms = 0;
        for (size_t i = 0; i < directory.BlockCount(); ++i) {
            const auto ref = directory.Block(i);
            if (ref.region.length > cap)
                return false;
            const ByteBlockView block{d.DictionaryData().subspan(
                                          ref.region.offset, ref.region.length),
                                      20003,
                                      d.PostingData().size()};
            if (block.CompareFirstKey(ref.first_key) != 0 ||
                block.TermCount() > 512)
                return false;
            terms += block.TermCount();
        }
        if (terms != oracle.size() || d.Find("nonexistent"))
            return false;

        for (const auto& [key, docs] : oracle) {
            const auto found = d.Find(key);
            if (!found || !Metadata(*found, key, docs) ||
                !Documents(d, *found, docs))
                return false;
        }

        for (const auto& range : ranges) {
            auto cursor = d.Select(range), copy = d.Select(range);
            for (const auto& [key, docs] : oracle) {
                if (!Contains(range, key))
                    continue;
                const auto t = cursor.Next(), other = copy.Next();
                if (!t || !other || !Metadata(*t, key, docs) ||
                    !Metadata(*other, key, docs))
                    return false;
            }
            if (cursor.Next() || copy.Next() || cursor.Next())
                return false;
        }
    }
    return true;
}

ByteDictionary
BuiltFromTemporary() {
    std::string a(70001, 'a'), z(70001, 'z');
    ByteDictionary d({{a, 0}, {z, 1}, {a, 2}}, 4);
    a.assign(a.size(), 'x');
    z.clear();
    return d;
}

bool
CheckOwnershipAndLimits() {
    auto dictionary = BuiltFromTemporary();
    ByteDictionary moved(std::move(dictionary));
    ByteDictionary assigned({}, 0);
    assigned = std::move(moved);
    const std::string a(70001, 'a'), z(70001, 'z');
    if (!assigned.Find(a) || !assigned.Find(z) ||
        !Documents(assigned, *assigned.Find(a), {0, 2}))
        return false;

    for (bool external : {false, true}) {
        const size_t overhead = external ? 53 : 33;
        const std::string key(128 - overhead, 'x'),
            too_large(129 - overhead, 'x');
        std::vector<ByteKeyDocument> records{{key, 0}};
        if (external)
            records.push_back({key, 1});
        const ByteDictionary exact(records, 2, 128);
        const ByteDirectoryView meta(exact.DirectoryData());

        // Partitioning keeps the raw bound; a fixed singleton saves two offsets.
        if (meta.Block(0).region.length != 120)
            return false;
        for (auto& record : records) record.key = too_large;
        if (!Fails([&] { ByteDictionary bad(records, 2, 128); },
                   milvus::Unsupported))
            return false;
    }

    const ByteDictionary minimal({{"", 0}}, 1, 33);
    if (minimal.DictionaryData().size() != 25 ||
        !Fails(
            [] {
                ByteDictionary over({{"", 0}, {"", 1}}, 2, 33);
            },
            milvus::Unsupported))
        return false;

    const ByteDictionary maximum({{"max", UINT32_MAX}}, uint64_t{1} << 32);
    return maximum.Find("max")->min_docid == UINT32_MAX &&
           maximum.PostingData().empty();
}

bool
CheckFailures() {
    if (!Fails([] { ByteDictionary d({}, uint64_t{1} << 33); },
               milvus::Unsupported) ||
        !Fails(
            [] {
                ByteDictionary d({{"x", 1}}, 1);
            },
            milvus::UnexpectedError) ||
        !Fails(
            [] {
                ByteDictionary d({{"x", 0}}, 0);
            },
            milvus::UnexpectedError))
        return false;
    for (size_t cap : {size_t{0}, size_t{32}, SIZE_MAX})
        if (!Fails([&] { ByteDictionary d({}, 0, cap); },
                   milvus::UnexpectedError))
            return false;

    folly::CancellationSource cancellation;
    cancellation.requestCancellation();
    milvus::OpContext context(cancellation.getToken());
    return Fails(
               [&] {
                   ByteDictionary d({{"x", 0}}, 1, 1024, &context);
               },
               milvus::FollyCancel) &&
           ByteDictionary({{"x", 0}}, 1).Find("x").has_value();
}
}  // namespace

TEST(AvocetByteDictionary, Contracts) {
    for (auto [name, check] : {std::pair<const char*, bool (*)()>{
                                   "narrow offsets", CheckNarrowOffsets},
                               {"basic", CheckBasic},
                               {"caps/ranges", CheckCapsAndRanges},
                               {"ownership/limits", CheckOwnershipAndLimits},
                               {"failures", CheckFailures}}) {
        if (!check()) {
            std::cerr << name << " failed\n";
            FAIL() << "contract check failed";
        }
    }
}
