// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "engine/built/int64_dictionary.h"
#include "dictionary/numeric/directory_format.h"

#include <algorithm>
#include <array>
#include <iostream>
#include <new>
#include <random>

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
using avocet::Range;
using avocet::RangeBound;
using namespace avocet::detail;

bool
Contains(const Range<int64_t>& range, int64_t key) {
    return (!range.lower || key > range.lower->value ||
            (key == range.lower->value && range.lower->inclusive)) &&
           (!range.upper || key < range.upper->value ||
            (key == range.upper->value && range.upper->inclusive));
}

bool
CheckMixedDescriptors() {
    const std::array<TermDescriptor, 4> terms{{{-5, 2, 0, 3, {0, 20}},
                                               {0, 1, 1, 1, {0, 0}},
                                               {9, 2, 1, 5, {20, 20}},
                                               {10, 1, 6, 6, {0, 0}}}};

    const auto bytes = EncodeInt64Block(terms, 7, 40);
    const Int64BlockView view(bytes, 7, 40);

    NoAllocation guard;
    auto cursor =
        view.Select({RangeBound<int64_t>{0}, RangeBound<int64_t>{10, false}});
    auto independent = cursor;
    const auto first = cursor.Next(), second = cursor.Next(),
               other = independent.Next();

    return first && first->key == 0 && first->document_frequency == 1 &&
           second && second->key == 9 && second->document_frequency == 2 &&
           second->min_docid == 1 && second->max_docid == 5 &&
           second->posting.offset == 20 && second->posting.length == 20 &&
           other && other->key == 0 && !cursor.Next();
}

bool
CheckRanges() {
    constexpr size_t count = 1025;
    std::vector<int64_t> keys(count);
    std::vector<KeyDocument> records;
    records.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        keys[i] = static_cast<int64_t>(i) * 3 - 1500;
        if (i == 0)
            keys[i] = INT64_MIN;
        if (i + 1 == count)
            keys[i] = INT64_MAX;
        records.push_back({keys[i], static_cast<uint32_t>(i)});
    }

    std::mt19937 random(79142);
    std::shuffle(records.begin(), records.end(), random);
    const Int64Dictionary dictionary(std::move(records), count + 1);

    std::vector<std::vector<uint8_t>> blocks;
    for (size_t first = 0; first < count; first += 512) {
        std::vector<TermDescriptor> terms;
        for (size_t i = first; i < std::min(first + 512, count); ++i)
            terms.push_back({keys[i],
                             1,
                             static_cast<uint32_t>(i),
                             static_cast<uint32_t>(i),
                             {0, 0}});
        blocks.push_back(EncodeInt64Block(terms, count + 1, 0));
    }

    std::vector<Range<int64_t>> ranges{
        {},
        {RangeBound<int64_t>{INT64_MIN, false},
         RangeBound<int64_t>{INT64_MAX, false}},
        {RangeBound<int64_t>{INT64_MIN}, RangeBound<int64_t>{INT64_MIN}},
        {RangeBound<int64_t>{INT64_MAX}, RangeBound<int64_t>{INT64_MAX}},
        {RangeBound<int64_t>{INT64_MAX, false}, {}},
        {{}, RangeBound<int64_t>{INT64_MIN, false}}};
    for (int64_t lower : {-1497, -1, 0, 1, 33, 34, 1572})
        for (int64_t upper : {-1497, -1, 0, 1, 33, 34, 1572})
            for (bool lower_inclusive : {false, true})
                for (bool upper_inclusive : {false, true})
                    ranges.push_back(
                        {RangeBound<int64_t>{lower, lower_inclusive},
                         RangeBound<int64_t>{upper, upper_inclusive}});

    for (const auto& range : ranges) {
        std::vector<bool> expected(count + 1), built(count + 1),
            encoded(count + 1);
        for (size_t i = 0; i < count; ++i)
            expected[i] = Contains(range, keys[i]);

        NoAllocation guard;
        auto cursor = dictionary.Select(range);
        while (auto posting = cursor.Next())
            while (auto doc = posting->Next()) built[*doc] = true;
        if (cursor.Next() || built != expected)
            return false;

        for (const auto& bytes : blocks) {
            const Int64BlockView view(bytes, count + 1, 0);
            auto selected = view.Select(range);
            std::optional<int64_t> previous;
            while (auto term = selected.Next()) {
                if (!Contains(range, term->key) ||
                    (previous && term->key <= *previous))
                    return false;
                previous = term->key;
                encoded[term->min_docid] = true;
            }
            if (selected.Next())
                return false;
        }
        if (encoded != expected)
            return false;
    }

    const Int64Dictionary empty({}, 7);
    return !empty.Select({}).Next();
}
}  // namespace

TEST(AvocetRangeCursor, Ranges) {
    ASSERT_TRUE(CheckRanges());
}

TEST(AvocetRangeCursor, MixedDescriptors) {
    ASSERT_TRUE(CheckMixedDescriptors());
}
