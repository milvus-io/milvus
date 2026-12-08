// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include "engine/built/int64_dictionary.h"

#include <algorithm>
#include <cstdint>
#include <iostream>
#include <limits>
#include <map>
#include <new>
#include <random>
#include <set>
#include <span>
#include <vector>

#include "common/EasyAssert.h"
#include "common/OpContext.h"

namespace {
thread_local bool track_allocations = false;
thread_local size_t allocations = 0;
thread_local folly::CancellationSource* cancel_next = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (track_allocations)
        ++allocations;
    auto* result = __real__Znwm(size);
    if (cancel_next) {
        auto* source = cancel_next;
        cancel_next = nullptr;
        source->requestCancellation();
    }
    return result;
}

namespace {
using avocet::detail::Int64Dictionary;
using avocet::detail::KeyDocument;

bool
CheckCancellation() {
    for (bool during_build : {false, true}) {
        std::vector<KeyDocument> records{{7, 0}, {7, 1}};
        folly::CancellationSource cancel;
        milvus::OpContext context(cancel.getToken());
        if (during_build)
            cancel_next = &cancel;
        else
            cancel.requestCancellation();

        try {
            Int64Dictionary dictionary(
                std::move(records),
                2,
                avocet::detail::NumericKeyType::Int64,
                avocet::detail::DictionaryKind::InlineResident,
                &context);
        } catch (const milvus::SegcoreError& e) {
            cancel_next = nullptr;
            if (e.get_error_code() == milvus::FollyCancel)
                continue;
            return false;
        }
        cancel_next = nullptr;
        std::cerr << "inline numeric construction ignored cancellation\n";
        return false;
    }
    return true;
}

bool
Equals(std::optional<avocet::detail::PostingCursor> actual,
       const std::vector<uint32_t>& expected) {
    if (!actual) {
        return false;
    }
    for (const auto document : expected) {
        if (actual->Next() != document) {
            return false;
        }
    }
    return !actual->Next();
}

// Document coordinates include an empty document that produces no keys.
bool
CheckBasicLookup() {
    const Int64Dictionary dictionary({{2, 0}, {5, 1}, {2, 2}, {2, 0}}, 4);
    if (dictionary.DocumentCount() != 4 || dictionary.TermCount() != 2 ||
        !Equals(dictionary.Find(2), {0, 2}) ||
        !Equals(dictionary.Find(5), {1}) || dictionary.Find(3).has_value() ||
        dictionary.Find(1).has_value() || dictionary.Find(6).has_value()) {
        std::cerr
            << "dictionary lookup or document coordinates are incorrect\n";
        return false;
    }

    const Int64Dictionary empty({}, 7);
    return empty.DocumentCount() == 7 && empty.TermCount() == 0 &&
           !empty.Find(0);
}

// Query every term and gap across full blocks and the partial final block.
bool
CheckBlockBoundaries() {
    for (const size_t terms : {1, 511, 512, 513, 1024, 1025, 10000}) {
        std::vector<KeyDocument> records;
        records.reserve(terms * 3);
        std::map<int64_t, std::set<uint32_t>> reference;
        for (size_t i = 0; i < terms; ++i) {
            const int64_t key = static_cast<int64_t>(i) * 3 - 15000;
            const auto doc = static_cast<uint32_t>(i);
            records.push_back({key, doc});
            records.push_back({key, doc});
            records.push_back({key, 0});
            reference[key].insert(doc);
            reference[key].insert(0);
        }

        std::mt19937 random(42);
        std::shuffle(records.begin(), records.end(), random);
        const Int64Dictionary dictionary(std::move(records), terms + 3);
        if (dictionary.TermCount() != reference.size()) {
            return false;
        }
        for (const auto& [key, documents] : reference) {
            if (!Equals(dictionary.Find(key),
                        {documents.begin(), documents.end()}) ||
                dictionary.Find(key + 1).has_value()) {
                std::cerr << "block lookup mismatch: terms=" << terms
                          << " key=" << key << '\n';
                return false;
            }
        }
    }
    return true;
}

// Signed extremes must route without subtraction overflow or sentinel collisions.
bool
CheckExtremeKeys() {
    const auto lo = std::numeric_limits<int64_t>::min();
    const auto hi = std::numeric_limits<int64_t>::max();
    const auto last = std::numeric_limits<uint32_t>::max();
    const Int64Dictionary dictionary({{hi, last}, {lo, 0}, {0, 1}},
                                     uint64_t{last} + 1);
    return Equals(dictionary.Find(lo), {0}) &&
           Equals(dictionary.Find(hi), {last}) &&
           Equals(dictionary.Find(0), {1}) && !dictionary.Find(lo + 1) &&
           !dictionary.Find(hi - 1);
}

bool
CheckIndependentCursors() {
    std::vector<KeyDocument> records;
    records.reserve(20000);
    for (uint32_t i = 0; i < 20000; ++i) {
        records.push_back({7, i});
    }

    const Int64Dictionary dictionary(std::move(records), 20000);
    auto first = dictionary.Find(7);
    auto second = dictionary.Find(7);
    if (!first || !second)
        return false;

    const auto* first_doc = first->Seek(17000);
    if (!first_doc || *first_doc != 17000 || second->Next() != 0 ||
        first->Next() != 17001)
        return false;

    const auto* second_doc = second->Seek(8192);
    return second_doc && *second_doc == 8192 && first->Next() == 17002;
}

bool
CheckSingletonAllocations() {
    for (size_t repeats : {1, 3}) {
        std::vector<KeyDocument> records;
        records.reserve(1000 * repeats);
        for (uint32_t i = 0; i < 1000; ++i)
            for (size_t j = 0; j < repeats; ++j) records.push_back({i, i});

        allocations = 0;
        track_allocations = true;
        const Int64Dictionary dictionary(std::move(records), 1000);
        track_allocations = false;

        std::cout << "singleton repeats=" << repeats
                  << " allocations=" << allocations << '\n';
        if (allocations > 4) {
            std::cerr << "singleton build allocated per-term buffers: "
                      << allocations << '\n';
            return false;
        }
        for (uint32_t i = 0; i < 1000; ++i)
            if (!Equals(dictionary.Find(i), {i}))
                return false;
    }
    return true;
}

bool
CheckInvalidInput() {
    try {
        const Int64Dictionary dictionary({{3, 2}}, 2);
        std::cerr << "dictionary accepted an out-of-domain document\n";
        return false;
    } catch (const milvus::SegcoreError& error) {
        if (error.get_error_code() != milvus::UnexpectedError) {
            return false;
        }
    }

    try {
        const Int64Dictionary dictionary({}, (uint64_t{1} << 32) + 1);
        return false;
    } catch (const milvus::SegcoreError& error) {
        return error.get_error_code() == milvus::Unsupported;
    }
}
}  // namespace

TEST(AvocetInt64Dictionary, Contracts) {
    bool passed = CheckCancellation();
    passed = CheckSingletonAllocations() && passed;
    passed = CheckBasicLookup() && passed;
    passed = CheckBlockBoundaries() && passed;
    passed = CheckExtremeKeys() && passed;
    passed = CheckInvalidInput() && passed;
    passed = CheckIndependentCursors() && passed;
    ASSERT_TRUE((passed));
}
