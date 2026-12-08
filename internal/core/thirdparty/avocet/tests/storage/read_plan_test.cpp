// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "storage/read_plan.h"

#include <algorithm>
#include <array>
#include <iostream>
#include <random>
#include <vector>
#include "common/EasyAssert.h"

namespace {
using avocet::detail::ByteRange;
using avocet::detail::ReadPlan;
using avocet::detail::SliceRange;

template <class A, class B>
bool
Equal(const A& a, const B& b) {
    return std::equal(a.begin(), a.end(), b.begin(), b.end());
}

template <class Action>
bool
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        return e.get_error_code() == code;
    }
    return false;
}

bool
CheckBoundaries() {
    const std::array<uint64_t, 3> sizes{34, 16, 0};
    const std::array<ByteRange, 7> requests{{{0, 31, 3},
                                             {0, 7, 2},
                                             {0, 9, 3},
                                             {1, 0, 16},
                                             {0, 7, 2},
                                             {0, 15, 1},
                                             {2, 0, 0}}};

    const ReadPlan plan(sizes, requests, 8);

    const std::array<ByteRange, 4> expected_bytes{
        {{0, 7, 5}, {0, 15, 1}, {0, 31, 3}, {1, 0, 16}}};
    const std::array<SliceRange, 3> expected_slices{
        {{0, 0, 2}, {0, 3, 2}, {1, 0, 2}}};
    return Equal(plan.Bytes(), expected_bytes) &&
           Equal(plan.Slices(), expected_slices) && plan.Covers({0, 7, 5}) &&
           plan.Covers({1, 0, 16}) && !plan.Covers({0, 12, 3}) &&
           !plan.Covers({0, 7, 9}) && !plan.Covers({0, 0, 1}) &&
           !plan.Covers({2, 0, 1}) && !plan.Covers({0, UINT64_MAX, 2}) &&
           !plan.Covers({0, 7, 0});
}

bool
CheckInvalidAndLarge() {
    const std::array<uint64_t, 2> sizes{10, 0};
    for (const auto range : {ByteRange{2, 0, 0},
                             {0, 11, 0},
                             {0, 10, 1},
                             {0, UINT64_MAX, 2},
                             {0, 1, UINT64_MAX}}) {
        if (!Fails([&] { ReadPlan p(sizes, std::span(&range, 1)); },
                   milvus::DataFormatBroken))
            return false;
    }
    if (!Fails([&] { ReadPlan p(sizes, {}, 0); }, milvus::UnexpectedError))
        return false;

    ReadPlan empty(sizes, {});
    if (!empty.Bytes().empty() || !empty.Slices().empty())
        return false;

    const std::array<uint64_t, 2> large_sizes{uint64_t{1} << 40, UINT64_MAX};
    const std::array<ByteRange, 2> large{
        {{0, 0, large_sizes[0]}, {1, UINT64_MAX - 9, 9}}};
    ReadPlan plan(large_sizes, large, 1);
    const std::array<SliceRange, 2> expected{
        {{0, 0, large_sizes[0]}, {1, UINT64_MAX - 9, 9}}};
    return plan.Bytes().size() == 2 && Equal(plan.Slices(), expected) &&
           plan.Covers(large[1]) && !plan.Covers({1, UINT64_MAX - 9, 10});
}

bool
CheckReference() {
    std::mt19937_64 random(0xa70ce7);
    const std::array<uint64_t, 3> sizes{71, 33, 0};
    for (size_t trial = 0; trial < 1000; ++trial) {
        const uint64_t width = 1 + random() % 25;
        std::array<std::vector<bool>, 3> reference;
        for (size_t entry = 0; entry < sizes.size(); ++entry)
            reference[entry].resize(sizes[entry], false);
        std::vector<ByteRange> requests;
        requests.reserve(30);
        for (size_t i = 0; i < 30; ++i) {
            const auto entry = random() % sizes.size();
            const auto offset = random() % (sizes[entry] + 1);
            const auto length = random() % (sizes[entry] - offset + 1);
            requests.push_back({entry, offset, length});
            for (size_t byte = offset; byte < offset + length; ++byte)
                reference[entry][byte] = true;
        }

        ReadPlan plan(sizes, requests, width);
        for (size_t entry = 0; entry < sizes.size(); ++entry) {
            for (size_t offset = 0; offset <= sizes[entry]; ++offset) {
                for (size_t length = 1; length <= sizes[entry] - offset;
                     ++length) {
                    bool expected = true;
                    for (size_t byte = offset; byte < offset + length; ++byte)
                        expected = expected && reference[entry][byte];
                    if (plan.Covers({entry, offset, length}) != expected)
                        return false;
                }
            }

            std::vector<bool> actual((sizes[entry] + width - 1) / width, false);
            for (const auto slice : plan.Slices()) {
                if (slice.entry != entry)
                    continue;
                for (size_t i = slice.first; i < slice.first + slice.count;
                     ++i) {
                    if (i >= actual.size() || actual[i])
                        return false;
                    actual[i] = true;
                }
            }

            for (size_t i = 0; i < actual.size(); ++i) {
                bool expected = false;
                for (size_t byte = i * width;
                     byte < std::min(sizes[entry], (i + 1) * width);
                     ++byte)
                    expected = expected || reference[entry][byte];
                if (actual[i] != expected)
                    return false;
            }
        }
    }
    return true;
}
}  // namespace

TEST(AvocetReadPlan, Boundaries) {
    ASSERT_TRUE(CheckBoundaries());
}

TEST(AvocetReadPlan, InvalidAndLarge) {
    ASSERT_TRUE(CheckInvalidAndLarge());
}

TEST(AvocetReadPlan, Reference) {
    ASSERT_TRUE(CheckReference());
}
