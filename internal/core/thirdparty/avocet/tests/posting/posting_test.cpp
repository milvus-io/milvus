// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include "posting/posting.h"

#include <cstdint>
#include <iostream>
#include <limits>
#include <random>
#include <set>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/OpContext.h"

namespace {
using avocet::detail::NormalizePosting;

// Repeated terms in one document must not produce repeated document matches.
bool
CheckCanonicalDocuments() {
    const auto result = NormalizePosting({4, 0, 4, 2, 0}, 5);
    if (result != std::vector<uint32_t>{0, 2, 4} ||
        !NormalizePosting({}, 0).empty()) {
        std::cerr << "posting is not a sorted document set\n";
        return false;
    }

    const auto last = std::numeric_limits<uint32_t>::max();
    if (NormalizePosting({last, 0, last}, uint64_t{last} + 1) !=
        std::vector<uint32_t>{0, last}) {
        std::cerr << "maximum docID was lost or used as an end sentinel\n";
        return false;
    }
    return true;
}

// A separate tree set provides the expected result without reusing sort/unique.
bool
CheckReferenceSets() {
    std::mt19937 random(0x41564f43);
    for (size_t size : {0, 1, 2, 255, 256, 257, 8192, 100000}) {
        std::vector<uint32_t> input;
        input.reserve(size);
        std::set<uint32_t> expected;
        for (size_t i = 0; i < size; ++i) {
            const uint32_t value = random() % 10000;
            input.push_back(value);
            expected.insert(value);
        }

        const auto result = NormalizePosting(std::move(input), 10000);
        if (result != std::vector<uint32_t>(expected.begin(), expected.end())) {
            std::cerr << "reference set mismatch at input size " << size
                      << '\n';
            return false;
        }
    }
    return true;
}

// These are engine-internal coordinates, not malformed user query values.
bool
CheckInvalidDomains() {
    for (const auto count : {uint64_t{0}, uint64_t{7}}) {
        try {
            (void)NormalizePosting({static_cast<uint32_t>(count)}, count);
            std::cerr << "out-of-domain docID accepted\n";
            return false;
        } catch (const milvus::SegcoreError& error) {
            if (error.get_error_code() != milvus::UnexpectedError) {
                std::cerr << "internal coordinate error lost its category\n";
                return false;
            }
        }
    }

    try {
        (void)NormalizePosting({}, (uint64_t{1} << 32) + 1);
        std::cerr << "unrepresentable document domain accepted\n";
        return false;
    } catch (const milvus::SegcoreError& error) {
        return error.get_error_code() == milvus::Unsupported;
    }
}
}  // namespace

TEST(AvocetPosting, Contracts) {
    folly::CancellationSource cancel;
    milvus::OpContext context(cancel.getToken());
    cancel.requestCancellation();

    try {
        NormalizePosting({3, 2, 3}, 4, &context);
        FAIL() << "contract check failed";
    } catch (const milvus::SegcoreError& e) {
        if (e.get_error_code() != milvus::FollyCancel)
            FAIL() << "contract check failed";
    }

    ASSERT_TRUE((CheckCanonicalDocuments() && CheckReferenceSets() &&
                 CheckInvalidDomains()));
}
