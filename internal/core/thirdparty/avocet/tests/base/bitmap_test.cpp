// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include "base/bitmap.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <limits>
#include <random>
#include <vector>

#include "common/EasyAssert.h"
#include "common/OpContext.h"

namespace {
using avocet::BitmapView;
using avocet::ResultMode;
using avocet::detail::WriteBitmap;

// Compare bits rather than grouped masks; preserve initial bits and both guard words.
bool
CheckDocumentUnion() {
    avocet::detail::UnionDocuments({}, {});
    std::mt19937 random(41681);
    constexpr size_t domain = 65536;
    for (const size_t count : {0, 1, 2, 7, 8, 63, 64, 65, 255, 256}) {
        for (unsigned pattern = 0; pattern < 5; ++pattern) {
            std::vector<uint32_t> documents;
            documents.reserve(count);
            for (size_t i = 0; i < count; ++i) {
                const uint32_t doc = pattern == 0   ? 63 + i
                                     : pattern == 1 ? 64 * i + i % 64
                                     : pattern == 2 ? (i % 2 ? 65535 : 0)
                                     : pattern == 3 ? random() % domain
                                                    : domain - 1 - i;
                documents.push_back(doc);
            }

            std::vector<bool> matches(domain, false);
            for (const auto doc : documents) matches[doc] = true;
            for (const size_t batch : {1, 7, 64, 256}) {
                std::vector<uint64_t> output(domain / 64 + 2);
                for (auto& word : output)
                    word = (uint64_t{random()} << 32) | random();
                const auto before = output;
                const auto bitmap = std::span(output).subspan(1, domain / 64);

                avocet::detail::UnionDocuments({}, bitmap);
                for (size_t i = 0; i < documents.size(); i += batch)
                    avocet::detail::UnionDocuments(
                        std::span(documents).subspan(
                            i, std::min(batch, documents.size() - i)),
                        bitmap);

                if (output.front() != before.front() ||
                    output.back() != before.back())
                    return false;
                for (size_t bit = 0; bit < domain; ++bit) {
                    const bool expected =
                        matches[bit] ||
                        ((before[1 + bit / 64] >> (bit % 64)) & 1);
                    if (((bitmap[bit / 64] >> (bit % 64)) & 1) != expected) {
                        std::cerr << "document union mismatch: count=" << count
                                  << " pattern=" << pattern
                                  << " batch=" << batch << '\n';
                        return false;
                    }
                }
            }
        }
    }
    return true;
}

// Compare every destination bit, including the prefix, suffix and guard words.
bool
CheckWrites() {
    std::mt19937_64 random(20261115);
    for (const size_t size : {0,
                              1,
                              7,
                              8,
                              63,
                              64,
                              65,
                              127,
                              128,
                              129,
                              4097,
                              262143,
                              262144,
                              262145,
                              524287,
                              524288,
                              524289}) {
        for (const size_t offset : {0, 1, 7, 8, 31, 63, 64, 65, 129, 262144}) {
            for (const auto mode : {ResultMode::Overwrite,
                                    ResultMode::Intersect,
                                    ResultMode::Union}) {
                std::vector<uint64_t> result(size / 64 + (size % 64 != 0));
                for (auto& word : result) {
                    word = random();
                }
                std::vector<uint64_t> output((offset + size) / 64 + 3);
                for (auto& word : output) {
                    word = random();
                }
                const auto before = output;

                WriteBitmap(result, BitmapView{output, size, offset}, mode);

                for (size_t bit = 0; bit < output.size() * 64; ++bit) {
                    const bool old = (before[bit / 64] >> (bit % 64)) & 1;
                    bool expected = old;
                    if (bit >= offset && bit - offset < size) {
                        const auto relative = bit - offset;
                        const bool hit =
                            (result[relative / 64] >> (relative % 64)) & 1;
                        expected = mode == ResultMode::Overwrite   ? hit
                                   : mode == ResultMode::Intersect ? old && hit
                                                                   : old || hit;
                    }
                    const bool actual = (output[bit / 64] >> (bit % 64)) & 1;
                    if (actual != expected) {
                        std::cerr << "bitmap mismatch: size=" << size
                                  << " offset=" << offset << " bit=" << bit
                                  << '\n';
                        return false;
                    }
                }
            }
        }
    }
    return true;
}

// An already cancelled request cannot modify guards or any partial result.
bool
CheckCancelledWrites() {
    folly::CancellationSource cancellation;
    cancellation.requestCancellation();
    milvus::OpContext context(cancellation.getToken());
    for (const size_t size : {0, 1, 64, 262144, 262145, 524289}) {
        for (const size_t offset : {0, 1, 64, 65}) {
            for (const auto mode : {ResultMode::Overwrite,
                                    ResultMode::Intersect,
                                    ResultMode::Union}) {
                const std::vector<uint64_t> result(size / 64 + (size % 64 != 0),
                                                   0);
                std::vector<uint64_t> output((offset + size) / 64 + 3,
                                             ~uint64_t{0});
                const auto before = output;

                try {
                    WriteBitmap(result, {output, size, offset}, mode, &context);
                    return false;
                } catch (const milvus::SegcoreError& error) {
                    if (error.get_error_code() != milvus::FollyCancel ||
                        output != before)
                        return false;
                }
            }
        }
    }
    return true;
}

// Bad internal buffers/modes must fail before touching even empty results.
bool
CheckInvalidViews() {
    std::vector<uint64_t> output(2, ~uint64_t{0});
    const auto before = output;
    const std::vector<uint64_t> result(1, 0);
    for (const auto view : {
             BitmapView{output, 129, 0},
             BitmapView{output, 1, 128},
             BitmapView{output, 2, std::numeric_limits<size_t>::max()},
         }) {
        try {
            WriteBitmap(result, view, ResultMode::Overwrite);
            std::cerr << "invalid bitmap extent accepted\n";
            return false;
        } catch (const milvus::SegcoreError& error) {
            if (error.get_error_code() != milvus::UnexpectedError ||
                output != before) {
                return false;
            }
        }
    }

    try {
        WriteBitmap({}, BitmapView{output, 1}, ResultMode::Overwrite);
        return false;
    } catch (const milvus::SegcoreError& error) {
        if (error.get_error_code() != milvus::UnexpectedError ||
            output != before) {
            return false;
        }
    }

    try {
        WriteBitmap({}, BitmapView{{}, 0}, static_cast<ResultMode>(99));
        return false;
    } catch (const milvus::SegcoreError& error) {
        return error.get_error_code() == milvus::UnexpectedError;
    }
}
}  // namespace

TEST(AvocetBitmap, Writes) {
    ASSERT_TRUE(CheckWrites());
}

TEST(AvocetBitmap, InvalidViews) {
    ASSERT_TRUE(CheckInvalidViews());
}

TEST(AvocetBitmap, CancelledWrites) {
    ASSERT_TRUE(CheckCancelledWrites());
}

TEST(AvocetBitmap, DocumentUnion) {
    ASSERT_TRUE(CheckDocumentUnion());
}
