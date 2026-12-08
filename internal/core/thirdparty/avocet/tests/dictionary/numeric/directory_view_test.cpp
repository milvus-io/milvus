// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/numeric/directory_format.h"

#include <array>
#include <iostream>
#include <new>
#include "common/EasyAssert.h"
#include "common/OpContext.h"

namespace {
thread_local bool reject_allocation = false;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t bytes) {
    if (reject_allocation)
        throw std::bad_alloc();
    return __real__Znwm(bytes);
}

namespace {
using namespace avocet::detail;

bool
CheckLargeDirectory() {
    constexpr size_t count = 262144;
    IndexDirectory directory{1, count, count * 32, 0, {}};
    directory.blocks.reserve(count);
    for (size_t i = 0; i < count; ++i)
        directory.blocks.push_back(
            {static_cast<int64_t>(i) * 3 - 400000, {i * 32, 32}});

    const auto bytes = EncodeDirectory(directory);

    reject_allocation = true;
    try {
        const IndexDirectoryView view(bytes);
        bool ok = view.DocumentCount() == 1 && view.TermCount() == count &&
                  view.DictionaryBytes() == count * 32 &&
                  view.PostingBytes() == 0 && view.BlockCount() == count &&
                  !view.FindBlock(INT64_MIN) &&
                  view.FindBlock(INT64_MAX) == count - 1;
        for (size_t i = 0; i < count; ++i) {
            const auto block = view.Block(i);
            ok = ok && block.first_key == directory.blocks[i].first_key &&
                 block.region.offset == i * 32 && block.region.length == 32 &&
                 view.FindBlock(block.first_key) == i &&
                 view.FindBlock(block.first_key + 2) == i;
        }
        reject_allocation = false;
        return ok;
    } catch (...) {
        reject_allocation = false;
        std::cerr << "directory view allocated or rejected valid bytes\n";
        return false;
    }
}

bool
CheckCancellation() {
    const auto bytes = EncodeDirectory({1, 1, 32, 0, {{0, {0, 32}}}});
    folly::CancellationSource cancellation;
    cancellation.requestCancellation();
    milvus::OpContext context(cancellation.getToken());
    try {
        const IndexDirectoryView view(bytes, &context);
    } catch (const milvus::SegcoreError& error) {
        return error.get_error_code() == milvus::FollyCancel;
    }
    return false;
}

bool
CheckBounds() {
    const auto empty_bytes = EncodeDirectory({7, 0, 0, 0, {}});
    const IndexDirectoryView empty(empty_bytes);
    if (empty.BlockCount() != 0 || empty.DocumentCount() != 7 ||
        empty.FindBlock(0))
        return false;

    const auto bytes = EncodeDirectory(
        {1, 2, 64, 0, {{INT64_MIN, {0, 32}}, {INT64_MAX, {32, 32}}}});
    const IndexDirectoryView view(bytes);
    if (view.FindBlock(INT64_MIN) != 0 || view.FindBlock(0) != 0 ||
        view.FindBlock(INT64_MAX) != 1)
        return false;

    try {
        (void)view.Block(SIZE_MAX);
    } catch (const milvus::SegcoreError& error) {
        return error.get_error_code() == milvus::UnexpectedError;
    }
    return false;
}
}  // namespace

TEST(AvocetDirectoryView, Contracts) {
    ASSERT_TRUE(
        (CheckLargeDirectory() && CheckBounds() && CheckCancellation()));
}
