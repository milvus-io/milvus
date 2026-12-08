// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "position/position_list.h"
#include "position/position_codec.h"
#include "storage/build_payload.h"
#include "common/OpContext.h"
#include "common/EasyAssert.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <limits>
#include <new>
#include <random>
#include <vector>

namespace {
bool fail_allocation = false;
folly::CancellationSource* cancel_on_allocation = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (fail_allocation)
        throw std::bad_alloc();
    if (cancel_on_allocation) {
        auto* source = cancel_on_allocation;
        cancel_on_allocation = nullptr;
        source->requestCancellation();
    }
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;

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

void
Write(std::vector<uint8_t>& bytes,
      size_t offset,
      uint64_t value,
      unsigned width) {
    for (unsigned i = 0; i < width; ++i) bytes[offset + i] = value >> (8 * i);
}

// Copy borrowed results immediately for the existing value oracle.
std::optional<uint32_t>
SeekValue(PositionCursor& cursor, uint32_t target) {
    const auto* value = cursor.Seek(target);
    return value ? std::optional(*value) : std::nullopt;
}

// Exercise a real move into separate storage, including in optimized test builds.
[[gnu::noinline]] PositionCursor*
MoveCursor(void* destination, PositionCursor&& cursor) {
    return new (destination) PositionCursor(std::move(cursor));
}

bool
MoveStates() {
    for (const size_t count : {size_t{0},
                               size_t{2},
                               size_t{255},
                               size_t{256},
                               size_t{257},
                               size_t{8193}}) {
        std::vector<uint32_t> values(count);
        for (size_t i = 0; i < count; ++i) values[i] = i / 2;
        if (count)
            values.back() = UINT32_MAX;
        const auto last = count ? values.back() : 0;
        for (const bool block : {false, true}) {
            if (block && (count < 2 || count > 256))
                continue;
            const auto bytes = block ? EncodePositionBlock(values, 0)
                                     : EncodePositionList(values);
            for (const size_t consumed : {size_t{0},
                                          size_t{1},
                                          size_t{255},
                                          size_t{256},
                                          size_t{8192},
                                          count}) {
                if (consumed > count)
                    continue;
                PositionCursor source(
                    bytes,
                    count,
                    last,
                    nullptr,
                    block ? PositionEncoding::Block : PositionEncoding::List);
                for (size_t i = 0; i < consumed; ++i)
                    if (source.Next() != values[i])
                        return false;

                fail_allocation = true;
                PositionCursor moved(std::move(source));
                if (moved.Count() != count ||
                    (consumed && SeekValue(moved, 0) != values[consumed - 1]))
                    throw std::runtime_error(
                        "moved position cursor lost its current value");
                for (size_t i = consumed; i < count; ++i)
                    if (moved.Next() != values[i])
                        throw std::runtime_error("moved position scan differs");
                if (moved.Next() || SeekValue(moved, 0))
                    throw std::runtime_error("moved cursor EOF rewound");
                PositionCursor ended(std::move(moved));
                if (ended.Next() || SeekValue(ended, UINT32_MAX))
                    throw std::runtime_error("moved EOF differs");
                fail_allocation = false;
            }
        }
    }

    const auto bytes = EncodePositionList({});
    alignas(PositionCursor) std::array<uint8_t, sizeof(PositionCursor)> storage,
        destination;
    storage.fill(0xa5);
    destination.fill(0x5a);
    auto* source = new (storage.data()) PositionCursor(bytes, 0, 0);

    // Find untouched scratch bytes without relying on private member offsets.
    const auto unused =
        std::search_n(storage.begin(), storage.end(), 512, uint8_t{0xa5});
    if (unused == storage.end())
        throw std::runtime_error(
            "fresh cursor has no untouched scratch region");
    const auto offset = unused - storage.begin();

    auto* moved = MoveCursor(destination.data(), std::move(*source));
    const bool untouched =
        std::all_of(destination.begin() + offset,
                    destination.begin() + offset + 512,
                    [](uint8_t value) { return value == 0x5a; });
    const bool empty = !moved->Next() && !SeekValue(*moved, 0);
    moved->~PositionCursor();
    source->~PositionCursor();
    if (!untouched || !empty)
        throw std::runtime_error(
            "moving fresh cursor copied unused scratch bytes");
    return true;
}

bool
Check(const std::vector<uint32_t>& values) {
    const auto encoded = EncodePositionList(values);
    const auto last = values.empty() ? 0 : values.back();
    const auto size = PositionListHeaderSize(values.size());
    const std::vector<uint8_t> header(encoded.begin(), encoded.begin() + size);
    const PositionListLayout layout(
        header, encoded.size(), values.size(), last);

    fail_allocation = true;
    try {
        PositionCursor cursor(encoded, values.size(), last);
        for (auto value : values)
            if (cursor.Next() != value)
                throw std::runtime_error("scan differs");
        if (cursor.Next() || SeekValue(cursor, 0))
            throw std::runtime_error("EOF is not sticky");

        PositionCursor nearby(encoded, values.size(), last);
        for (size_t i = 0; i < values.size(); ++i) {
            const auto found =
                i && values[i] == values[i - 1]
                    ? nearby.Next()
                    : SeekValue(nearby, i ? values[i - 1] + 1 : 0);
            if (found != values[i] ||
                SeekValue(nearby, values[i]) != values[i] ||
                SeekValue(nearby, 0) != values[i])
                throw std::runtime_error(
                    "nearby position or duplicate differs");
        }
        if (nearby.Next() || SeekValue(nearby, 0) ||
            SeekValue(nearby, UINT32_MAX))
            throw std::runtime_error("nearby position EOF is not sticky");

        PositionCursor seek(encoded, values.size(), last);
        if (SeekValue(seek, last) !=
            (values.empty() ? std::nullopt : std::optional(last)))
            throw std::runtime_error("seek differs");
        if (last < UINT32_MAX &&
            (SeekValue(seek, last + 1) || seek.Next() || SeekValue(seek, 0)))
            throw std::runtime_error("seek EOF is not sticky");
    } catch (...) {
        fail_allocation = false;
        throw;
    }
    fail_allocation = false;

    size_t ordinal = 0;
    for (uint64_t i = 0; i < layout.GroupCount(); ++i) {
        const auto group = layout.Group(i);
        if (group.count > 8192 || group.length > 35040)
            return false;
        const std::vector<uint8_t> separate(
            encoded.begin() + group.offset,
            encoded.begin() + group.offset + group.length);
        auto cursor = PositionCursor::FromGroup(separate, group);
        for (size_t j = 0; j < group.count; ++j)
            if (cursor.Next() != values[ordinal++])
                return false;
        if (cursor.Next() || SeekValue(cursor, 0))
            return false;

        auto truncated = separate;
        truncated.pop_back();
        if (!Fails([&] { PositionCursor::FromGroup(truncated, group); },
                   milvus::DataFormatBroken))
            return false;
    }
    if (ordinal != values.size())
        return false;

    std::mt19937_64 random(1241 + values.size());
    for (size_t trial = 0; trial < 20; ++trial) {
        PositionCursor cursor(encoded, values.size(), last);
        size_t current = 0;
        bool started = false;
        for (size_t step = 0; step < 100; ++step) {
            std::optional<uint32_t> actual;
            if (random() % 3 == 0) {
                if (started && current < values.size())
                    ++current;
                actual = cursor.Next();
            } else {
                const uint32_t target = values.empty()
                                            ? random()
                                            : values[random() % values.size()];
                current = std::lower_bound(
                              values.begin() + current, values.end(), target) -
                          values.begin();
                actual = SeekValue(cursor, target);
            }
            started = true;
            const auto expected = current < values.size()
                                      ? std::optional(values[current])
                                      : std::nullopt;
            if (actual != expected)
                return false;
        }
    }
    return true;
}

// Mix nearby/far targets and Next against the original sequence, across block boundaries.
bool
SeekWindows() {
    for (size_t count : {31, 32, 33, 255, 256, 257, 511, 512, 8193}) {
        for (unsigned pattern = 0; pattern < 3; ++pattern) {
            std::vector<uint32_t> values(count);
            for (size_t i = 0; i < count; ++i)
                values[i] = pattern == 0   ? i * 7 + i % 3
                            : pattern == 1 ? i / 3
                                           : UINT32_MAX - (count - 1 - i) / 3;
            for (auto encoding :
                 {PositionEncoding::List, PositionEncoding::Block}) {
                if (encoding == PositionEncoding::Block && count > 256)
                    continue;
                const auto bytes = encoding == PositionEncoding::Block
                                       ? EncodePositionBlock(values, 0)
                                       : EncodePositionList(values);
                for (size_t start : {0, 1, 7, 15, 31, 63, 127, 254, 255, 256}) {
                    if (start >= count)
                        continue;

                    PositionCursor cursor(
                        bytes, count, values.back(), nullptr, encoding);
                    size_t at = 0;
                    fail_allocation = true;
                    try {
                        for (size_t distance : {0,
                                                1,
                                                2,
                                                3,
                                                4,
                                                7,
                                                8,
                                                15,
                                                16,
                                                31,
                                                32,
                                                63,
                                                64,
                                                127,
                                                128,
                                                255,
                                                256,
                                                512,
                                                8192}) {
                            const auto value =
                                values[std::min(start + distance, count - 1)];
                            for (const uint32_t target :
                                 {value,
                                  value == UINT32_MAX ? value : value + 1}) {
                                at = std::lower_bound(values.begin() + at,
                                                      values.end(),
                                                      target) -
                                     values.begin();
                                const auto expected =
                                    at == count ? std::nullopt
                                                : std::optional(values[at]);
                                if (SeekValue(cursor, target) != expected ||
                                    SeekValue(cursor, 0) != expected)
                                    throw std::runtime_error(
                                        "window seek differs from sequence");
                                if (at < count)
                                    ++at;
                                if (cursor.Next() !=
                                    (at == count ? std::nullopt
                                                 : std::optional(values[at])))
                                    throw std::runtime_error(
                                        "window seek lost a duplicate or "
                                        "crossed a block incorrectly");
                            }
                        }

                        while (at < count) {
                            ++at;
                            if (cursor.Next() !=
                                (at == count ? std::nullopt
                                             : std::optional(values[at])))
                                throw std::runtime_error("window tail differs");
                        }
                        if (cursor.Seek(0) || cursor.Next())
                            throw std::runtime_error("window EOF rewound");
                    } catch (...) {
                        fail_allocation = false;
                        throw;
                    }
                    fail_allocation = false;
                }
            }
        }
    }
    return true;
}

// Every decoded-window length, with an independent sequence oracle after arbitrary starts.
bool
DecodedSeekBounds() {
    for (size_t count = 2; count <= 256; ++count) {
        for (unsigned pattern = 0; pattern < 3; ++pattern) {
            std::vector<uint32_t> values(count);
            for (size_t i = 0; i < count; ++i)
                values[i] = pattern == 0   ? i * 7
                            : pattern == 1 ? i / 3
                                           : UINT32_MAX - (count - 1 - i) * 3;
            for (auto encoding :
                 {PositionEncoding::List, PositionEncoding::Block}) {
                const auto bytes = encoding == PositionEncoding::Block
                                       ? EncodePositionBlock(values, 0)
                                       : EncodePositionList(values);
                fail_allocation = true;
                try {
                    for (auto value : values) {
                        for (uint32_t target :
                             {value ? value - 1 : value,
                              value,
                              value == UINT32_MAX ? value : value + 1}) {
                            PositionCursor fresh(
                                bytes, count, values.back(), nullptr, encoding);
                            const auto found = std::lower_bound(
                                values.begin(), values.end(), target);
                            const auto expected = found == values.end()
                                                      ? std::nullopt
                                                      : std::optional(*found);
                            if (SeekValue(fresh, target) != expected ||
                                SeekValue(fresh, 0) != expected)
                                throw std::runtime_error(
                                    "fresh decoded seek differs from sequence");
                            const auto next =
                                found == values.end() ? found : found + 1;
                            if (fresh.Next() != (next == values.end()
                                                     ? std::nullopt
                                                     : std::optional(*next)))
                                throw std::runtime_error(
                                    "fresh decoded seek lost its next "
                                    "occurrence");
                        }
                    }
                } catch (...) {
                    fail_allocation = false;
                    throw;
                }
                fail_allocation = false;

                for (size_t start :
                     {size_t{0}, size_t{1}, count / 2, count - 2, count - 1}) {
                    PositionCursor seed(
                        bytes, count, values.back(), nullptr, encoding);
                    for (size_t i = 0; i <= start; ++i)
                        if (seed.Next() != values[i])
                            return false;

                    fail_allocation = true;
                    try {
                        for (auto value : values) {
                            for (uint32_t target :
                                 {value ? value - 1 : value,
                                  value,
                                  value == UINT32_MAX ? value : value + 1}) {
                                auto cursor = seed;
                                const auto found =
                                    std::lower_bound(values.begin() + start,
                                                     values.end(),
                                                     target);
                                const auto expected =
                                    found == values.end()
                                        ? std::nullopt
                                        : std::optional(*found);
                                if (SeekValue(cursor, target) != expected ||
                                    SeekValue(cursor, 0) != expected)
                                    throw std::runtime_error(
                                        "decoded window differs from sequence");
                                const auto next =
                                    found == values.end() ? found : found + 1;
                                if (cursor.Next() !=
                                    (next == values.end()
                                         ? std::nullopt
                                         : std::optional(*next)))
                                    throw std::runtime_error(
                                        "decoded window lost its next "
                                        "occurrence");
                            }
                        }
                    } catch (...) {
                        fail_allocation = false;
                        throw;
                    }
                    fail_allocation = false;
                }
            }
        }
    }
    return true;
}

bool
ShortBlocks() {
    for (size_t count = 2; count <= 256; ++count) {
        for (unsigned pattern = 0; pattern < 4; ++pattern) {
            std::vector<uint32_t> values(count);
            for (size_t i = 0; i < count; ++i)
                values[i] = pattern == 0   ? 0
                            : pattern == 1 ? i / 3
                            : pattern == 2 ? UINT32_MAX - (count - 1 - i) / 2
                                           : (i + 1 == count ? UINT32_MAX : i);

            const auto encoded = EncodePositionBlock(values, 0);
            const auto legacy = EncodePositionList(values);
            if (legacy.size() != encoded.size() + 14 ||
                !std::equal(
                    encoded.begin(), encoded.end(), legacy.begin() + 14))
                return false;

            for (size_t alignment = 0; alignment < 8; ++alignment) {
                std::vector<uint8_t> storage(alignment, 0);
                storage.insert(storage.end(), encoded.begin(), encoded.end());
                const auto bytes = std::span(storage).subspan(alignment);
                fail_allocation = true;
                try {
                    PositionCursor cursor(bytes,
                                          count,
                                          values.back(),
                                          nullptr,
                                          PositionEncoding::Block);
                    const auto* first = cursor.Seek(0);
                    if (!first || *first != values.front())
                        throw std::runtime_error("short first differs");

                    auto copied = cursor;
                    const auto* copy_first = copied.Seek(0);
                    if (!copy_first || copy_first == first ||
                        *copy_first != *first)
                        throw std::runtime_error(
                            "short copy aliases decoded buffer");

                    PositionCursor scan(bytes,
                                        count,
                                        values.back(),
                                        nullptr,
                                        PositionEncoding::Block);
                    for (auto value : values)
                        if (scan.Next() != value ||
                            SeekValue(scan, value) != value ||
                            SeekValue(scan, 0) != value)
                            throw std::runtime_error(
                                "short scan or duplicate differs");
                    if (scan.Next() || scan.Seek(0) || scan.Seek(UINT32_MAX))
                        throw std::runtime_error("short EOF differs");
                    if (SeekValue(cursor, values.back()) != values.back())
                        throw std::runtime_error("short seek differs");
                    if (values.back() < UINT32_MAX &&
                        (cursor.Seek(values.back() + 1) || cursor.Next() ||
                         cursor.Seek(0)))
                        throw std::runtime_error("short seek EOF differs");
                } catch (...) {
                    fail_allocation = false;
                    throw;
                }
                fail_allocation = false;
            }
        }
    }

    const std::array<uint8_t, 2> invalid{255, 0};
    for (uint64_t count : {uint64_t{0}, uint64_t{1}, uint64_t{257}, UINT64_MAX})
        if (!Fails(
                [&] {
                    PositionCursor c(
                        invalid, count, 0, nullptr, PositionEncoding::Block);
                },
                milvus::DataFormatBroken))
            return false;
    for (size_t length : {0, 1, 1090}) {
        std::vector<uint8_t> bytes(length, 0);
        if (!Fails(
                [&] {
                    PositionCursor c(
                        bytes, 2, 0, nullptr, PositionEncoding::Block);
                },
                milvus::DataFormatBroken))
            return false;
    }

    PositionCursor skipped(invalid, 2, 1, nullptr, PositionEncoding::Block);
    if (skipped.Seek(2) || skipped.Next() || skipped.Seek(0))
        return false;
    if (!Fails(
            [&] {
                PositionCursor c(
                    invalid, 2, 1, nullptr, PositionEncoding::Block);
                c.Next();
            },
            milvus::DataFormatBroken))
        return false;

    // Legacy FOR stores both gaps, so its supplied endpoint must match the body.
    const std::array<uint8_t, 3> valid{0, 1, 2};
    if (!Fails(
            [&] {
                PositionCursor c(
                    valid, 2, 1, nullptr, static_cast<PositionEncoding>(255));
            },
            milvus::DataFormatBroken))
        return false;
    if (!Fails(
            [&] {
                PositionCursor c(valid, 2, 2, nullptr, PositionEncoding::Block);
                c.Next();
            },
            milvus::DataFormatBroken))
        return false;

    folly::CancellationSource cancelled;
    milvus::OpContext context(cancelled.getToken());
    cancelled.requestCancellation();
    return Fails(
        [&] {
            PositionCursor c(valid, 2, 1, &context, PositionEncoding::Block);
        },
        milvus::FollyCancel);
}

// Seek borrows only its own decoded buffer, including the maximum position.
bool
BorrowedSeek() {
    std::vector<uint32_t> values(257);
    for (size_t i = 0; i < values.size(); ++i) values[i] = UINT32_MAX - 256 + i;
    const auto bytes = EncodePositionList(values);
    PositionCursor cursor(bytes, values.size(), values.back());
    const auto* first = cursor.Seek(0);
    if (!first || *first != values.front())
        return false;

    auto copy = cursor;
    const auto* copied = copy.Seek(0);
    if (!copied || copied == first || *copied != *first)
        return false;
    const auto* last = copy.Seek(UINT32_MAX);
    if (!last || *last != UINT32_MAX || *first != values.front())
        return false;
    if (copy.Next() || copy.Seek(0))
        return false;

    for (const auto expected : values) {
        const auto* found = cursor.Seek(expected);
        if (!found || *found != expected)
            return false;
    }
    return !cursor.Next() && !cursor.Seek(UINT32_MAX);
}

bool
FixedAndBoundaries() {
    if (EncodePositionList({}) != std::vector<uint8_t>(8))
        return false;

    const std::array<uint32_t, 3> one{0, 0, 1};
    const std::vector<uint8_t> expected{
        1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 3, 0, 0, 1, 4};
    if (EncodePositionList(one) != expected)
        return false;
    if (!Check({}) || !Check({0, 0, 0}) || !Check({UINT32_MAX, UINT32_MAX}))
        return false;

    for (size_t count :
         {255, 256, 257, 8191, 8192, 8193, 16384, 16385, 100000}) {
        std::vector<uint32_t> values(count, 17);
        if (!Check(values))
            return false;
        for (size_t i = 0; i < count; ++i) values[i] = i / 3;
        if (!Check(values))
            return false;
        for (size_t i = 0; i < count; ++i)
            values[i] = UINT32_MAX - (count - 1 - i) / 2;
        if (!Check(values))
            return false;
    }
    return true;
}

bool
HeldPositions() {
    for (size_t count : {0, 1, 2, 255, 256, 257, 8191, 8192, 8193}) {
        for (bool high : {false, true}) {
            std::vector<uint32_t> values(count);
            const auto base = high && count ? UINT32_MAX - (count - 1) / 3 : 0;
            for (size_t i = 0; i < count; ++i) values[i] = base + i / 3;
            const auto bytes = EncodePositionList(values);
            const auto last = count ? values.back() : 0;
            const auto check = [](PositionCursor cursor,
                                  std::span<const uint32_t> expected) {
                for (auto value : expected) {
                    if (cursor.Next() != value)
                        return false;
                    for (size_t repeat = 0; repeat < 16; ++repeat)
                        if (SeekValue(cursor, value) != value ||
                            SeekValue(cursor, 0) != value)
                            return false;
                }
                return !cursor.Next() && !SeekValue(cursor, 0) &&
                       !SeekValue(cursor, UINT32_MAX);
            };

            if (!check(PositionCursor(bytes, count, last), values))
                return false;

            const PositionListLayout layout{
                std::span(bytes).first(PositionListHeaderSize(count)),
                bytes.size(),
                count,
                last};
            size_t offset = 0;
            for (size_t i = 0; i < layout.GroupCount(); ++i) {
                const auto group = layout.Group(i);
                if (!check(PositionCursor::FromGroup(
                               std::span(bytes).subspan(group.offset,
                                                        group.length),
                               group),
                           std::span(values).subspan(offset, group.count)))
                    return false;
                offset += group.count;
            }
        }
    }
    return true;
}

// Metadata and block headers need exact-width reads at every byte alignment.
bool
MisalignedLists() {
    for (size_t count : {0, 1, 257, 8193})
        for (uint32_t value : {0u, UINT32_MAX}) {
            const std::vector<uint32_t> values(count, value);
            const auto encoded = EncodePositionList(values);
            const auto last = count ? value : 0;
            for (size_t offset = 0; offset < 8; ++offset) {
                std::vector<uint8_t> shifted(offset + encoded.size());
                std::copy(
                    encoded.begin(), encoded.end(), shifted.begin() + offset);

                const auto bytes = std::span(shifted).subspan(offset);
                PositionCursor cursor(bytes, count, last);
                for (auto expected : values)
                    if (cursor.Next() != expected)
                        return false;
                if (cursor.Next() || SeekValue(cursor, 0))
                    return false;

                PositionCursor seek(bytes, count, last);
                if (SeekValue(seek, last) !=
                    (count ? std::optional(value) : std::nullopt))
                    return false;

                const auto header = PositionListHeaderSize(count);
                if (!Fails(
                        [&] {
                            PositionListLayout bad(bytes.first(header - 1),
                                                   bytes.size(),
                                                   count,
                                                   last);
                        },
                        milvus::DataFormatBroken))
                    return false;
            }
        }
    return true;
}

bool
CorruptionAndSkip() {
    std::vector<uint32_t> values(9000);
    for (size_t i = 0; i < values.size(); ++i) values[i] = i / 2;
    auto bytes = EncodePositionList(values);
    const auto header_size = PositionListHeaderSize(values.size());
    const PositionListLayout layout{std::span(bytes).first(header_size),
                                    bytes.size(),
                                    values.size(),
                                    values.back()};

    const auto second = layout.Group(1);
    bytes[header_size + 6] = 99;
    PositionCursor seek(bytes, values.size(), values.back());
    if (SeekValue(seek, values[8192]) != values[8192])
        return false;
    if (!Fails(
            [&] {
                PositionCursor scan(bytes, values.size(), values.back());
                scan.Next();
            },
            milvus::DataFormatBroken))
        return false;

    auto group = std::span(bytes).subspan(second.offset, second.length);
    if (PositionCursor::FromGroup(group, second).Next() != values[8192])
        return false;
    bytes[second.offset + 6] = 99;
    if (!Fails(
            [&] {
                PositionCursor bad(bytes, values.size(), values.back());
                SeekValue(bad, values[8192]);
            },
            milvus::DataFormatBroken))
        return false;

    bytes = EncodePositionList(values);
    for (size_t n = 0; n < header_size; ++n)
        if (!Fails(
                [&] {
                    PositionCursor bad{std::span(bytes).first(n),
                                       values.size(),
                                       values.back()};
                },
                milvus::DataFormatBroken))
            return false;

    auto wrong = bytes;
    Write(wrong, 8 + 4, 0, 8);
    if (!Fails([&] { PositionCursor bad(wrong, values.size(), values.back()); },
               milvus::DataFormatBroken))
        return false;

    wrong = bytes;
    Write(wrong, 8, UINT32_MAX, 4);
    if (!Fails([&] { PositionCursor bad(wrong, values.size(), values.back()); },
               milvus::DataFormatBroken))
        return false;

    wrong = bytes;
    Write(wrong, header_size, UINT32_MAX, 4);
    if (!Fails(
            [&] {
                PositionCursor bad(wrong, values.size(), values.back());
                bad.Next();
            },
            milvus::DataFormatBroken))
        return false;

    wrong = bytes;
    Write(wrong, header_size + 4, 1, 2);
    if (!Fails(
            [&] {
                PositionCursor bad(wrong, values.size(), values.back());
                bad.Next();
            },
            milvus::DataFormatBroken))
        return false;
    return true;
}

// Valid list metadata must not let a wrapped body publish decoded positions.
bool
WrappedBlock() {
    for (size_t prefix : {0, 256}) {
        constexpr uint32_t last = UINT32_MAX - 255;
        const size_t block = prefix ? 16 : 8;
        std::vector<uint8_t> bytes(block + 6 + 1026, 255);
        Write(bytes, 0, prefix ? 2 : 1, 8);
        if (prefix) {
            Write(bytes, 8, 0, 4);
            Write(bytes, 12, 2, 2);
            Write(bytes, 14, 0, 2);
        }
        Write(bytes, block, last, 4);
        Write(bytes, block + 4, 1026, 2);
        bytes[block + 6] = 0;
        bytes[block + 7] = 32;

        for (bool seek : {false, true}) {
            PositionCursor cursor(bytes, prefix + 256, last);
            for (size_t i = 0; i < prefix; ++i)
                if (cursor.Next() != 0)
                    return false;
            if (!Fails(
                    [&] {
                        if (seek)
                            cursor.Seek(1);
                        else
                            cursor.Next();
                    },
                    milvus::DataFormatBroken))
                return false;
        }
    }
    return true;
}

bool
RandomAndMalformed() {
    std::mt19937_64 random(92141);
    for (size_t trial = 0; trial < 100; ++trial) {
        std::vector<uint32_t> values(random() % 25000);
        uint32_t position = random() % 100;
        for (auto& value : values) {
            position += random() % 11;
            value = position;
        }
        if (!Check(values))
            return false;
    }

    const std::vector<uint32_t> values(17000, 7);
    const auto good = EncodePositionList(values);
    for (size_t trial = 0; trial < 10000; ++trial) {
        auto bytes = good;
        for (size_t n = 0; n < 1 + trial % 4; ++n)
            bytes[random() % bytes.size()] ^= 1u << (random() % 8);
        if (trial % 3 == 0)
            bytes.resize(random() % bytes.size());

        try {
            PositionCursor cursor(bytes, values.size(), values.back());

            // A structurally valid mutation may change values, but never count or order.
            size_t count = 0;
            uint32_t previous = 0;
            while (const auto value = cursor.Next()) {
                if (*value < previous || *value > values.back() ||
                    ++count > values.size())
                    return false;
                previous = *value;
            }
            if (count != values.size() || previous != values.back())
                return false;
        } catch (const milvus::SegcoreError& e) {
            if (e.get_error_code() != milvus::DataFormatBroken)
                return false;
        }
    }
    return true;
}

bool
WideOffsetsAndFailures() {
    // A metadata-only layout whose later group starts beyond 4 GiB.
    constexpr uint64_t groups = 140000, count = groups * 8192;
    const auto size = PositionListHeaderSize(count);
    std::vector<uint8_t> header(size, 0);
    Write(header, 0, groups * 32, 8);
    for (uint64_t i = 0; i < groups; ++i) {
        Write(header, 8 + i * 12, 7, 4);
        Write(header, 12 + i * 12, (i + 1) * 35000, 8);
    }

    PositionListLayout layout(header, size + groups * 35000, count, 7);
    if (layout.Group(groups - 1).offset <= UINT32_MAX ||
        layout.Group(groups - 1).previous != 7)
        return false;
    if (!Fails([&] { layout.Group(groups); }, milvus::UnexpectedError))
        return false;
    if (PositionListHeaderSize(UINT64_MAX) != 8 + (uint64_t{1} << 51) * 12)
        return false;
    if (!Fails(
            [&] {
                PositionListLayout bad(
                    std::array<uint8_t, 8>{}, 8, UINT64_MAX, 0);
            },
            milvus::DataFormatBroken))
        return false;

    folly::CancellationSource cancelled;
    milvus::OpContext context(cancelled.getToken());
    cancelled.requestCancellation();
    if (!Fails([&] { EncodePositionList({}, &context); },
               milvus::FollyCancel) ||
        !Fails(
            [&] {
                PositionListLayout bad(
                    header, size + groups * 35000, count, 7, &context);
            },
            milvus::FollyCancel))
        return false;

    folly::CancellationSource during;
    milvus::OpContext during_context(during.getToken());
    cancel_on_allocation = &during;
    const bool interrupted = Fails(
        [&] {
            EncodePositionList(std::array<uint32_t, 2>{2, 3}, &during_context);
        },
        milvus::FollyCancel);
    cancel_on_allocation = nullptr;
    if (!interrupted)
        return false;

    const std::array<uint32_t, 2> descending{3, 2};
    if (!Fails([&] { EncodePositionList(descending); },
               milvus::UnexpectedError))
        return false;

    fail_allocation = true;
    bool failed = false;
    try {
        EncodePositionList(std::array<uint32_t, 2>{2, 3});
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    fail_allocation = false;

    BuildPayload payload;
    fail_allocation = true;
    bool append_failed = false;
    try {
        AppendPositionList(payload, std::array<uint32_t, 2>{2, 3});
    } catch (const std::bad_alloc&) {
        append_failed = true;
    }
    fail_allocation = false;
    if (!append_failed ||
        !Fails([&] { payload.Seal(nullptr); }, milvus::UnexpectedError))
        return false;
    return failed && Check({0, 0, 1, UINT32_MAX});
}

// Chunk boundaries, list-relative directories and ownership match the existing wire format.
bool
ChunkedLists() {
    const std::array<uint8_t, 9> prefix{3, 1, 4};
    for (const auto directory : {"", "/tmp"})
        for (const size_t count : {0, 1, 255, 256, 257, 8192, 8193, 65537}) {
            std::vector<uint32_t> values(count);
            for (size_t i = 0; i < count; ++i) values[i] = (i / 3) * 4093;
            if (count)
                values.back() = UINT32_MAX;

            const auto expected = EncodePositionList(values);
            BuildPayload payload(directory);
            payload.Append(prefix, nullptr);
            for (size_t list = 0; list < 2; ++list) {
                PositionListEncoder encoder(payload, count);
                for (size_t begin = 0; begin < count; begin += 256)
                    encoder.AddBlock(std::span(values).subspan(
                        begin, std::min(size_t{256}, count - begin)));
                const auto region = encoder.Finish();
                if (region.offset != prefix.size() + list * expected.size() ||
                    region.length != expected.size())
                    return false;
            }

            payload.Seal(nullptr);
            const auto bytes = payload.Bytes();
            if (!std::ranges::equal(bytes.first(prefix.size()), prefix))
                return false;
            for (size_t list = 0; list < 2; ++list) {
                const auto encoded = bytes.subspan(
                    prefix.size() + list * expected.size(), expected.size());
                if (!std::ranges::equal(encoded, expected))
                    return false;
                PositionCursor cursor(
                    encoded, count, count ? values.back() : 0);
                for (const auto value : values)
                    if (cursor.Next() != value)
                        return false;
                if (cursor.Next())
                    return false;
            }
        }
    return true;
}

// A caller cannot publish an incomplete list or resume an encoder after any failed call.
bool
ChunkedFailures() {
    const std::vector<uint32_t> full(256, 7), too_many(257, 7),
        short_block(255, 7);
    const std::array<uint32_t, 1> tail{7}, descending{6};
    for (const auto directory : {"", "/tmp"}) {
        for (unsigned failure = 0; failure < 9; ++failure) {
            BuildPayload payload(directory);
            PositionListEncoder encoder(payload, 257);
            const auto action = [&] {
                if (failure == 0)
                    encoder.AddBlock({});
                if (failure == 1)
                    encoder.AddBlock(short_block);
                if (failure == 2)
                    encoder.AddBlock(too_many);
                if (failure == 3)
                    encoder.Finish();
                if (failure >= 4) {
                    encoder.AddBlock(full);
                    if (failure == 4)
                        encoder.Finish();
                    if (failure == 5)
                        encoder.AddBlock(descending);
                    if (failure >= 6) {
                        encoder.AddBlock(tail);
                        if (failure == 6)
                            encoder.AddBlock(tail);
                        if (failure >= 7) {
                            encoder.Finish();
                            if (failure == 7)
                                encoder.Finish();
                            else
                                encoder.AddBlock(tail);
                        }
                    }
                }
            };

            if (!Fails(action, milvus::UnexpectedError) ||
                !Fails([&] { encoder.Finish(); }, milvus::UnexpectedError) ||
                !Fails([&] { payload.Seal(nullptr); }, milvus::UnexpectedError))
                return false;
        }

        for (bool add : {false, true}) {
            BuildPayload payload(directory);
            {
                PositionListEncoder encoder(payload, 257);
                if (add)
                    encoder.AddBlock(full);
            }
            if (!Fails([&] { payload.Seal(nullptr); }, milvus::UnexpectedError))
                return false;
        }

        for (unsigned when = 0; when < 3; ++when) {
            BuildPayload payload(directory);
            folly::CancellationSource source;
            milvus::OpContext context(source.getToken());
            const auto action = [&] {
                if (when == 0)
                    source.requestCancellation();
                PositionListEncoder encoder(payload, 256, &context);
                if (when == 1)
                    source.requestCancellation();
                encoder.AddBlock(full, &context);
                source.requestCancellation();
                encoder.Finish(&context);
            };
            if (!Fails(action, milvus::FollyCancel) ||
                !Fails([&] { payload.Seal(nullptr); }, milvus::UnexpectedError))
                return false;
        }

        BuildPayload payload(directory);
        PositionListEncoder encoder(payload, 256);
        fail_allocation = true;
        bool failed = false;
        try {
            encoder.AddBlock(full);
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        fail_allocation = false;
        if (!failed ||
            !Fails([&] { encoder.Finish(); }, milvus::UnexpectedError) ||
            !Fails([&] { payload.Seal(nullptr); }, milvus::UnexpectedError))
            return false;
    }
    return true;
}
}  // namespace

TEST(AvocetPositionList, Contracts) {
    try {
        if (!ChunkedLists())
            throw std::runtime_error(
                "chunked position list bytes or values differ");
        if (!ChunkedFailures())
            throw std::runtime_error(
                "chunked position encoder failure contract differs");
        if (!DecodedSeekBounds() || !MoveStates() || !SeekWindows() ||
            !ShortBlocks() || !BorrowedSeek() || !FixedAndBoundaries() ||
            !HeldPositions() || !MisalignedLists() || !CorruptionAndSkip() ||
            !WrappedBlock() || !RandomAndMalformed() ||
            !WideOffsetsAndFailures())
            throw std::runtime_error("position list contract failed");
    } catch (...) {
        fail_allocation = false;
        throw;
    }
}
