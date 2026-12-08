// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "position/shared_positions.h"
#include "position/position_list.h"
#include "position/position_deltas.h"
#include "position/document_positions.h"
#include "common/OpContext.h"
#include <algorithm>
#include <bit>
#include <iostream>
#include <random>
#include <sys/mman.h>
#include <unistd.h>

namespace {
bool reject_allocation = false;
folly::CancellationSource* cancel_on_allocation = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t n) {
    if (reject_allocation)
        throw std::bad_alloc();
    if (cancel_on_allocation) {
        auto* source = cancel_on_allocation;
        cancel_on_allocation = nullptr;
        source->requestCancellation();
    }
    return __real__Znwm(n);
}

namespace {
using namespace avocet::detail;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

template <class F>
void
Fails(F action, milvus::ErrorCode code = milvus::DataFormatBroken) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code, "wrong error category");
        return;
    }
    throw std::runtime_error("invalid input accepted");
}

using Rows = std::vector<std::vector<uint32_t>>;

std::vector<std::span<const uint32_t>>
Spans(const Rows& rows) {
    std::vector<std::span<const uint32_t>> spans;
    spans.reserve(rows.size());
    for (const auto& row : rows) spans.emplace_back(row);
    return spans;
}

// Independent wire oracle, deliberately bit-at-a-time rather than the SIMD codec.
std::vector<uint8_t>
Reference(const Rows& rows) {
    uint32_t counts = 0, lasts = 0;
    std::vector<uint32_t> deltas;
    for (const auto& row : rows) {
        counts |= row.size() - 1;
        lasts |= row.back();
        uint32_t previous = 0;
        for (auto value : row) {
            deltas.push_back(value - previous);
            previous = value;
        }
    }

    const auto cb = std::bit_width(counts), lb = std::bit_width(lasts);
    const auto blocks = (deltas.size() + 127) / 128;
    const auto widths = 5 + (rows.size() * (cb + lb) + 7) / 8;
    std::vector<uint8_t> out(widths + blocks, 0);
    out[0] = 0x43;
    out[1] = cb;
    out[2] = lb;
    out[3] = blocks & 255;
    out[4] = blocks >> 8;
    for (size_t i = 0; i < rows.size(); ++i) {
        const uint64_t record =
            (rows[i].size() - 1) | (uint64_t{rows[i].back()} << cb);
        for (unsigned b = 0; b < cb + lb; ++b) {
            const auto bit = i * (cb + lb) + b;
            out[5 + bit / 8] |= ((record >> b) & 1) << (bit % 8);
        }
    }

    deltas.resize(blocks * 128, 0);
    for (size_t block = 0; block < blocks; ++block) {
        uint32_t bits = 0;
        for (size_t i = 0; i < 128; ++i) bits |= deltas[block * 128 + i];
        const auto width = std::bit_width(bits);
        out[widths + block] = width;
        const auto start = out.size();
        out.resize(start + 16 * width, 0);
        for (size_t i = 0; i < 128; ++i)
            for (unsigned b = 0; b < width; ++b) {
                const auto bit = (i / 4) * width + b;
                const auto byte =
                    (bit / 32) * 16 + (i % 4) * 4 + (bit % 32) / 8;
                out[start + byte] |= ((deltas[block * 128 + i] >> b) & 1)
                                     << (bit % 8);
            }
    }

    return out;
}

void
Check(const Rows& rows) {
    const auto bytes = EncodeSharedPositionGroup(Spans(rows));
    Require(bytes == Reference(rows),
            "shared group bytes differ from independent oracle");
    const auto hs =
        SharedPositionHeaderSize(std::span(bytes).first(5), rows.size());
    Require(DocumentPositionGroupSize(bytes, rows.size()) == bytes.size(),
            "shared group discovery differs");

    // Copy only the header: resolving references must not access the payload.
    const std::vector<uint8_t> header(bytes.begin(), bytes.begin() + hs);
    reject_allocation = true;
    try {
        SharedPositionGroupView view(header, bytes.size(), rows.size());
        SharedPositionReader reader(header, bytes.size(), rows.size());
        std::array<uint32_t, 256> positions;
        uint32_t occurrence = 0;
        uint64_t end = hs;
        for (size_t b = 0; b < view.BlockCount(); ++b) {
            const auto block = view.Block(b);
            Require(block.bytes.offset == end && block.bytes.length <= 512,
                    "unbounded/noncontiguous block");
            end += block.bytes.length;
        }
        Require(end == bytes.size(), "block extents do not cover payload");

        std::array<uint32_t, 128> decoded{};
        size_t cached = SIZE_MAX;
        const auto read_document = [&](size_t i) {
            const auto plan = reader.RequiredBytes(i);
            uint64_t first = UINT64_MAX, end = 0;
            positions.fill(0xdeadbeef);
            const auto count = reader.ReadDocument(
                i,
                [&](Region block) {
                    Require(block.offset >= plan.offset &&
                                block.offset - plan.offset <= plan.length &&
                                block.length <=
                                    plan.length - (block.offset - plan.offset),
                            "unplanned shared block read");
                    first = std::min(first, block.offset);
                    end = block.offset + block.length;
                    return std::span<const uint8_t>(bytes).subspan(
                        block.offset, block.length);
                },
                positions,
                nullptr);
            Require(first == UINT64_MAX
                        ? plan.length == 0
                        : plan.offset == first && plan.length == end - first,
                    "shared plan contains unused bytes");
            Require(count == rows[i].size() &&
                        std::equal(
                            rows[i].begin(), rows[i].end(), positions.begin()),
                    "restored document differs");
            Require(std::all_of(positions.begin() + count,
                                positions.end(),
                                [](auto value) { return value == 0xdeadbeef; }),
                    "restoration wrote past the document");
        };

        for (size_t i = 0; i < rows.size(); ++i) {
            read_document(i);
            const auto doc = view.Document(i);
            Require(doc.begin == occurrence && doc.count == rows[i].size() &&
                        doc.last == rows[i].back(),
                    "document reference differs");
            uint64_t value = 0;
            for (auto expected : rows[i]) {
                const auto block_id = occurrence / 128;
                if (cached != block_id) {
                    const auto block = view.Block(block_id);
                    view.DecodeBlock(
                        block_id,
                        std::span(bytes).subspan(block.bytes.offset,
                                                 block.bytes.length),
                        decoded);
                    cached = block_id;
                }
                value += decoded[occurrence++ % 128];
                Require(value == expected,
                        "document boundary or delta differs");
            }
        }

        // Random document access must not depend on previous lookups.
        for (size_t i = rows.size(); i-- > 0;) {
            read_document(i);
            occurrence -= rows[i].size();
            const auto doc = view.Document(i);
            Require(doc.begin == occurrence && doc.count == rows[i].size() &&
                        doc.last == rows[i].back(),
                    "reverse lookup differs");
        }
    } catch (...) {
        reject_allocation = false;
        throw;
    }
    reject_allocation = false;

    const SharedPositionGroupView view(header, bytes.size(), rows.size());
    Fails([&] { view.Document(rows.size()); }, milvus::UnexpectedError);
    Fails([&] { view.Document(SIZE_MAX); }, milvus::UnexpectedError);
    Fails([&] { view.Block(view.BlockCount()); }, milvus::UnexpectedError);
}

void
GuardedBlockOffsets() {
    const auto page = sysconf(_SC_PAGESIZE);
    Require(page >= 1024, "cannot get a sufficient metadata page size");
    auto* memory = static_cast<uint8_t*>(mmap(nullptr,
                                              page * 2,
                                              PROT_READ | PROT_WRITE,
                                              MAP_PRIVATE | MAP_ANONYMOUS,
                                              -1,
                                              0));
    Require(memory != MAP_FAILED, "metadata mmap failed");

    struct Unmap {
        uint8_t* memory;
        size_t bytes;

        ~Unmap() {
            munmap(memory, bytes);
        }
    } guard{memory, size_t(page) * 2};

    Require(mprotect(memory + page, page, PROT_NONE) == 0,
            "metadata mprotect failed");

    for (size_t blocks = 1; blocks <= 512; ++blocks) {
        const auto documents = (blocks + 1) / 2;
        const auto size = 5 + documents + blocks;
        auto header = std::span(memory + page - size, size);
        header[0] = 0x43;
        header[1] = blocks == 1 ? 7 : 8;
        header[2] = 0;
        header[3] = blocks & 255;
        header[4] = blocks >> 8;
        std::fill_n(header.begin() + 5, documents, 255);
        if (blocks % 2)
            header[4 + documents] = 127;
        uint64_t group_bytes = size;
        for (size_t i = 0; i < blocks; ++i) {
            const auto width = (i * 17 + blocks) % 33;
            header[5 + documents + i] = width;
            group_bytes += 16 * width;
        }

        const SharedPositionGroupView view(header, group_bytes, documents);
        uint64_t expected_offset = size;
        for (size_t i = 0; i < blocks; ++i) {
            reject_allocation = true;
            const auto block = view.Block(i);
            reject_allocation = false;
            const auto width = (i * 17 + blocks) % 33;
            Require(block.bytes.offset == expected_offset &&
                        block.bytes.length == 16 * width &&
                        block.width == width && block.count == 128,
                    "guarded shared block metadata differs");
            expected_offset += 16 * width;
        }
        Require(expected_offset == group_bytes,
                "guarded blocks do not cover group");
    }
}

void
Boundaries() {
    Check({{0}});
    Check({{UINT32_MAX}, {0, 0}, {UINT32_MAX, UINT32_MAX}});
    for (size_t docs : {1, 2, 15, 16, 17, 255, 256})
        for (size_t count : {1, 2, 127, 128, 129, 255, 256}) {
            Rows rows(docs, std::vector<uint32_t>(count));
            for (size_t d = 0; d < docs; ++d)
                for (size_t p = 0; p < count; ++p) rows[d][p] = (d + p) / 2;
            Check(rows);
        }
    Check(Rows(256, std::vector<uint32_t>(256, UINT32_MAX)));
    Check(Rows(256, std::vector<uint32_t>(256, 0)));
    for (unsigned width : {30, 31}) {
        std::vector<uint32_t> row(17, UINT32_MAX);
        row[0] = width == 30 ? 3 : 1;
        for (size_t p = 1; p <= (width == 30 ? 4u : 2u); ++p)
            row[p] = row[0] + p * ((uint64_t{1} << width) - 1);
        Check(
            {{0, 0, 0},
             row});  // Unaligned document, exact uint32 endpoint, scalar tail.
    }

    std::mt19937 random(0x53485047);
    for (unsigned width = 0; width <= 32; ++width) {
        Rows rows(17);
        const uint32_t mask = (uint64_t{1} << width) - 1;
        for (auto& row : rows) {
            row.resize(1 + random() % 256);
            for (auto& value : row) value = random() & mask;
            std::sort(row.begin(), row.end());
        }

        Check(rows);
    }
}

void
Invalid() {
    const auto original = Reference({{0, 1}, {2}});
    const auto hs = SharedPositionHeaderSize(original, 2);
    for (size_t n = 0; n < hs; ++n)
        Fails([&] {
            SharedPositionGroupView(
                std::span(original).first(n), original.size(), 2);
        });
    Fails([&] { SharedPositionGroupView(original, original.size(), 2); });
    for (uint64_t size : {uint64_t{0},
                          uint64_t(original.size() - 1),
                          uint64_t(original.size() + 1),
                          UINT64_MAX})
        Fails([&] {
            SharedPositionGroupView(std::span(original).first(hs), size, 2);
        });
    for (size_t docs : {0, 257})
        Fails([&] { SharedPositionHeaderSize(original, docs); });
    for (auto [offset, value] :
         std::array<std::pair<size_t, uint8_t>, 7>{{{0, 0x42},
                                                    {1, 9},
                                                    {2, 33},
                                                    {3, 0},
                                                    {4, 3},
                                                    {5, 0x80},
                                                    {hs - 1, 33}}}) {
        auto corrupt = original;
        corrupt[offset] = value;
        Fails([&] {
            SharedPositionGroupView(
                std::span(corrupt).first(hs), corrupt.size(), 2);
        });
    }

    // Nonminimal metadata widths are corruption even when all fields fit.
    for (const std::vector<uint8_t> header :
         {std::vector<uint8_t>{0x43, 1, 0, 1, 0, 0, 0},
          {0x43, 0, 1, 1, 0, 0, 0}})
        Fails([&] { SharedPositionGroupView(header, header.size(), 1); });

    const SharedPositionGroupView view{
        std::span(original).first(hs), original.size(), 2};
    const auto block = view.Block(0);
    std::array<uint32_t, 128> output{};
    const auto body =
        std::span(original).subspan(block.bytes.offset, block.bytes.length);
    for (size_t n = 0; n < body.size(); ++n)
        Fails([&] { view.DecodeBlock(0, body.first(n), output); });

    auto corrupt = std::vector<uint8_t>(body.begin(), body.end());
    std::fill(corrupt.begin(), corrupt.end(), 0);
    Fails([&] { view.DecodeBlock(0, corrupt, output); });

    corrupt.assign(body.begin(), body.end());
    corrupt[12] |= 1;  // Delta #3 is padding: lane 3, first bit.
    Fails([&] { view.DecodeBlock(0, corrupt, output); });

    view.DecodeBlock(0, body, output);
    Require(output[0] == 0 && output[1] == 1 && output[2] == 2,
            "failed to reuse immutable view");

    for (const Rows rows : {Rows{},
                            Rows(257, {0}),
                            Rows{{}},
                            Rows{{2, 1}},
                            Rows(1, std::vector<uint32_t>(257))})
        Fails([&] { EncodeSharedPositionGroup(Spans(rows)); },
              milvus::UnexpectedError);
}

void
ReaderDocuments() {
    Rows rows(256);
    for (size_t i = 0; i < rows.size(); ++i) {
        rows[i].resize(1 + i % 256);
        for (size_t p = 0; p < rows[i].size(); ++p) rows[i][p] = i + p / 2;
    }

    const auto bytes = EncodeSharedPositionGroup(Spans(rows));
    const auto header =
        std::span(bytes).first(SharedPositionHeaderSize(bytes, rows.size()));
    SharedPositionReader reader(header, bytes.size(), rows.size());
    const SharedPositionGroupView layout(header, bytes.size(), rows.size());
    size_t reads = 0;
    const auto read = [&](Region block) {
        ++reads;
        return std::span<const uint8_t>(bytes).subspan(block.offset,
                                                       block.length);
    };

    std::optional<PositionCursor> detached;
    for (size_t d = 0; d < rows.size(); ++d) {
        reject_allocation = true;
        Require(reader.Count(d) == rows[d].size(),
                "shared metadata count differs");
        auto cursor = PositionCursor(reader, d, read);
        if (d == 0)
            detached.emplace(std::move(cursor));
        else {
            auto moved = std::move(cursor);
            for (auto expected : rows[d])
                Require(moved.Next() == expected, "shared cursor scan differs");
            Require(!moved.Next() && !moved.Seek(0),
                    "shared cursor EOF rewound");
        }
        reject_allocation = false;
    }

    Require(reads == layout.BlockCount(),
            "shared block was fetched more than once in a forward scan");
    Require(detached->Next() == rows[0][0] && !detached->Next(),
            "detached shared cursor changed");

    for (const auto ordinal : {rows.size(), SIZE_MAX}) {
        SharedPositionReader invalid(header, bytes.size(), rows.size());
        Fails([&] { invalid.Count(ordinal); }, milvus::UnexpectedError);
        Fails([&] { invalid.RequiredBytes(ordinal); }, milvus::UnexpectedError);
    }

    for (size_t d = rows.size(); d-- > 0;) {
        Require(reader.Count(d) == rows[d].size(),
                "reverse shared metadata count differs");
        auto cursor = PositionCursor(reader, d, read);
        auto moved = std::move(cursor);
        const auto* value = moved.Seek(rows[d].back());
        Require(value && *value == rows[d].back(),
                "shared seek differs after move");
        value = moved.Seek(0);
        Require(value && *value == rows[d].back(), "shared seek rewound");
    }

    const auto zero = EncodeSharedPositionGroup(Spans(Rows(256, {0, 0})));
    SharedPositionReader zeros{
        std::span(zero).first(SharedPositionHeaderSize(zero, 256)),
        zero.size(),
        256};
    auto cursor =
        PositionCursor(zeros, 200, [](Region) -> std::span<const uint8_t> {
            throw std::runtime_error("zero-width block requested I/O");
        });
    Require(cursor.Next() == 0 && cursor.Next() == 0 && !cursor.Next(),
            "zero-width shared positions differ");
}

void
ReaderCursorStarts() {
    Rows rows{{0},
              {UINT32_MAX},
              {0, 0, 2, 2, 5, UINT32_MAX, UINT32_MAX},
              std::vector<uint32_t>(256)};
    for (size_t i = 0; i < 256; ++i) rows.back()[i] = i / 2;
    rows.back().back() = UINT32_MAX;
    const auto bytes = EncodeSharedPositionGroup(Spans(rows));
    SharedPositionReader reader{
        std::span(bytes).first(SharedPositionHeaderSize(bytes, rows.size())),
        bytes.size(),
        rows.size()};
    const auto read = [&](Region block) {
        return std::span<const uint8_t>(bytes).subspan(block.offset,
                                                       block.length);
    };

    for (size_t d = 0; d < rows.size(); ++d) {
        const auto& row = rows[d];
        auto scan = PositionCursor(reader, d, read);
        for (auto expected : row) {
            Require(scan.Next() == expected, "first or later Next differs");
            const auto* held = scan.Seek(0);
            Require(held && *held == expected,
                    "Seek after Next changed its current position");
        }
        Require(!scan.Next() && !scan.Seek(0), "scanned shared cursor rewound");

        for (uint32_t target : {0u, 1u, 2u, 4u, UINT32_MAX - 1, UINT32_MAX}) {
            auto source = PositionCursor(reader, d, read);
            auto cursor = std::move(source);
            const auto first = std::lower_bound(row.begin(), row.end(), target);
            const auto* found = cursor.Seek(target);
            Require(first == row.end() ? !found : found && *found == *first,
                    "first shared Seek differs");
            for (auto expected = first; expected != row.end(); ++expected) {
                if (expected != first)
                    Require(cursor.Next() == *expected,
                            "Next after Seek skipped a position");
                found = cursor.Seek(0);
                Require(found && *found == *expected, "shared Seek rewound");
            }
            Require(!cursor.Next() && !cursor.Seek(0), "shared EOF differs");
            auto ended = std::move(cursor);
            Require(!ended.Next() && !ended.Seek(UINT32_MAX),
                    "moved shared EOF differs");
        }
    }
}

void
ReaderCorruption() {
    const auto original = EncodeSharedPositionGroup(
        Spans(Rows{{UINT32_MAX, UINT32_MAX}, {UINT32_MAX}}));
    const auto hs = SharedPositionHeaderSize(original, 2);
    for (int fault = 0; fault < 3; ++fault) {
        auto bytes = original;
        if (fault == 0)
            bytes[hs + 4] =
                1;  // A second delta overflows the document's uint32 prefix sum.
        if (fault == 1)
            bytes[5] ^=
                2;  // Valid metadata width, wrong first document endpoint.
        SharedPositionReader reader{
            std::span(bytes).first(hs), bytes.size(), 2};
        Fails(
            [&] {
                PositionCursor(
                    reader, 0, [&](Region block) -> std::span<const uint8_t> {
                        if (fault == 2)
                            throw milvus::SegcoreError(
                                milvus::FileReadFailed,
                                "injected shared block read");
                        return std::span(bytes).subspan(block.offset,
                                                        block.length);
                    });
            },
            fault == 2 ? milvus::FileReadFailed : milvus::DataFormatBroken);
    }

    SharedPositionReader truncated{
        std::span(original).first(hs), original.size(), 2};
    Fails([&] {
        PositionCursor(truncated,
                       0,
                       std::span<const uint8_t>(original).first(hs),
                       nullptr);
    });

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    SharedPositionReader reader{
        std::span(original).first(hs), original.size(), 2};
    Fails(
        [&] {
            PositionCursor(
                reader,
                0,
                [&](Region block) {
                    source.requestCancellation();
                    return std::span<const uint8_t>(original).subspan(
                        block.offset, block.length);
                },
                &context);
        },
        milvus::FollyCancel);
}

// A wrapped sum must fail even when its low 32 bits match the declared endpoint.
void
ReaderOverflow() {
    for (size_t count : {16, 17, 127, 128, 129, 255, 256}) {
        for (unsigned width : {30, 31, 32}) {
            const uint32_t endpoint = count == 129 ? 1 : 0;
            auto bytes = EncodeSharedPositionGroup(
                Spans(Rows(1, std::vector<uint32_t>(count, endpoint))));
            const auto hs = SharedPositionHeaderSize(bytes, 1);
            const auto blocks = (count + 127) / 128;
            bytes.resize(hs);
            for (size_t block = 0; block < blocks; ++block) {
                std::array<uint32_t, 128> gaps{};
                if (count == 129 && block == 1)
                    gaps[0] = 1;
                if (block == (count - 5) / 128) {
                    if (width == 30) {
                        gaps[0] = 4;
                        std::fill_n(gaps.begin() + 1, 4, (1u << 30) - 1);
                    }
                    if (width == 31) {
                        gaps[0] = 2;
                        gaps[1] = gaps[2] = (1u << 31) - 1;
                    }
                    if (width == 32) {
                        gaps[0] = gaps[1] = 1u << 31;
                    }
                }

                std::array<uint8_t, 512> body;
                const auto bits = EncodePositionDeltas128(gaps, body);
                bytes[hs - blocks + block] = bits;
                bytes.insert(
                    bytes.end(), body.begin(), body.begin() + 16 * bits);
            }

            SharedPositionReader reader{
                std::span(bytes).first(hs), bytes.size(), 1};
            std::array<uint32_t, 256> output;
            size_t reads = 0;
            Fails([&] {
                reader.ReadDocument(
                    0,
                    [&](Region block) {
                        ++reads;
                        return std::span<const uint8_t>(bytes).subspan(
                            block.offset, block.length);
                    },
                    output,
                    nullptr);
            });
            Require(reads == 1, "overflow read another position block");
        }
    }
}

void
Cancellation() {
    const Rows rows{{0, 1}, {1, 2}};
    const auto spans = Spans(rows);
    folly::CancellationSource source;
    milvus::OpContext context;
    context.cancellation_token = source.getToken();
    source.requestCancellation();
    Fails([&] { EncodeSharedPositionGroup(spans, &context); },
          milvus::FollyCancel);

    folly::CancellationSource during;
    context.cancellation_token = during.getToken();
    cancel_on_allocation = &during;
    Fails([&] { EncodeSharedPositionGroup(spans, &context); },
          milvus::FollyCancel);
    Require(cancel_on_allocation == nullptr,
            "allocation cancellation did not fire");

    reject_allocation = true;
    bool allocation_failed = false;
    try {
        (void)EncodeSharedPositionGroup(spans);
    } catch (const std::bad_alloc&) {
        allocation_failed = true;
    }
    reject_allocation = false;
    Require(allocation_failed, "writer ignored allocation failure");

    Check(rows);
}
}  // namespace

TEST(AvocetSharedPositions, Contracts) {
    GuardedBlockOffsets();
    Boundaries();
    Invalid();
    Cancellation();
    ReaderDocuments();
    ReaderCursorStarts();
    ReaderCorruption();
    ReaderOverflow();
}
