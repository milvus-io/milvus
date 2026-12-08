// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "position/document_positions.h"
#include "base/byte_build_record.h"
#include "storage/build_payload.h"
#include "position/position_list.h"
#include "common/OpContext.h"
#include "common/EasyAssert.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <new>
#include <random>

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

// Produce the historical fixed-reference layout independently of the current writer.
std::vector<uint8_t>
LegacyGroup(std::span<const std::span<const uint32_t>> rows) {
    const auto header = 8 + 20 * rows.size();
    std::vector<uint8_t> bytes(header, 0);
    for (size_t i = 0; i < rows.size(); ++i) {
        if (rows[i].size() > 1) {
            const auto list = EncodePositionList(rows[i]);
            bytes.insert(bytes.end(), list.begin(), list.end());
        }
        Write(bytes, 8 + 20 * i, rows[i].size(), 8);
        Write(bytes, 16 + 20 * i, rows[i].back(), 4);
        Write(bytes, 20 + 20 * i, bytes.size() - header, 8);
    }
    return bytes;
}

bool
HeaderPrefixes() {
    struct Case {
        std::vector<uint8_t> prefix;
        size_t documents, size;
    };

    const std::array<Case, 6> cases{{{{0}, 256, 5128},
                                     {{0x40, 0x21, 4}, 256, 1795},
                                     {{0x41, 0x21, 1}, 256, 1027},
                                     {{0x42, 2, 3, 9}, 256, 452},
                                     {{0x80}, 256, 1},
                                     {{0xa0}, 256, 1025}}};
    for (const auto& c : cases) {
        if (DocumentPositionHeaderSizeFromPrefix(c.prefix, c.documents) !=
            c.size)
            return false;
        for (size_t n = 0; n < c.prefix.size(); ++n)
            if (!Fails(
                    [&] {
                        DocumentPositionHeaderSizeFromPrefix(
                            std::span(c.prefix).first(n), c.documents);
                    },
                    milvus::DataFormatBroken))
                return false;
        if (c.size > c.prefix.size() &&
            !Fails([&] { DocumentPositionHeaderSize(c.prefix, c.documents); },
                   milvus::DataFormatBroken))
            return false;
    }

    for (const std::vector<uint8_t> p : {std::vector<uint8_t>{0xff},
                                         {0x41, 0, 1},
                                         {0x41, 0x11, 5},
                                         {0x42, 32, 32, 32}})
        if (!Fails([&] { DocumentPositionHeaderSizeFromPrefix(p, 256); },
                   milvus::DataFormatBroken))
            return false;
    for (size_t n : {0, 257})
        if (!Fails(
                [&] {
                    DocumentPositionHeaderSizeFromPrefix(
                        std::array<uint8_t, 1>{0}, n);
                },
                milvus::DataFormatBroken))
            return false;
    return true;
}

// Non-position record fields are deliberately unrelated to the encoded document order.
template <class Record>
bool
BorrowedRecords(const std::vector<std::vector<uint32_t>>& values,
                std::span<const uint8_t> expected) {
    size_t count = 0;
    for (const auto& row : values) count += row.size();
    std::vector<Record> records;
    records.reserve(count);
    std::array<std::span<const Record>, 256> documents;
    for (size_t i = 0; i < values.size(); ++i) {
        const auto begin = records.size();
        for (const auto position : values[i]) {
            if constexpr (std::is_same_v<Record, ByteKeyDocument>)
                records.push_back({"ignored", UINT32_MAX, position});
            else
                records.push_back({123, 19, 37, UINT32_MAX, position});
        }
        documents[i] =
            std::span<const Record>(records).subspan(begin, values[i].size());
    }

    const std::array<uint8_t, 11> prefix{3, 1, 4};
    for (const auto directory : {"", "/tmp"}) {
        BuildPayload payload(directory);
        payload.Append(prefix, nullptr);
        const auto region = AppendDocumentPositionGroup(
            payload, std::span(documents).first(values.size()));
        if (region.offset != prefix.size() || region.length != expected.size())
            return false;

        payload.Seal(nullptr);
        const auto bytes = payload.Bytes();
        if (!std::ranges::equal(bytes.first(prefix.size()), prefix) ||
            !std::ranges::equal(bytes.subspan(region.offset, region.length),
                                expected))
            return false;
    }
    return true;
}

// Record gathering must retain validation and poison the same output on failure.
template <class Record>
bool
BorrowedFailures() {
    std::vector<Record> records(257);
    for (auto& record : records) record.position = 7;
    records.back().position = 6;
    const std::array<std::span<const Record>, 1> documents{records};
    for (const auto directory : {"", "/tmp"}) {
        BuildPayload payload(directory);
        if (!Fails([&] { AppendDocumentPositionGroup(payload, documents); },
                   milvus::UnexpectedError) ||
            !Fails([&] { payload.Seal(nullptr); }, milvus::UnexpectedError))
            return false;

        BuildPayload allocation(directory);
        fail_allocation = true;
        bool failed = false;
        try {
            AppendDocumentPositionGroup(allocation, documents);
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        fail_allocation = false;
        if (!failed ||
            !Fails([&] { allocation.Seal(nullptr); }, milvus::UnexpectedError))
            return false;
    }
    return true;
}

// The callback is a forward-only source: no full input span reaches the encoder.
bool
StreamedGroup(const std::vector<std::vector<uint32_t>>& values,
              std::span<const uint8_t> expected) {
    std::array<PositionDocumentSummary, 256> summaries;
    for (size_t i = 0; i < values.size(); ++i)
        summaries[i] = {values[i].size(), values[i].back()};
    const std::array<uint8_t, 3> prefix{7, 3, 1};
    for (const auto directory : {"", "/tmp"}) {
        BuildPayload payload(directory);
        payload.Append(prefix, nullptr);
        size_t document = 0, offset = 0;
        const auto read = [&](size_t ordinal, std::span<uint32_t> block) {
            if (ordinal != document || block.empty() || block.size() > 256 ||
                block.size() !=
                    std::min(size_t{256}, values[document].size() - offset))
                throw std::runtime_error(
                    "streamed position read order or extent differs");
            std::copy_n(
                values[document].begin() + offset, block.size(), block.begin());
            offset += block.size();
            if (offset == values[document].size()) {
                ++document;
                offset = 0;
            }
            return block.size();
        };

        const auto region = AppendDocumentPositionGroup(
            payload, std::span(summaries).first(values.size()), read);
        if (document != values.size() || offset != 0 ||
            region.offset != prefix.size() || region.length != expected.size())
            return false;

        payload.Seal(nullptr);
        if (!std::ranges::equal(payload.Bytes().first(prefix.size()), prefix) ||
            !std::ranges::equal(payload.Bytes().subspan(region.offset),
                                expected))
            return false;
    }
    return true;
}

// Faults are injected by the value producer, including after the final block.
bool
StreamedFailures() {
    for (const auto directory : {"", "/tmp"}) {
        for (uint64_t count : {1, 2, 256, 257, 8193}) {
            for (unsigned fault = 0; fault < 8; ++fault) {
                folly::CancellationSource cancel;
                milvus::OpContext context(cancel.getToken());
                BuildPayload payload(directory);
                const std::array<PositionDocumentSummary, 1> documents{
                    {{count, uint32_t(count - 1)}}};
                uint64_t consumed = 0;

                const auto read = [&](size_t,
                                      std::span<uint32_t> block) -> size_t {
                    for (size_t i = 0; i < block.size(); ++i)
                        block[i] = consumed + i;
                    consumed += block.size();
                    if (fault == 0)
                        return block.size() - 1;
                    if (fault == 1)
                        return block.size() + 1;
                    if (fault == 2 && consumed == count)
                        ++block.back();
                    if (fault == 3)
                        throw milvus::SegcoreError(milvus::FileReadFailed,
                                                   "position source sentinel");
                    if (fault == 4)
                        throw std::bad_alloc();
                    if (fault == 5)
                        throw std::runtime_error("position source sentinel");
                    if (fault == 6 || (fault == 7 && consumed == count))
                        cancel.requestCancellation();
                    return block.size();
                };

                bool failed = false;
                try {
                    AppendDocumentPositionGroup(
                        payload, documents, read, &context);
                } catch (const milvus::SegcoreError& e) {
                    failed = e.get_error_code() ==
                             (fault < 3    ? milvus::UnexpectedError
                              : fault == 3 ? milvus::FileReadFailed
                                           : milvus::FollyCancel);
                } catch (const std::bad_alloc&) {
                    failed = fault == 4;
                } catch (const std::runtime_error& e) {
                    failed = fault == 5 && std::string_view(e.what()) ==
                                               "position source sentinel";
                }

                if (!failed || !Fails([&] { payload.Seal(nullptr); },
                                      milvus::UnexpectedError))
                    return false;
            }
        }

        for (size_t count : {2, 257}) {
            BuildPayload payload(directory);
            const std::array<PositionDocumentSummary, 1> documents{
                {{count, 6}}};
            size_t consumed = 0;
            const auto read = [&](size_t, std::span<uint32_t> block) {
                std::fill(block.begin(), block.end(), 7);
                consumed += block.size();
                if (consumed == count)
                    block.back() = 6;
                return block.size();
            };
            if (!Fails(
                    [&] {
                        AppendDocumentPositionGroup(payload, documents, read);
                    },
                    milvus::UnexpectedError) ||
                !Fails([&] { payload.Seal(nullptr); }, milvus::UnexpectedError))
                return false;
        }

        for (size_t count : {0, 1, 257}) {
            BuildPayload payload(directory);
            std::array<PositionDocumentSummary, 257> documents{};
            bool called = false;
            const auto read = [&](size_t, std::span<uint32_t>) {
                called = true;
                return size_t{0};
            };
            if (!Fails(
                    [&] {
                        AppendDocumentPositionGroup(
                            payload, std::span(documents).first(count), read);
                    },
                    milvus::UnexpectedError) ||
                called ||
                !Fails([&] { payload.Seal(nullptr); }, milvus::UnexpectedError))
                return false;
        }

        const std::array<PositionDocumentSummary, 1> single{{{1, 0}}};
        BuildPayload missing(directory);
        if (!Fails([&] { AppendDocumentPositionGroup(missing, single, {}); },
                   milvus::UnexpectedError) ||
            !Fails([&] { missing.Seal(nullptr); }, milvus::UnexpectedError))
            return false;

        BuildPayload cancelled(directory);
        folly::CancellationSource source;
        source.requestCancellation();
        milvus::OpContext context(source.getToken());
        bool called = false;
        const auto read = [&](size_t, std::span<uint32_t>) {
            called = true;
            return size_t{0};
        };

        if (!Fails(
                [&] {
                    AppendDocumentPositionGroup(
                        cancelled, single, read, &context);
                },
                milvus::FollyCancel) ||
            called ||
            !Fails([&] { cancelled.Seal(nullptr); }, milvus::UnexpectedError))
            return false;
    }
    return true;
}

bool
Check(const std::vector<std::vector<uint32_t>>& values) {
    std::vector<std::span<const uint32_t>> spans;
    spans.reserve(values.size());
    for (const auto& row : values) spans.emplace_back(row);

    const auto bytes = EncodeDocumentPositionGroup(spans);
    if (!StreamedGroup(values, bytes) ||
        !BorrowedRecords<ByteKeyDocument>(values, bytes) ||
        !BorrowedRecords<ByteKeyOffsetDocument>(values, bytes))
        return false;

    const auto size = DocumentPositionHeaderSize(bytes, values.size());
    const std::vector<uint8_t> header(bytes.begin(), bytes.begin() + size);
    fail_allocation = true;
    try {
        DocumentPositionGroupView view(header, bytes.size(), values.size());
        uint64_t end = size;
        for (size_t i = 0; i < values.size(); ++i) {
            const auto ref = view.Document(i);
            if (ref.count != values[i].size() || ref.last != values[i].back() ||
                ref.list.offset != end)
                throw std::runtime_error("reference differs");
            end += ref.list.length;
            if (ref.count == 1) {
                if (ref.list.length)
                    throw std::runtime_error("singleton is external");
            } else {
                PositionCursor cursor{
                    std::span(bytes).subspan(ref.list.offset, ref.list.length),
                    ref.count,
                    ref.last,
                    nullptr,
                    ref.encoding};
                for (auto value : values[i])
                    if (cursor.Next() != value)
                        throw std::runtime_error("positions differ");
                if (cursor.Next())
                    throw std::runtime_error("extra position");
            }
        }
        if (end != bytes.size())
            throw std::runtime_error("payload not covered");
    } catch (...) {
        fail_allocation = false;
        throw;
    }
    fail_allocation = false;

    DocumentPositionGroupView view(header, bytes.size(), values.size());
    for (size_t i = 0; i < values.size(); ++i) {
        const auto ref = view.Document(i);
        if (ref.count <= 1)
            continue;
        if (ref.encoding == PositionEncoding::Block) {
            const std::vector<uint8_t> selected(
                bytes.begin() + ref.list.offset,
                bytes.begin() + ref.list.offset + ref.list.length);
            PositionCursor cursor(
                selected, ref.count, ref.last, nullptr, ref.encoding);
            for (auto value : values[i])
                if (cursor.Next() != value)
                    return false;
            if (cursor.Next())
                return false;
            continue;
        }

        const auto list_header_size = PositionListHeaderSize(ref.count);
        const std::vector<uint8_t> list_header(
            bytes.begin() + ref.list.offset,
            bytes.begin() + ref.list.offset + list_header_size);
        PositionListLayout layout(
            list_header, ref.list.length, ref.count, ref.last);
        const auto group = layout.Group(layout.GroupCount() - 1);
        const auto begin = ref.list.offset + group.offset;
        const std::vector<uint8_t> selected(
            bytes.begin() + begin, bytes.begin() + begin + group.length);
        auto cursor = PositionCursor::FromGroup(selected, group);
        for (size_t ordinal = values[i].size() - group.count;
             ordinal < values[i].size();
             ++ordinal)
            if (cursor.Next() != values[i][ordinal])
                return false;
        if (cursor.Next())
            return false;
    }

    return Fails([&] { view.Document(values.size()); },
                 milvus::UnexpectedError);
}

bool
FixturesAndBoundaries() {
    const std::array<uint32_t, 1> seven{7};
    const std::array<std::span<const uint32_t>, 1> one{seven};
    const std::vector<uint8_t> expected{0, 0, 0, 0, 0, 0, 0, 0, 1, 0,
                                        0, 0, 0, 0, 0, 0, 7, 0, 0, 0,
                                        0, 0, 0, 0, 0, 0, 0, 0};
    if (EncodeDocumentPositionGroup(one) != std::vector<uint8_t>({0x83, 7}) ||
        DocumentPositionHeaderSize(256) != 5128)
        return false;
    const DocumentPositionGroupView legacy(expected, expected.size(), 1);
    if (legacy.Document(0).last != 7 || legacy.Document(0).count != 1 ||
        DocumentPositionGroupSize(expected, 1) != expected.size())
        return false;

    const std::array<uint32_t, 2> zeros{0, 0};
    const std::array<std::span<const uint32_t>, 1> two{zeros};
    const std::vector<uint8_t> external{
        0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 16, 0,
        0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0,  0};
    const std::vector<uint8_t> legacy_compact{
        0x40, 0x11, 0, 2, 16, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0};
    const std::vector<uint8_t> compact{0x41, 0x11, 0, 2, 2, 0, 0};
    const DocumentPositionGroupView old_compact{
        std::span(legacy_compact).first(5), legacy_compact.size(), 1};
    const auto old_ref = old_compact.Document(0);
    PositionCursor old_compact_cursor{
        std::span(legacy_compact)
            .subspan(old_ref.list.offset, old_ref.list.length),
        old_ref.count,
        old_ref.last,
        nullptr,
        old_ref.encoding};
    if (old_ref.encoding != PositionEncoding::List ||
        old_compact_cursor.Next() != 0 || old_compact_cursor.Next() != 0 ||
        old_compact_cursor.Next())
        return false;
    if (EncodeDocumentPositionGroup(two) != compact ||
        LegacyGroup(two) != external ||
        DocumentPositionGroupSize(external, 1) != external.size() ||
        DocumentPositionGroupSize(compact, 1) != compact.size())
        return false;

    const DocumentPositionGroupView legacy_external{
        std::span(external).first(28), external.size(), 1};
    const auto ref = legacy_external.Document(0);
    PositionCursor old{
        std::span(external).subspan(ref.list.offset, ref.list.length),
        ref.count,
        ref.last};
    if (old.Next() != 0 || old.Next() != 0 || old.Next())
        return false;

    if (!Check({{0}, {UINT32_MAX}, {0, 0}, {UINT32_MAX, UINT32_MAX}}))
        return false;
    if (!Check(std::vector<std::vector<uint32_t>>(256, {UINT32_MAX})))
        return false;
    for (size_t count : {2, 255, 256, 257, 8192, 8193}) {
        const std::vector<uint32_t> values(count, UINT32_MAX);
        const std::array<std::span<const uint32_t>, 2> rows{zeros, values};
        const auto encoded = EncodeDocumentPositionGroup(rows);
        const DocumentPositionGroupView view{
            std::span(encoded).first(DocumentPositionHeaderSize(encoded, 2)),
            encoded.size(),
            2};
        if (view.Document(0).encoding != PositionEncoding::Block ||
            view.Document(1).encoding != (count <= 256
                                              ? PositionEncoding::Block
                                              : PositionEncoding::List) ||
            !Check({{0, 0}, values}))
            return false;
    }

    std::mt19937_64 random(7641);
    for (size_t count : {1, 2, 255, 256}) {
        std::vector<std::vector<uint32_t>> rows(count);
        for (auto& row : rows) {
            row.resize(1 + random() % 600);
            uint32_t value = random() % 10;
            for (auto& p : row) {
                value += random() % 20;
                p = value;
            }
        }
        rows.back().assign(100000, UINT32_MAX);
        if (!Check(rows))
            return false;
    }
    return true;
}

bool
CompactMixedSize() {
    const std::array<uint32_t, 2> zero{0, 0};
    const std::vector<std::span<const uint32_t>> rows(256, zero);
    const auto encoded = EncodeDocumentPositionGroup(rows);
    if (encoded.size() > 964) {
        std::cerr << "mixed group should use at most 964 bytes, got "
                  << encoded.size() << '\n';
        return false;
    }

    // Preserve corruption checks for the historical byte-reference format.
    std::vector<uint8_t> bytes(1283, 0);
    bytes[0] = 0x41;
    bytes[1] = 0x21;
    for (size_t i = 0; i < 256; ++i) {
        bytes[3 + 3 * i] = 2;
        Write(bytes, 4 + 3 * i, 2 * (i + 1), 2);
    }

    const auto header = DocumentPositionHeaderSize(bytes, rows.size());
    for (size_t length = 0; length < header; ++length)
        if (!Fails(
                [&] {
                    DocumentPositionGroupView bad{
                        std::span(bytes).first(length),
                        bytes.size(),
                        rows.size()};
                },
                milvus::DataFormatBroken))
            return false;

    for (const auto [offset, value] : std::array<std::array<size_t, 2>, 4>{
             {{3, 0}, {3, 1}, {4, 255}, {7, 0}}}) {
        auto corrupt = bytes;
        corrupt[offset] = value;
        if (!Fails(
                [&] {
                    DocumentPositionGroupView bad{
                        std::span(corrupt).first(header),
                        corrupt.size(),
                        rows.size()};
                },
                milvus::DataFormatBroken))
            return false;
    }
    if (!Fails(
            [&] {
                DocumentPositionGroupSize(
                    std::span(bytes).first(bytes.size() - 1), rows.size());
            },
            milvus::DataFormatBroken))
        return false;

    for (uint64_t length : {uint64_t{1}, uint64_t{1090}}) {
        std::vector<uint8_t> header{0x41, 0x21, 0, 2, 0, 0};
        Write(header, 4, length, 2);
        if (!Fails(
                [&] {
                    DocumentPositionGroupView bad(
                        header, header.size() + length, 1);
                },
                milvus::DataFormatBroken))
            return false;
    }
    return true;
}

// Independent bit-at-a-time fixture writer, including nonminimal legal widths.
std::vector<uint8_t>
PackedReferences(unsigned count_bits,
                 unsigned last_bits,
                 unsigned end_bits,
                 std::span<const std::array<uint64_t, 3>> records) {
    std::vector<uint8_t> bytes(
        4 + (records.size() * (count_bits + last_bits + end_bits) + 7) / 8, 0);
    bytes[0] = 0x42;
    bytes[1] = count_bits;
    bytes[2] = last_bits;
    bytes[3] = end_bits;
    size_t bit = 32;
    for (const auto& record : records) {
        const std::array<unsigned, 3> widths{count_bits, last_bits, end_bits};
        for (size_t field = 0; field < 3; ++field)
            for (unsigned b = 0; b < widths[field]; ++b, ++bit)
                bytes[bit / 8] |= ((record[field] >> b) & 1u) << (bit % 8);
    }
    return bytes;
}

bool
PackedMixedReferences() {
    for (size_t documents : {1, 2, 7, 8, 255, 256}) {
        const std::vector<std::array<uint64_t, 3>> records(documents,
                                                           {1, 0, 0});
        const auto packed = PackedReferences(1, 0, 1, records);
        const DocumentPositionGroupView view(packed, packed.size(), documents);
        if (DocumentPositionGroupSize(packed, documents) != packed.size())
            return false;
        for (size_t i = 0; i < documents; ++i) {
            const auto ref = view.Document(i);
            if (ref.count != 1 || ref.last || ref.list.length ||
                ref.list.offset != packed.size())
                return false;
        }
    }

    const std::array<uint32_t, 1> one{1};
    const std::array<uint32_t, 2> two{0, 2};
    const std::array<std::span<const uint32_t>, 2> rows{one, two};
    const std::vector<uint8_t> legacy{0x42, 2, 2, 4, 0x05, 0x3a, 0, 2, 8};
    const DocumentPositionGroupView old{
        std::span(legacy).first(6), legacy.size(), 2};
    const auto ref = old.Document(1);
    PositionCursor old_cursor{
        std::span(legacy).subspan(ref.list.offset, ref.list.length),
        ref.count,
        ref.last,
        nullptr,
        ref.encoding};
    if (DocumentPositionGroupSize(legacy, 2) != legacy.size() ||
        old_cursor.Next() != 0 || old_cursor.Next() != 2 || old_cursor.Next())
        return false;

    const std::vector<uint8_t> expected{0x42, 2, 2, 4, 0x05, 0x2a, 2, 0};
    if (EncodeDocumentPositionGroup(rows) != expected ||
        DocumentPositionGroupSize(expected, 2) != expected.size() ||
        !Check({{1}, {0, 2}}))
        return false;

    const std::array<std::span<const uint32_t>, 1> single{two};
    auto first = EncodeDocumentPositionGroup(single);
    if (first != std::vector<uint8_t>({0x42, 2, 2, 4, 0x2a, 2, 0}))
        return false;
    const auto first_size = first.size();
    first.insert(first.end(), expected.begin(), expected.end());
    if (DocumentPositionGroupSize(first, 1) != first_size)
        return false;

    const std::array<uint32_t, 2> nearby{1, 2};
    const std::vector<std::span<const uint32_t>> word_rows(256, nearby);
    if (EncodeDocumentPositionGroup(word_rows)[0] != 0x41) {
        std::cerr
            << "word-sized references must retain the inline byte lookup\n";
        return false;
    }

    std::mt19937 random(48631);
    for (unsigned trial = 0; trial < 400; ++trial) {
        const unsigned count_bits = 2 + random() % 53;
        const unsigned last_bits =
            random() % (std::min(32u, 54 - count_bits) + 1);
        const unsigned end_bits = 2 + random() % (55 - count_bits - last_bits);
        const size_t documents =
            std::min(uint64_t{256}, ((uint64_t{1} << end_bits) - 1) / 2);
        const uint32_t last = (uint64_t{1} << last_bits) - 1;
        std::vector<std::array<uint64_t, 3>> records(documents);
        for (size_t i = 0; i < documents; ++i)
            records[i] = {2, last, 2 * (i + 1)};

        const auto packed =
            PackedReferences(count_bits, last_bits, end_bits, records);
        for (size_t alignment = 0; alignment < 8; ++alignment) {
            std::vector<uint8_t> backing(alignment + packed.size(), 0);
            std::copy(
                packed.begin(), packed.end(), backing.begin() + alignment);
            const auto header = std::span(backing).subspan(alignment);
            fail_allocation = true;
            try {
                const DocumentPositionGroupView view(
                    header, header.size() + 2 * documents, documents);
                for (size_t i = documents; i--;) {
                    const auto ref = view.Document(i);
                    if (ref.count != 2 || ref.last != last ||
                        ref.list.offset != header.size() + 2 * i ||
                        ref.list.length != 2 ||
                        ref.encoding != PositionEncoding::Block)
                        throw std::runtime_error("packed reference differs");
                }
            } catch (...) {
                fail_allocation = false;
                throw;
            }
            fail_allocation = false;
        }

        for (size_t size = 0; size < packed.size(); ++size)
            if (!Fails(
                    [&] {
                        DocumentPositionGroupView view{
                            std::span(packed).first(size),
                            packed.size() + 2 * documents,
                            documents};
                    },
                    milvus::DataFormatBroken))
                return false;

        const auto used = documents * (count_bits + last_bits + end_bits) % 8;
        if (used) {
            auto bad = packed;
            bad.back() |= 1u << used;
            if (!Fails(
                    [&] {
                        DocumentPositionGroupView view(
                            bad, bad.size() + 2 * documents, documents);
                    },
                    milvus::DataFormatBroken))
                return false;
        }
    }

    for (const auto widths : {std::array<unsigned, 3>{0, 0, 2},
                              {2, 0, 0},
                              {2, 33, 2},
                              {32, 0, 25}}) {
        const std::array<uint8_t, 4> bad{0x42,
                                         static_cast<uint8_t>(widths[0]),
                                         static_cast<uint8_t>(widths[1]),
                                         static_cast<uint8_t>(widths[2])};
        if (!Fails([&] { DocumentPositionHeaderSize(bad, 1); },
                   milvus::DataFormatBroken))
            return false;
    }

    for (const auto record : {std::array<uint64_t, 3>{0, 0, 2},
                              {1, 0, 2},
                              {2, 0, 1},
                              {2, 0, 1090}}) {
        const auto bad = PackedReferences(
            2, 0, 12, std::array<std::array<uint64_t, 3>, 1>{record});
        if (!Fails(
                [&] {
                    DocumentPositionGroupView view(
                        bad, bad.size() + record[2], 1);
                },
                milvus::DataFormatBroken))
            return false;
    }

    const auto reversed = PackedReferences(
        2,
        0,
        3,
        std::array<std::array<uint64_t, 3>, 2>{{{2, 0, 4}, {2, 0, 2}}});
    if (!Fails(
            [&] {
                DocumentPositionGroupView view(
                    reversed, reversed.size() + 4, 2);
            },
            milvus::DataFormatBroken))
        return false;

    const uint64_t count = uint64_t{1} << 29;
    const auto length = PositionListHeaderSize(count) + 8 * (count / 256);
    const auto wide = PackedReferences(
        30,
        0,
        26,
        std::array<std::array<uint64_t, 3>, 1>{{{count, 0, length}}});
    const DocumentPositionGroupView view(wide, wide.size() + length, 1);
    return view.Document(0).count == count &&
           view.Document(0).list.length == length &&
           view.Document(0).encoding == PositionEncoding::List;
}

// Exercise wide metadata without allocating the corresponding position payload.
bool
CompactReferenceWidths() {
    for (const uint8_t tag : {0x40, 0x41})
        for (unsigned count_width = 1; count_width <= 8; ++count_width) {
            const uint64_t count =
                count_width == 1 ? 2 : uint64_t{1} << (8 * (count_width - 1));
            const auto length = PositionListHeaderSize(count) +
                                8 * (count / 256 + (count % 256 != 0));
            for (unsigned end_width = 1; end_width <= 8; ++end_width) {
                const auto max_end = end_width == 8
                                         ? UINT64_MAX
                                         : (uint64_t{1} << (8 * end_width)) - 1;
                for (unsigned last_width = 0; last_width <= 4; ++last_width) {
                    const uint32_t last = static_cast<uint32_t>(
                        (uint64_t{1} << (8 * last_width)) - 1);
                    for (const size_t documents : {1, 2, 15, 16, 255, 256}) {
                        if (length > max_end / documents)
                            continue;
                        const auto record =
                            count_width + last_width + end_width;
                        const auto size = 3 + record * documents;
                        const auto payload = length * documents;
                        for (size_t alignment = 0; alignment < 8; ++alignment) {
                            std::vector<uint8_t> bytes(alignment + size, 0);
                            bytes[alignment] = tag;
                            bytes[alignment + 1] =
                                count_width | (end_width << 4);
                            bytes[alignment + 2] = last_width;
                            for (size_t i = 0; i < documents; ++i) {
                                const auto offset = alignment + 3 + record * i;
                                Write(bytes, offset, count, count_width);
                                Write(bytes,
                                      offset + count_width,
                                      last,
                                      last_width);
                                Write(bytes,
                                      offset + count_width + last_width,
                                      length * (i + 1),
                                      end_width);
                            }

                            const auto header =
                                std::span(bytes).subspan(alignment);
                            fail_allocation = true;
                            try {
                                const DocumentPositionGroupView view(
                                    header, size + payload, documents);
                                for (size_t i = 0; i < documents; ++i) {
                                    const auto value = view.Document(i);
                                    if (value.count != count ||
                                        value.last != last ||
                                        value.list.offset !=
                                            size + i * length ||
                                        value.list.length != length ||
                                        value.encoding !=
                                            (tag == 0x41 && count <= 256
                                                 ? PositionEncoding::Block
                                                 : PositionEncoding::List))
                                        throw std::runtime_error(
                                            "compact reference differs");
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
        }

    for (const auto widths : {0u, 0x01u, 0x10u, 0x19u, 0x91u, 0xffu}) {
        const std::array<uint8_t, 3> bytes{
            0x40, static_cast<uint8_t>(widths), 0};
        if (!Fails([&] { DocumentPositionHeaderSize(bytes, 1); },
                   milvus::DataFormatBroken))
            return false;
    }
    return true;
}

bool
CompactSingletonSize() {
    const std::array<uint32_t, 1> seven{7};
    const std::vector<std::span<const uint32_t>> rows(256, seven);
    const auto bytes = EncodeDocumentPositionGroup(rows);
    if (bytes.size() != 97) {
        std::cerr << "singleton group should use 97 bytes, got " << bytes.size()
                  << '\n';
        return false;
    }
    return true;
}

// Every packed width and document count, including final partial bytes and unaligned input.
bool
CompactSingletons() {
    std::mt19937 random(4107);
    for (unsigned width = 0; width <= 32; ++width) {
        const uint32_t mask = static_cast<uint32_t>((uint64_t{1} << width) - 1);
        for (size_t count = 1; count <= 256; ++count) {
            std::vector<std::vector<uint32_t>> values(count,
                                                      std::vector<uint32_t>(1));
            std::vector<std::span<const uint32_t>> rows;
            for (auto& value : values) {
                value[0] = random() & mask;
                rows.emplace_back(value);
            }
            values.back()[0] = mask;
            if (!Check(values))
                return false;

            const auto bytes = EncodeDocumentPositionGroup(rows);
            if (bytes.size() != 1 + (width * count + 7) / 8 ||
                bytes[0] != 0x80 + width)
                return false;

            std::vector<uint8_t> prefixed(1 + bytes.size());
            std::copy(bytes.begin(), bytes.end(), prefixed.begin() + 1);
            const auto header = std::span(prefixed).subspan(1);
            DocumentPositionGroupView view(header, header.size(), count);
            for (size_t i = 0; i < count; ++i)
                if (view.Document(i).last != values[i][0])
                    return false;

            for (const size_t invalid : {count, SIZE_MAX})
                if (!Fails([&] { view.Document(invalid); },
                           milvus::UnexpectedError))
                    return false;
            if (!Fails(
                    [&] {
                        DocumentPositionGroupView bad(
                            header.first(header.size() - 1),
                            header.size(),
                            count);
                    },
                    milvus::DataFormatBroken) ||
                !Fails(
                    [&] {
                        DocumentPositionGroupView bad(
                            header, header.size() + 1, count);
                    },
                    milvus::DataFormatBroken))
                return false;

            if (width * count % 8) {
                prefixed.back() |= 0x80;
                if (!Fails(
                        [&] {
                            DocumentPositionGroupView bad(
                                header, header.size(), count);
                        },
                        milvus::DataFormatBroken))
                    return false;
            }
        }
    }

    for (unsigned tag = 1; tag < 256; ++tag) {
        if (tag >= 0x80 && tag <= 0xa0)
            continue;
        const std::array<uint8_t, 1> bytes{static_cast<uint8_t>(tag)};
        if (!Fails([&] { DocumentPositionGroupView bad(bytes, 1, 1); },
                   milvus::DataFormatBroken))
            return false;
    }

    const std::array<uint8_t, 3> concatenated{0x80, 0x83, 7};
    return DocumentPositionGroupSize(concatenated, 256) == 1 &&
           DocumentPositionGroupSize(std::span(concatenated).subspan(1), 1) ==
               2;
}

// Exercise every header size and unaligned final record without a payload allocation.
bool
DocumentRecordBoundaries() {
    for (size_t documents = 1; documents <= 256; ++documents) {
        const auto size = DocumentPositionHeaderSize(documents);
        for (size_t prefix = 0; prefix < 16; ++prefix) {
            std::vector<uint8_t> storage(prefix + size, 0);
            std::array<DocumentPositions, 256> expected;
            uint64_t end = 0;
            for (size_t i = 0; i < documents; ++i) {
                const uint64_t count = i % 3 ? (uint64_t{1} << 40) + i : 1;
                const uint64_t length =
                    count == 1 ? 0
                               : PositionListHeaderSize(count) +
                                     (count / 256 + (count % 256 != 0)) * 8;
                const auto last = UINT32_MAX - static_cast<uint32_t>(i);
                expected[i] = {{size + end, length}, count, last};
                end += length;
                Write(storage, prefix + 8 + 20 * i, count, 8);
                Write(storage, prefix + 16 + 20 * i, last, 4);
                Write(storage, prefix + 20 + 20 * i, end, 8);
            }

            const DocumentPositionGroupView view{
                std::span(storage).subspan(prefix), size + end, documents};
            for (size_t i = 0; i < documents; ++i) {
                const auto actual = view.Document(i);
                const auto& ref = expected[i];
                if (actual.list.offset != ref.list.offset ||
                    actual.list.length != ref.list.length ||
                    actual.count != ref.count || actual.last != ref.last)
                    return false;
            }

            for (const size_t invalid :
                 {documents, size_t{256}, SIZE_MAX / 20, SIZE_MAX})
                if (!Fails([&] { view.Document(invalid); },
                           milvus::UnexpectedError))
                    return false;
        }
    }
    return true;
}

bool
MetadataAndSelectiveRead() {
    const std::array<uint32_t, 2> positions{0, 1};
    const std::array<std::span<const uint32_t>, 2> rows{positions, positions};
    const auto good = LegacyGroup(rows);
    const auto size = DocumentPositionHeaderSize(2);
    for (size_t n = 0; n < size; ++n)
        if (!Fails(
                [&] {
                    DocumentPositionGroupView bad{
                        std::span(good).first(n), good.size(), 2};
                },
                milvus::DataFormatBroken))
            return false;

    for (const auto [offset, width, value] :
         std::array<std::array<uint64_t, 3>, 7>{{{0, 8, 1},
                                                 {8, 8, 0},
                                                 {8, 8, 1},
                                                 {20, 8, UINT64_MAX},
                                                 {20, 8, 1},
                                                 {40, 8, 0},
                                                 {40, 8, UINT64_MAX}}}) {
        auto bytes = good;
        Write(bytes, offset, value, width);
        if (!Fails(
                [&] {
                    DocumentPositionGroupView bad{
                        std::span(bytes).first(size), bytes.size(), 2};
                },
                milvus::DataFormatBroken))
            return false;
    }

    auto long_list = good;
    Write(long_list, 40, 100000, 8);
    if (!Fails(
            [&] {
                DocumentPositionGroupView bad{
                    std::span(long_list).first(size), size + 100000, 2};
            },
            milvus::DataFormatBroken))
        return false;

    auto bytes = good;
    DocumentPositionGroupView view{
        std::span(bytes).first(size), bytes.size(), 2};
    const auto first = view.Document(0), second = view.Document(1);
    bytes[first.list.offset + 14] = 99;
    const std::vector<uint8_t> separate(
        bytes.begin() + second.list.offset,
        bytes.begin() + second.list.offset + second.list.length);
    PositionCursor selected(separate, second.count, second.last);
    if (selected.Next() != 0 || selected.Next() != 1 || selected.Next())
        return false;
    if (!Fails(
            [&] {
                PositionCursor bad{std::span(bytes).subspan(first.list.offset,
                                                            first.list.length),
                                   first.count,
                                   first.last};
                bad.Next();
            },
            milvus::DataFormatBroken))
        return false;

    // Count and offsets above 32 bits, using only bounded metadata memory.
    constexpr uint64_t count = uint64_t{1} << 40;
    const auto length = PositionListHeaderSize(count) + (count / 256) * 8;
    std::vector<uint8_t> wide(size, 0);
    Write(wide, 8, count, 8);
    Write(wide, 20, length, 8);
    Write(wide, 28, 2, 8);
    Write(wide, 40, length + 16, 8);
    DocumentPositionGroupView large(wide, size + length + 16, 2);
    if (large.Document(0).count != count ||
        large.Document(1).list.offset <= UINT32_MAX)
        return false;
    return true;
}

bool
MalformedHeaders(bool legacy) {
    const std::array<uint32_t, 2> positions{0, 1};
    const std::vector<std::span<const uint32_t>> rows(32, positions);
    const auto good =
        legacy ? LegacyGroup(rows) : EncodeDocumentPositionGroup(rows);
    const auto size = DocumentPositionHeaderSize(good, rows.size());
    std::mt19937_64 random(19371);
    for (size_t trial = 0; trial < 5000; ++trial) {
        auto bytes = good;
        bytes[random() % size] ^= 1u << (random() % 8);

        try {
            DocumentPositionGroupView view{
                std::span(bytes).first(size), bytes.size(), rows.size()};
            uint64_t end = size;
            for (size_t i = 0; i < rows.size(); ++i) {
                const auto ref = view.Document(i);
                if (!ref.count || ref.list.offset != end ||
                    ref.list.length > bytes.size() - end)
                    return false;
                end += ref.list.length;
                if (ref.count == 1) {
                    if (ref.list.length)
                        return false;
                } else {
                    PositionCursor cursor{std::span(bytes).subspan(
                                              ref.list.offset, ref.list.length),
                                          ref.count,
                                          ref.last,
                                          nullptr,
                                          ref.encoding};
                    uint64_t count = 0;
                    while (cursor.Next())
                        if (++count > ref.count)
                            return false;
                    if (count != ref.count)
                        return false;
                }
            }

            if (end != bytes.size())
                return false;
        } catch (const milvus::SegcoreError& e) {
            if (e.get_error_code() != milvus::DataFormatBroken)
                return false;
        }
    }
    return true;
}

bool
Failures() {
    const std::array<uint32_t, 2> values{1, 2};
    const std::array<std::span<const uint32_t>, 1> valid{values},
        empty{std::span<const uint32_t>{}};
    if (!Fails([&] { EncodeDocumentPositionGroup({}); },
               milvus::UnexpectedError) ||
        !Fails([&] { EncodeDocumentPositionGroup(empty); },
               milvus::UnexpectedError) ||
        !Fails([&] { DocumentPositionHeaderSize(257); },
               milvus::UnexpectedError) ||
        !Fails([&] { DocumentPositionGroupView bad({}, 0, 257); },
               milvus::DataFormatBroken))
        return false;

    const std::array<uint32_t, 2> descending{2, 1};
    const std::array<std::span<const uint32_t>, 1> bad_order{descending};
    const std::vector<std::span<const uint32_t>> oversized(257, values);
    if (!Fails([&] { EncodeDocumentPositionGroup(bad_order); },
               milvus::UnexpectedError) ||
        !Fails([&] { EncodeDocumentPositionGroup(oversized); },
               milvus::UnexpectedError))
        return false;

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    cancel_on_allocation = &source;
    const bool cancelled =
        Fails([&] { EncodeDocumentPositionGroup(valid, &context); },
              milvus::FollyCancel);
    cancel_on_allocation = nullptr;
    if (!cancelled ||
        !Fails([&] { EncodeDocumentPositionGroup(valid, &context); },
               milvus::FollyCancel))
        return false;

    fail_allocation = true;
    bool failed = false;
    try {
        EncodeDocumentPositionGroup(valid);
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    fail_allocation = false;

    BuildPayload payload;
    fail_allocation = true;
    bool append_failed = false;
    try {
        AppendDocumentPositionGroup(payload, valid);
    } catch (const std::bad_alloc&) {
        append_failed = true;
    }
    fail_allocation = false;
    if (!append_failed ||
        !Fails([&] { payload.Seal(nullptr); }, milvus::UnexpectedError))
        return false;
    return failed && Check({{0}, {0, 1}, {1, 1}});
}
}  // namespace

TEST(AvocetDocumentPositions, Contracts) {
    try {
        if (!StreamedFailures())
            throw std::runtime_error("streamed position failures differ");
        if (!BorrowedFailures<ByteKeyDocument>() ||
            !BorrowedFailures<ByteKeyOffsetDocument>())
            throw std::runtime_error(
                "borrowed position failure contract differs");
        if (!HeaderPrefixes() || !CompactMixedSize() ||
            !PackedMixedReferences() || !CompactReferenceWidths() ||
            !CompactSingletonSize() || !CompactSingletons() ||
            !FixturesAndBoundaries() || !DocumentRecordBoundaries() ||
            !MetadataAndSelectiveRead() || !MalformedHeaders(false) ||
            !MalformedHeaders(true) || !Failures())
            throw std::runtime_error("document positions contract failed");
    } catch (...) {
        fail_allocation = false;
        cancel_on_allocation = nullptr;
        throw;
    }
}
