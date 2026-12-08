// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "position/shared_positions.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "base/context.h"
#include "position/position_deltas.h"
#include <algorithm>
#include <bit>

namespace avocet::extension {
using detail::Region;
using detail::ThrowError;
using detail::CheckCancelled;
using detail::EncodePositionDeltas128;
using detail::DecodePositionDeltas128;
namespace {

using detail::byte_codec::Read;
}  // namespace

uint16_t
SharedPositionReader::ReadDocument(size_t ordinal,
                                   std::span<const uint8_t> group,
                                   std::span<uint32_t, 256> output,
                                   milvus::OpContext* context) {
    return ReadDocument(
        ordinal,
        [&](Region block) {
            if (block.offset > group.size() ||
                block.length > group.size() - block.offset)
                ThrowError(
                    milvus::DataFormatBroken,
                    "Avocet shared position block exceeds resident group");
            return group.subspan(block.offset, block.length);
        },
        output,
        context);
}

size_t
SharedPositionHeaderSize(std::span<const uint8_t> prefix, size_t documents) {
    if (!documents || documents > 256 || prefix.size() < 5 ||
        prefix[0] != 0x43 || prefix[1] > 8 || prefix[2] > 32)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet shared position prefix is invalid");
    const auto blocks = Read(prefix, 3, 2);
    if (blocks < (documents + 127) / 128 || blocks > documents * 2)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet shared position block count is invalid");
    return 5 + (documents * (prefix[1] + prefix[2]) + 7) / 8 + blocks;
}

std::vector<uint8_t>
EncodeSharedPositionGroup(std::span<const std::span<const uint32_t>> documents,
                          milvus::OpContext* context) {
    CheckCancelled(context);
    if (documents.empty() || documents.size() > 256)
        ThrowError(milvus::UnexpectedError,
                   "Avocet shared positions require 1..256 documents");

    uint32_t counts = 0, lasts = 0, occurrences = 0;
    for (const auto row : documents) {
        CheckCancelled(context);
        if (row.empty() || row.size() > 256 ||
            !std::is_sorted(row.begin(), row.end()))
            ThrowError(
                milvus::UnexpectedError,
                "Avocet shared positions require 1..256 ordered positions per "
                "document");
        counts |= row.size() - 1;
        lasts |= row.back();
        occurrences += row.size();
    }

    const auto count_bits = std::bit_width(counts),
               last_bits = std::bit_width(lasts);
    const auto record_bits = count_bits + last_bits;
    const auto blocks = (occurrences + 127) / 128;
    const auto widths_offset = 5 + (documents.size() * record_bits + 7) / 8;
    const auto header_size = widths_offset + blocks;
    std::vector<uint8_t> bytes;

    // At most 256 KiB of payload, including the padded final block.
    bytes.reserve(header_size + blocks * 512);
    bytes.resize(header_size, 0);
    bytes[0] = 0x43;
    bytes[1] = count_bits;
    bytes[2] = last_bits;
    bytes[3] = blocks & 255;
    bytes[4] = blocks >> 8;

    // Blocks span document boundaries; only the delta base resets for each document.
    std::array<uint32_t, 128> deltas;
    std::array<uint8_t, 512> encoded;
    size_t used = 0, block = 0;
    const auto flush = [&] {
        CheckCancelled(context);
        std::fill(deltas.begin() + used, deltas.end(), 0);
        const auto width = EncodePositionDeltas128(deltas, encoded);
        bytes[widths_offset + block++] = width;
        bytes.insert(
            bytes.end(), encoded.begin(), encoded.begin() + 16 * width);
        used = 0;
    };

    for (size_t i = 0; i < documents.size(); ++i) {
        CheckCancelled(context);
        const auto row = documents[i];
        const auto bit = i * record_bits;
        const auto record =
            ((row.size() - 1) | (uint64_t{row.back()} << count_bits))
            << (bit % 8);
        for (unsigned b = 0; b < (bit % 8 + record_bits + 7) / 8; ++b)
            bytes[5 + bit / 8 + b] |= static_cast<uint8_t>(record >> (8 * b));

        uint32_t previous = 0;
        for (auto value : row) {
            deltas[used++] = value - previous;
            previous = value;
            if (used == 128)
                flush();
        }
    }

    if (used)
        flush();
    CheckCancelled(context);
    return bytes;
}

SharedPositionGroupView::SharedPositionGroupView(
    std::span<const uint8_t> header, uint64_t group_bytes, size_t documents)
    : header_(header), documents_(documents) {
    if (header.size() != SharedPositionHeaderSize(header, documents))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet shared position header length is invalid");
    blocks_ = Read(header, 3, 2);
    widths_offset_ = header.size() - blocks_;
    const auto used = documents * (header[1] + header[2]) % 8;
    if (used && (header[widths_offset_ - 1] >> used))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet shared position metadata padding is invalid");

    uint32_t counts = 0, lasts = 0;
    const auto count_mask = (uint64_t{1} << header[1]) - 1;
    for (size_t i = 0; i < documents; ++i) {
        // Even the last document starts before occurrence 65,536.
        document_starts_[i] = static_cast<uint16_t>(occurrences_);
        const auto record = Record(i);
        const auto count = record & count_mask;
        counts |= count;
        lasts |= record >> header[1];
        occurrences_ += count + 1;
    }
    if (std::bit_width(counts) != header[1] ||
        std::bit_width(lasts) != header[2] ||
        (occurrences_ + 127) / 128 != blocks_)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet shared position records are not canonical");

    // Checkpoints bound offset reconstruction to at most 31 width entries.
    uint32_t payload = 0;
    for (size_t i = 0; i < blocks_; ++i) {
        if (i % 32 == 0)
            block_starts_[i / 32] = payload;
        const auto width = header[widths_offset_ + i];
        if (width > 32)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet shared position block width is invalid");
        payload += 16 * width;
    }

    if (group_bytes != header.size() + payload)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet shared positions do not cover their group");
}

SharedPositionBlock
SharedPositionGroupView::Block(size_t index) const {
    if (index >= blocks_)
        ThrowError(milvus::UnexpectedError,
                   "Avocet shared position block index is out of bounds");

    uint32_t offset = block_starts_[index / 32];
    for (size_t i = index / 32 * 32; i < index; ++i)
        offset += 16 * header_[widths_offset_ + i];
    const auto width = header_[widths_offset_ + index];
    return {{header_.size() + offset, uint64_t{16} * width},
            static_cast<uint16_t>(
                std::min(size_t{128}, occurrences_ - index * 128)),
            width};
}

void
SharedPositionGroupView::DecodeBlock(size_t index,
                                     std::span<const uint8_t> bytes,
                                     std::span<uint32_t, 128> output) const {
    if (index >= blocks_)
        ThrowError(milvus::UnexpectedError,
                   "Avocet shared position block index is out of bounds");

    DecodePositionDeltas128(bytes, header_[widths_offset_ + index], output);
    const auto count = std::min(size_t{128}, occurrences_ - index * 128);
    if (std::any_of(output.begin() + count, output.end(), [](auto value) {
            return value != 0;
        }))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet shared position tail padding is invalid");
}
}  // namespace avocet::extension
