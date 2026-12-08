// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "position/document_positions.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "base/context.h"
#include "position/position_list.h"
#include "position/position_codec.h"
#include "storage/build_payload.h"
#include "base/byte_build_record.h"
#include <algorithm>
#include <bit>
#include <type_traits>

namespace avocet::detail {
namespace {

using byte_codec::Read;

void
Write(std::span<uint8_t> bytes, size_t offset, uint64_t value, unsigned width) {
    for (unsigned i = 0; i < width; ++i)
        bytes[offset + i] = static_cast<uint8_t>(value >> (8 * i));
}

uint64_t
PackedRecord(std::span<const uint8_t> header, size_t ordinal, unsigned width) {
    const auto bit = ordinal * width;
    const auto offset = 4 + bit / 8;

    // Neighboring metadata is already borrowed; avoid partial loads except at the header tail.
    const auto value = header.size() - offset >= 8
                           ? Read(header, offset, 8)
                           : Read(header, offset, (bit % 8 + width + 7) / 8);
    return (value >> (bit % 8)) & ((uint64_t{1} << width) - 1);
}
}  // namespace

}  // namespace avocet::detail

namespace avocet::extension {
using detail::byte_codec::Read;
using detail::ThrowError;
using detail::SharedPositionHeaderSize;
using detail::SharedPositionGroupView;
using detail::PackedRecord;
using detail::BuildPayload;
using detail::AppendDocumentPositionGroup;

size_t
DocumentPositionHeaderSize(size_t documents) {
    if (!documents || documents > 256)
        ThrowError(milvus::UnexpectedError,
                   "Avocet position group requires 1..256 documents");
    return 8 + 20 * documents;
}

namespace {
size_t
HeaderSizeFromPrefix(std::span<const uint8_t> bytes, size_t documents) {
    if (!documents || documents > 256 || bytes.empty())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet document position header is invalid");

    size_t size = 8 + 20 * documents;
    if (bytes[0] == 0x43) {
        size = SharedPositionHeaderSize(bytes, documents);
    } else if (bytes[0] == 0x40 || bytes[0] == 0x41) {
        const auto widths = Read(bytes, 1, 1);
        const auto count_width = widths & 15, end_width = widths >> 4;
        const auto last_width = Read(bytes, 2, 1);
        if (!count_width || count_width > 8 || !end_width || end_width > 8 ||
            last_width > 4)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet document position field width is invalid");
        size = 3 + documents * (count_width + last_width + end_width);
    } else if (bytes[0] == 0x42) {
        const auto count = Read(bytes, 1, 1), last = Read(bytes, 2, 1),
                   end = Read(bytes, 3, 1);
        if (!count || !end || last > 32 || count + last + end > 56)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet packed position field width is invalid");
        size = 4 + (documents * (count + last + end) + 7) / 8;
    } else if (bytes[0]) {
        if (bytes[0] < 0x80 || bytes[0] > 0xa0)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet document position format is invalid");
        size = 1 + (documents * (bytes[0] - 0x80) + 7) / 8;
    }
    return size;
}
}  // namespace

size_t
DocumentPositionHeaderSizeFromPrefix(std::span<const uint8_t> bytes,
                                     size_t documents) {
    return HeaderSizeFromPrefix(bytes, documents);
}

size_t
DocumentPositionHeaderSize(std::span<const uint8_t> bytes, size_t documents) {
    const auto size = HeaderSizeFromPrefix(bytes, documents);
    if (bytes.size() < size)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet document position header is truncated");
    return size;
}

uint64_t
DocumentPositionGroupSize(std::span<const uint8_t> bytes, size_t documents) {
    const auto header = DocumentPositionHeaderSize(bytes, documents);
    if (bytes[0] == 0x43) {
        const auto blocks = Read(bytes, 3, 2);
        uint64_t payload = 0;
        for (size_t i = header - blocks; i < header; ++i)
            payload += 16 * bytes[i];
        if (payload > bytes.size() - header)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet shared position group exceeds component");
        const auto length = header + payload;
        (void)SharedPositionGroupView(bytes.first(header), length, documents);
        return length;
    }

    const unsigned end_width =
        (bytes[0] == 0x40 || bytes[0] == 0x41) ? bytes[1] >> 4 : 8;
    const auto payload = bytes[0] >= 0x80 ? 0
                         : bytes[0] == 0x42
                             ? PackedRecord(bytes.first(header),
                                            documents - 1,
                                            bytes[1] + bytes[2] + bytes[3]) >>
                                   (bytes[1] + bytes[2])
                             : Read(bytes, header - end_width, end_width);
    if (payload > bytes.size() - header)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet document position group exceeds component");
    const auto length = header + payload;
    (void)DocumentPositionGroupView(bytes.first(header), length, documents);
    return length;
}

std::vector<uint8_t>
EncodeDocumentPositionGroup(
    std::span<const std::span<const uint32_t>> documents,
    milvus::OpContext* context) {
    BuildPayload payload;
    AppendDocumentPositionGroup(payload, documents, context);
    return payload.TakeHeapBytes(context);
}

}  // namespace avocet::extension

namespace avocet::detail {
namespace {
// Record spans keep the same position format without a full raw-value copy.
template <class Value>
uint32_t
PositionValue(const Value& value) {
    if constexpr (std::is_same_v<Value, uint32_t>)
        return value;
    else
        return value.position;
}

// The caller supplies at most one codec block; contiguous values need no copy.
template <class Value>
std::span<const uint32_t>
PositionBlock(std::span<const Value> values,
              std::array<uint32_t, 256>& scratch) {
    if constexpr (std::is_same_v<Value, uint32_t>)
        return values;
    else {
        for (size_t i = 0; i < values.size(); ++i)
            scratch[i] = values[i].position;
        return std::span(scratch).first(values.size());
    }
}

template <class Value>
PositionDocumentSummary
Summary(std::span<const Value> values) {
    return {values.size(), values.empty() ? 0 : PositionValue(values.back())};
}

PositionDocumentSummary
Summary(PositionDocumentSummary value) {
    return value;
}

// One layout implementation serves borrowed records and forward-only block sources.
template <class Document, class Read>
Region
AppendGroup(BuildPayload& payload,
            std::span<const Document> documents,
            Read read,
            milvus::OpContext* context) {
    try {
        CheckCancelled(context);
        const auto start = payload.Size();
        (void)DocumentPositionHeaderSize(documents.size());

        std::array<uint32_t, 256> scratch;
        bool singletons = true;
        uint32_t combined = 0;
        uint64_t combined_count = 0, max_payload = 0;
        for (const auto values : documents) {
            CheckCancelled(context);
            const auto summary = Summary(values);
            if (!summary.count)
                ThrowError(milvus::UnexpectedError,
                           "Avocet posting document has no positions");
            singletons &= summary.count == 1;
            combined |= summary.last;
            combined_count |= summary.count;
            if (summary.count > 1) {
                const uint64_t count = summary.count;
                const auto blocks = count / 256 + (count % 256 != 0);

                // The list encoder can always select FOR: at most 2 + 4*n body bytes.
                const auto overhead =
                    count <= 256 ? 2
                                 : PositionListHeaderSize(count) + 8 * blocks;
                const auto bound = count > (UINT64_MAX - overhead) / 4
                                       ? UINT64_MAX
                                       : overhead + 4 * count;
                max_payload = bound > UINT64_MAX - max_payload
                                  ? UINT64_MAX
                                  : max_payload + bound;
            }
        }

        // One occurrence per document needs only its position, with no list body or offsets.
        if (singletons) {
            const auto width = std::bit_width(combined);
            std::vector<uint8_t> bytes(1 + (documents.size() * width + 7) / 8,
                                       0);
            bytes[0] = 0x80 + width;
            for (size_t i = 0; i < documents.size(); ++i) {
                CheckCancelled(context);
                const auto bit = i * width;
                const uint64_t value = uint64_t{read(i, 0, 1, scratch)[0]}
                                       << (bit % 8);
                for (unsigned b = 0; b < (bit % 8 + width + 7) / 8; ++b)
                    bytes[1 + bit / 8 + b] |=
                        static_cast<uint8_t>(value >> (8 * b));
            }
            CheckCancelled(context);
            payload.Append(bytes, context);
            return {start, payload.Size() - start};
        }

        // Size the header from summaries so forward-only sources are consumed just once.
        const unsigned count_width = (std::bit_width(combined_count) + 7) / 8;
        const unsigned last_width = (std::bit_width(combined) + 7) / 8;
        const unsigned end_width = (std::bit_width(max_payload) + 7) / 8;
        const auto record_width = count_width + last_width + end_width;
        const unsigned count_bits = std::bit_width(combined_count),
                       last_bits = std::bit_width(combined);
        const unsigned end_bits = std::bit_width(max_payload),
                       record_bits = count_bits + last_bits + end_bits;
        const auto byte_header = 3 + documents.size() * record_width;
        const auto bit_header = 4 + (documents.size() * record_bits + 7) / 8;
        // Preserve the common four-byte record fast path even if bit packing would be smaller.
        const bool byte_words =
            count_width == 1 && last_width == 1 && end_width == 2;
        const bool packed =
            !byte_words && record_bits <= 56 && bit_header < byte_header;
        const auto header_size = packed ? bit_header : byte_header;

        std::vector<uint8_t> bytes(header_size, 0);
        bytes[0] = packed ? 0x42 : 0x41;
        bytes[1] = packed ? count_bits : count_width | (end_width << 4);
        bytes[2] = packed ? last_bits : last_width;
        if (packed)
            bytes[3] = end_bits;
        payload.Append(bytes, context);

        for (size_t i = 0; i < documents.size(); ++i) {
            CheckCancelled(context);
            const auto summary = Summary(documents[i]);
            if (summary.count <= 256) {
                const auto values = read(i, 0, summary.count, scratch);
                if (summary.count > 1)
                    payload.Append(EncodePositionBlock(values, 0), context);
            } else {
                PositionListEncoder encoder(payload, summary.count, context);
                for (uint64_t begin = 0; begin < summary.count;) {
                    const auto count = std::min<uint64_t>(
                        scratch.size(), summary.count - begin);
                    encoder.AddBlock(read(i, begin, count, scratch), context);
                    begin += count;
                }
                encoder.Finish(context);
            }

            const auto end = payload.Size() - start - header_size;
            if (end > max_payload)
                ThrowError(
                    milvus::UnexpectedError,
                    "Avocet position encoder exceeded its planned extent");
            if (packed) {
                const auto bit = i * record_bits;
                const auto record =
                    (summary.count | (uint64_t{summary.last} << count_bits) |
                     (uint64_t{end} << (count_bits + last_bits)))
                    << (bit % 8);
                for (unsigned b = 0; b < (bit % 8 + record_bits + 7) / 8; ++b)
                    bytes[4 + bit / 8 + b] |=
                        static_cast<uint8_t>(record >> (8 * b));
            } else {
                const auto record = 3 + record_width * i;
                Write(bytes, record, summary.count, count_width);
                Write(bytes, record + count_width, summary.last, last_width);
                Write(bytes, record + count_width + last_width, end, end_width);
            }
        }
        CheckCancelled(context);

        // Body sizes are now final; replace the reserved header with cumulative ends.
        payload.Patch(start, bytes, context);
        return {start, payload.Size() - start};
    } catch (...) {
        payload.Abort();
        throw;
    }
}

template <class Value>
Region
AppendBorrowedGroup(BuildPayload& payload,
                    std::span<const std::span<const Value>> documents,
                    milvus::OpContext* context) {
    return AppendGroup(
        payload,
        documents,
        [&](size_t document,
            uint64_t begin,
            size_t count,
            std::array<uint32_t, 256>& scratch) {
            return PositionBlock(documents[document].subspan(begin, count),
                                 scratch);
        },
        context);
}
}  // namespace

Region
AppendDocumentPositionGroup(
    BuildPayload& payload,
    std::span<const std::span<const uint32_t>> documents,
    milvus::OpContext* context) {
    return AppendBorrowedGroup(payload, documents, context);
}

Region
AppendDocumentPositionGroup(
    BuildPayload& payload,
    std::span<const std::span<const ByteKeyDocument>> documents,
    milvus::OpContext* context) {
    return AppendBorrowedGroup(payload, documents, context);
}

Region
AppendDocumentPositionGroup(
    BuildPayload& payload,
    std::span<const std::span<const ByteKeyOffsetDocument>> documents,
    milvus::OpContext* context) {
    return AppendBorrowedGroup(payload, documents, context);
}

Region
AppendDocumentPositionGroup(
    BuildPayload& payload,
    std::span<const PositionDocumentSummary> documents,
    folly::FunctionRef<size_t(size_t, std::span<uint32_t>)> read,
    milvus::OpContext* context) {
    return AppendGroup(
        payload,
        documents,
        [&](size_t document,
            uint64_t begin,
            size_t count,
            std::array<uint32_t, 256>& scratch) {
            auto block = std::span(scratch).first(count);
            if (!read || read(document, block) != count)
                ThrowError(
                    milvus::UnexpectedError,
                    "Avocet position source disagrees with planned block "
                    "count");
            CheckCancelled(context);
            if (begin + count == documents[document].count &&
                block.back() != documents[document].last)
                ThrowError(
                    milvus::UnexpectedError,
                    "Avocet position source disagrees with planned last value");
            return std::span<const uint32_t>(block);
        },
        context);
}

}  // namespace avocet::detail

namespace avocet::extension {
uint32_t
DocumentPositionGroupView::SingletonPosition(size_t ordinal) const {
    const unsigned width = header_[0] - 0x80;
    if (!width)
        return 0;

    const auto bit = ordinal * width;
    const auto offset = 1 + bit / 8;
    uint64_t value = header_[offset];

    // Small positions usually fit in this byte; the validated view bounds both reads.
    const unsigned extra = (bit % 8 + width - 1) / 8;
    if (extra)
        value |= Read(header_, offset + 1, extra) << 8;
    return static_cast<uint32_t>((value >> (bit % 8)) &
                                 ((uint64_t{1} << width) - 1));
}

DocumentPositions
DocumentPositionGroupView::DecodeDocument(size_t ordinal) const {
    if (header_[0] == 0x42) {
        const auto record = PackedRecord(header_, ordinal, record_width_);
        const auto begin =
            ordinal ? PackedRecord(header_, ordinal - 1, record_width_) >>
                          (count_width_ + last_width_)
                    : 0;
        const auto end = record >> (count_width_ + last_width_);
        const auto count = record & ((uint64_t{1} << count_width_) - 1);
        const auto last =
            (record >> count_width_) & ((uint64_t{1} << last_width_) - 1);
        return {
            {header_.size() + begin, end - begin},
            count,
            static_cast<uint32_t>(last),
            count <= 256 ? PositionEncoding::Block : PositionEncoding::List};
    }

    if (header_[0] == 0) {
        // The validated ordinal bounds all four fields in this overlapping record.
        const auto record = header_.subspan(20 * ordinal, 28);
        const auto begin = Read(record, 0, 8);
        const auto end = Read(record, 20, 8);
        return {{header_.size() + begin, end - begin},
                Read(record, 8, 8),
                static_cast<uint32_t>(Read(record, 16, 4))};
    }

    const auto record = 3 + ordinal * record_width_;
    const auto begin =
        ordinal ? Read(header_.subspan(record - end_width_, end_width_),
                       0,
                       end_width_)
                : 0;
    const auto end =
        Read(header_.subspan(record + count_width_ + last_width_, end_width_),
             0,
             end_width_);
    const auto count =
        Read(header_.subspan(record, count_width_), 0, count_width_);
    return {{header_.size() + begin, end - begin},
            count,
            static_cast<uint32_t>(
                Read(header_.subspan(record + count_width_, last_width_),
                     0,
                     last_width_)),
            count <= 256 ? short_encoding_ : PositionEncoding::List};
}

DocumentPositionGroupView::DocumentPositionGroupView(
    std::span<const uint8_t> header, uint64_t group_bytes, size_t documents)
    : header_(header), document_count_(documents) {
    if (header.size() != DocumentPositionHeaderSize(header, documents) ||
        group_bytes < header.size() || header[0] == 0x43)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet document position header is invalid");

    if (header[0] >= 0x80) {
        const auto used = documents * (header[0] - 0x80) % 8;
        if (group_bytes != header.size() || (used && (header.back() >> used)))
            ThrowError(
                milvus::DataFormatBroken,
                "Avocet singleton position length or padding is invalid");
        return;
    }

    const bool compact = (header[0] == 0x40 || header[0] == 0x41);
    const bool packed = header[0] == 0x42;
    if (packed) {
        short_encoding_ = PositionEncoding::Block;
        count_width_ = header[1];
        last_width_ = header[2];
        end_width_ = header[3];
        record_width_ = count_width_ + last_width_ + end_width_;
        const auto used = documents * record_width_ % 8;
        if (used && (header.back() >> used))
            ThrowError(milvus::DataFormatBroken,
                       "Avocet packed position padding is invalid");
    } else if (compact) {
        short_encoding_ = header[0] == 0x41 ? PositionEncoding::Block
                                            : PositionEncoding::List;
        count_width_ = header[1] & 15;
        end_width_ = header[1] >> 4;
        last_width_ = header[2];
        record_width_ = count_width_ + last_width_ + end_width_;
        word_records_ =
            count_width_ == 1 && last_width_ == 1 && end_width_ == 2;
    } else if (Read(header, 0, 8) != 0)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet document position initial offset is invalid");

    const auto payload = group_bytes - header.size();
    if (word_records_ && short_encoding_ == PositionEncoding::Block)
        ValidateReferences<false, true>(payload);
    else if (packed)
        ValidateReferences<true>(payload);
    else
        ValidateReferences<false>(payload);
}

template <bool Packed, bool ShortWords>
void
DocumentPositionGroupView::ValidateReferences(uint64_t payload) const {
    const auto header = header_;
    const auto documents = document_count_;
    const bool compact = header[0] != 0;
    uint64_t previous = 0;
    for (size_t i = 0; i < documents; ++i) {
        uint64_t count, end;
        if constexpr (ShortWords) {
            const auto word = Read(header.subspan(3 + 4 * i, 4), 0, 4);
            count = word & 255;
            end = word >> 16;
        } else if constexpr (Packed) {
            const auto word = PackedRecord(header, i, record_width_);
            count = word & ((uint64_t{1} << count_width_) - 1);
            end = word >> (count_width_ + last_width_);
        } else {
            const auto record = (compact ? 3 : 8) + record_width_ * i;
            if (word_records_) {
                const auto word = Read(header.subspan(record, 4), 0, 4);
                count = word & 255;
                end = word >> 16;
            } else {
                count =
                    Read(header.subspan(record, count_width_), 0, count_width_);
                end = Read(header.subspan(record + count_width_ + last_width_,
                                          end_width_),
                           0,
                           end_width_);
            }
        }

        if (!count || end < previous || end > payload)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet document position count or extent is invalid");
        const auto length = end - previous;
        if (count == 1) {
            if (length)
                ThrowError(milvus::DataFormatBroken,
                           "Avocet singleton position must be inline");
        } else if (ShortWords || (short_encoding_ == PositionEncoding::Block &&
                                  count <= 256)) {
            if (length < 2 || length > 1089)
                ThrowError(milvus::DataFormatBroken,
                           "Avocet short position block length is invalid");
        } else {
            const auto blocks = count / 256 + (count % 256 != 0);

            // Both summands are bounded by count/256, even when count is UINT64_MAX.
            const auto header_bytes = PositionListHeaderSize(count);
            if (length < header_bytes + blocks * 8 ||
                (blocks <= UINT64_MAX / 1095 &&
                 length - header_bytes > blocks * 1095))
                ThrowError(milvus::DataFormatBroken,
                           "Avocet document position list length is invalid");
        }
        previous = end;
    }

    if (previous != payload)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet document positions do not cover their group");
}
}  // namespace avocet::extension
