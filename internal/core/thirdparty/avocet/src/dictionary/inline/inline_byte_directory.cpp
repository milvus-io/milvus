// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/inline/inline_byte_directory.h"
#include "posting/term_descriptor_codec.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "posting/byte_term_descriptor.h"
#include "base/context.h"
#include "base/utf8.h"

namespace avocet::detail {
namespace {
using byte_codec::Append;

using byte_codec::Read;

// Empty directories cannot retain unreachable posting or position components.
void
ValidateCounts(uint64_t terms,
               uint64_t documents,
               uint64_t posting_bytes,
               std::optional<uint64_t> position_bytes,
               milvus::ErrorCode code) {
    if (documents > (uint64_t{1} << 32) || (!documents && terms) ||
        (!terms && (posting_bytes || position_bytes.value_or(0))) ||
        (position_bytes && terms > *position_bytes))
        ThrowError(code, "Avocet inline byte directory counts are invalid");
}

// Parse one key in place, checking its extent before constructing the view.
ByteTermDescriptor
ReadTerm(std::span<const uint8_t> bytes, size_t& cursor, bool positions) {
    const auto length = Read(bytes, cursor, 4);
    cursor += 4;
    if (length > bytes.size() - cursor)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet inline byte key is truncated");
    const std::string_view key(
        reinterpret_cast<const char*>(bytes.data() + cursor),
        static_cast<size_t>(length));
    cursor += length;
    return ParseByteDescriptor(bytes, cursor, key, positions);
}
}  // namespace

uint64_t
InlineByteDirectoryEncodedSize(std::span<const uint8_t> bytes) {
    const auto kind = ValidateDirectoryHeader(bytes, 2, std::nullopt);
    const auto type = static_cast<ByteKeyType>(Read(bytes, 13, 1));
    if (!IsInlineDictionary(kind) ||
        (type != ByteKeyType::Bytes && type != ByteKeyType::Utf8))
        ThrowError(milvus::Unsupported,
                   "Avocet inline byte directory kind or type is unsupported");
    if (Read(bytes, 32, 8) != 0)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet inline byte directory references dictionary blocks");

    const size_t header =
        kDirectoryBaseHeaderBytes + (Read(bytes, 8, 4) == 2 ? 8 : 0);
    if (bytes.size() < header)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet inline byte directory header is truncated");
    return header + Read(bytes, 48, 4);
}

uint64_t
MeasureInlineByteDirectory(std::span<const ByteTermDescriptor> terms,
                           uint64_t documents,
                           uint64_t posting_bytes,
                           ByteKeyType type,
                           std::optional<uint64_t> position_bytes,
                           milvus::OpContext* context) {
    CheckCancelled(context);
    if (type != ByteKeyType::Bytes && type != ByteKeyType::Utf8)
        ThrowError(milvus::UnexpectedError,
                   "Avocet inline byte key type is invalid");
    ValidateCounts(terms.size(),
                   documents,
                   posting_bytes,
                   position_bytes,
                   milvus::UnexpectedError);

    uint64_t payload = 0;
    std::optional<std::string_view> previous;
    for (const auto& term : terms) {
        CheckCancelled(context);
        ValidateByteTerm(term,
                         documents,
                         posting_bytes,
                         position_bytes,
                         milvus::UnexpectedError);
        if (previous && *previous >= term.key)
            ThrowError(milvus::UnexpectedError,
                       "Avocet inline byte keys must be strictly ordered");

        const uint64_t extra = 4 + DescriptorBytes(term.document_frequency) +
                               (position_bytes ? 16 : 0);
        if (term.key.size() > UINT32_MAX ||
            term.key.size() + extra > UINT32_MAX - payload)
            ThrowError(milvus::InsufficientResource,
                       "Avocet inline byte payload exceeds its length field");
        if (type == ByteKeyType::Utf8)
            ValidateUtf8(term.key, milvus::UnexpectedError, context);
        payload += term.key.size() + extra;
        previous = term.key;
    }

    CheckCancelled(context);
    return kDirectoryBaseHeaderBytes + (position_bytes ? 8 : 0) + payload;
}

std::vector<uint8_t>
EncodeInlineByteDirectory(std::span<const ByteTermDescriptor> terms,
                          uint64_t documents,
                          uint64_t posting_bytes,
                          ByteKeyType type,
                          DictionaryKind kind,
                          std::optional<uint64_t> position_bytes,
                          milvus::OpContext* context) {
    CheckCancelled(context);
    if (!IsInlineDictionary(kind))
        ThrowError(milvus::UnexpectedError,
                   "Avocet inline byte build mode is invalid");
    const auto size = MeasureInlineByteDirectory(
        terms, documents, posting_bytes, type, position_bytes, context);

    struct Fields {
        uint64_t document_count, term_count, dictionary_bytes, posting_bytes;
    };

    std::vector<uint8_t> bytes;
    bytes.reserve(size);
    AppendDirectoryPrefix(bytes,
                          Fields{documents, terms.size(), 0, posting_bytes},
                          static_cast<uint8_t>(type),
                          position_bytes ? 2 : 1,
                          kind);
    Append(
        bytes, size - kDirectoryBaseHeaderBytes - (position_bytes ? 8 : 0), 4);
    if (position_bytes)
        Append(bytes, *position_bytes, 8);
    for (const auto& term : terms) {
        CheckCancelled(context);
        Append(bytes, term.key.size(), 4);

        // Keep cancellation responsive even if an explicit budget permits a large key.
        for (size_t offset = 0; offset < term.key.size();) {
            CheckCancelled(context);
            const auto count =
                std::min(size_t{1} << 20, term.key.size() - offset);
            bytes.insert(bytes.end(),
                         term.key.data() + offset,
                         term.key.data() + offset + count);
            offset += count;
        }

        AppendDescriptor(bytes, term);
        if (term.positions) {
            Append(bytes, term.positions->offset, 8);
            Append(bytes, term.positions->length, 8);
        }
    }

    CheckCancelled(context);
    return bytes;
}

InlineByteDirectoryView::InlineByteDirectoryView(std::span<const uint8_t> bytes,
                                                 milvus::OpContext* context)
    : bytes_(bytes) {
    CheckCancelled(context);
    if (InlineByteDirectoryEncodedSize(bytes) != bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet inline byte directory length differs from header");

    const auto positions = PositionBytes();
    size_t cursor = kDirectoryBaseHeaderBytes + (positions ? 8 : 0);
    const auto terms = TermCount();
    if (terms > (bytes.size() - cursor) / (positions ? 33 : 17))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet inline byte term count exceeds payload");
    ValidateCounts(terms,
                   DocumentCount(),
                   PostingBytes(),
                   positions,
                   milvus::DataFormatBroken);

    std::optional<std::string_view> previous;
    for (uint64_t i = 0; i < terms; ++i) {
        CheckCancelled(context);
        const auto term = ReadTerm(bytes, cursor, positions.has_value());
        ValidateByteTerm(term,
                         DocumentCount(),
                         PostingBytes(),
                         positions,
                         milvus::DataFormatBroken);
        if (previous && *previous >= term.key)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet inline byte keys are not strictly ordered");
        if (KeyType() == ByteKeyType::Utf8)
            ValidateUtf8(term.key, milvus::DataFormatBroken, context);
        previous = term.key;
    }

    if (cursor != bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet inline byte directory has trailing terms");
    CheckCancelled(context);
}

std::optional<ByteTermDescriptor>
InlineByteDirectoryView::Find(std::string_view key,
                              milvus::OpContext* context) const {
    return Select({{{key, true}}, {{key, true}}}, context).Next();
}

InlineByteDirectoryView::RangeCursor::RangeCursor(
    const InlineByteDirectoryView* view,
    avocet::Range<std::string_view> range,
    milvus::OpContext* context)
    : view_(view),
      range_(range),
      context_(context),
      cursor_(kDirectoryBaseHeaderBytes + (view->PositionBytes() ? 8 : 0)) {
}

std::optional<ByteTermDescriptor>
InlineByteDirectoryView::RangeCursor::Next() {
    CheckCancelled(context_);
    while (cursor_ != view_->bytes_.size()) {
        CheckCancelled(context_);
        const auto term = ReadTerm(
            view_->bytes_, cursor_, view_->PositionBytes().has_value());
        if (range_.upper &&
            (term.key > range_.upper->value ||
             (!range_.upper->inclusive && term.key == range_.upper->value))) {
            cursor_ = view_->bytes_.size();
            return std::nullopt;
        }
        if (!range_.lower || term.key > range_.lower->value ||
            (range_.lower->inclusive && term.key == range_.lower->value))
            return term;
    }
    return std::nullopt;
}
}  // namespace avocet::detail
