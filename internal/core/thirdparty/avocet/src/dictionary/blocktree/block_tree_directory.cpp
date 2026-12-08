// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/blocktree/block_tree_directory.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "dictionary/blocktree/block_tree_block.h"
#include "base/context.h"

namespace avocet::detail {
namespace {
using byte_codec::Append;

using byte_codec::Read;

uint8_t
KeyTag(BlockTreeKeyType type) {
    return std::visit(
        [](auto value) {
            bool valid;
            if constexpr (std::same_as<decltype(value), NumericKeyType>)
                valid = KnownKeyType(value);
            else
                valid =
                    value == ByteKeyType::Bytes || value == ByteKeyType::Utf8;
            if (!valid)
                ThrowError(milvus::UnexpectedError,
                           "Avocet BlockTree key type is invalid");
            return static_cast<uint8_t>(value);
        },
        type);
}

size_t
HeaderBytes(std::span<const uint8_t> bytes) {
    return kBlockTreeDirectoryHeaderBytes + (Read(bytes, 8, 4) == 2 ? 8 : 0);
}

void
Validate(uint64_t documents,
         uint64_t terms,
         uint64_t dictionary_bytes,
         uint64_t posting_bytes,
         std::optional<uint64_t> positions,
         uint8_t key_type,
         milvus::ErrorCode code) {
    if (documents > (uint64_t{1} << 32) || (!documents && terms) ||
        terms > dictionary_bytes ||
        dictionary_bytes < kBlockTreeBlockHeaderBytes ||
        (!terms && (dictionary_bytes != kBlockTreeBlockHeaderBytes ||
                    posting_bytes || positions.value_or(0))))
        ThrowError(code,
                   "Avocet BlockTree directory counts or component extents are "
                   "invalid");
    if (positions && (key_type != static_cast<uint8_t>(ByteKeyType::Utf8) ||
                      terms > *positions))
        ThrowError(code,
                   "Avocet BlockTree position capability or extent is invalid");
}

void
ValidateRoot(const BlockTreeTermIndexView& index,
             uint64_t dictionary_bytes,
             uint64_t terms,
             milvus::OpContext* context,
             milvus::ErrorCode code) {
    const auto root = index.Lookup("", context);
    if (root.BlockOffset() > dictionary_bytes - kBlockTreeBlockHeaderBytes ||
        (!terms && (root.BlockOffset() != 0 || index.ValueCount() != 1 ||
                    root.FloorCount() != 1)))
        ThrowError(
            code,
            "Avocet BlockTree directory root cannot cover its dictionary");
}

BlockTreeTermIndexView
ReadIndex(std::span<const uint8_t> bytes, milvus::OpContext* context) {
    CheckCancelled(context);
    if (BlockTreeDirectoryEncodedSize(bytes) != bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree directory extent differs from its header");

    const auto documents = Read(bytes, 16, 8), terms = Read(bytes, 24, 8),
               dictionary_bytes = Read(bytes, 32, 8);
    const auto header = HeaderBytes(bytes);
    const auto positions = header == kBlockTreeDirectoryHeaderBytes
                               ? std::nullopt
                               : std::optional(Read(bytes, 56, 8));
    Validate(documents,
             terms,
             dictionary_bytes,
             Read(bytes, 40, 8),
             positions,
             Read(bytes, 13, 1),
             milvus::DataFormatBroken);

    BlockTreeTermIndexView index(
        bytes.subspan(header), dictionary_bytes, context);
    ValidateRoot(
        index, dictionary_bytes, terms, context, milvus::DataFormatBroken);
    CheckCancelled(context);
    return index;
}
}  // namespace

uint64_t
BlockTreeDirectoryEncodedSize(std::span<const uint8_t> bytes) {
    ValidateDirectoryHeader(bytes, 3, DictionaryKind::BlockTree);
    const auto key = Read(bytes, 13, 1);
    if (Read(bytes, 8, 4) == 3 &&
        (!KnownKeyType(static_cast<NumericKeyType>(key)) ||
         NumericKeyBytes(static_cast<NumericKeyType>(key)) == 8))
        ThrowError(milvus::Unsupported,
                   "Avocet narrow BlockTree requires a narrow numeric type");
    if (!KnownKeyType(static_cast<NumericKeyType>(key)) &&
        key != static_cast<uint8_t>(ByteKeyType::Bytes) &&
        key != static_cast<uint8_t>(ByteKeyType::Utf8))
        ThrowError(milvus::Unsupported,
                   "Avocet BlockTree directory key type is unsupported");

    const auto header = HeaderBytes(bytes);
    if (bytes.size() < header)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree directory header is truncated");
    const auto length = Read(bytes, 48, 8);
    if (length > UINT64_MAX - header)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree directory extent overflows");
    return header + length;
}

std::vector<uint8_t>
EncodeBlockTreeDirectory(const BlockTreeIndexDirectory& d,
                         milvus::OpContext* context) {
    CheckCancelled(context);
    const auto key = KeyTag(d.key_type);
    if (d.narrow_numeric_keys &&
        (d.position_bytes || !KnownKeyType(static_cast<NumericKeyType>(key)) ||
         NumericKeyBytes(static_cast<NumericKeyType>(key)) == 8))
        ThrowError(milvus::UnexpectedError,
                   "Avocet narrow BlockTree build type is invalid");
    Validate(d.document_count,
             d.term_count,
             d.dictionary_bytes,
             d.posting_bytes,
             d.position_bytes,
             key,
             milvus::UnexpectedError);
    const BlockTreeTermIndexView index(
        d.terms_index, d.dictionary_bytes, context);
    ValidateRoot(index,
                 d.dictionary_bytes,
                 d.term_count,
                 context,
                 milvus::UnexpectedError);

    const auto header =
        kBlockTreeDirectoryHeaderBytes + (d.position_bytes ? 8 : 0);
    std::vector<uint8_t> bytes;
    if (d.terms_index.size() > bytes.max_size() - header)
        ThrowError(milvus::InsufficientResource,
                   "Avocet BlockTree directory exceeds buffer capacity");

    bytes.reserve(header + d.terms_index.size());
    AppendDirectoryPrefix(bytes,
                          d,
                          key,
                          d.narrow_numeric_keys ? 3
                          : d.position_bytes    ? 2
                                                : 1,
                          DictionaryKind::BlockTree);
    Append(bytes, d.terms_index.size(), 8);
    if (d.position_bytes)
        Append(bytes, *d.position_bytes, 8);

    for (size_t offset = 0; offset < d.terms_index.size();) {
        CheckCancelled(context);
        const auto length =
            std::min(d.terms_index.size() - offset, size_t{1} << 16);
        bytes.insert(bytes.end(),
                     d.terms_index.begin() + offset,
                     d.terms_index.begin() + offset + length);
        offset += length;
    }

    CheckCancelled(context);
    return bytes;
}

BlockTreeDirectoryView::BlockTreeDirectoryView(std::span<const uint8_t> bytes,
                                               milvus::OpContext* context)
    : bytes_(bytes), index_(ReadIndex(bytes, context)) {
}

BlockTreeKeyType
BlockTreeDirectoryView::KeyType() const noexcept {
    const auto tag = Read(bytes_, 13, 1);
    if (KnownKeyType(static_cast<NumericKeyType>(tag)))
        return static_cast<NumericKeyType>(tag);
    return static_cast<ByteKeyType>(tag);
}

uint64_t
BlockTreeDirectoryView::DocumentCount() const noexcept {
    return Read(bytes_, 16, 8);
}

uint64_t
BlockTreeDirectoryView::TermCount() const noexcept {
    return Read(bytes_, 24, 8);
}

uint64_t
BlockTreeDirectoryView::DictionaryBytes() const noexcept {
    return Read(bytes_, 32, 8);
}

uint64_t
BlockTreeDirectoryView::PostingBytes() const noexcept {
    return Read(bytes_, 40, 8);
}

std::optional<uint64_t>
BlockTreeDirectoryView::PositionBytes() const noexcept {
    return HeaderBytes(bytes_) == kBlockTreeDirectoryHeaderBytes
               ? std::nullopt
               : std::optional(Read(bytes_, 56, 8));
}

uint64_t
BlockTreeDirectoryView::RootOffset() const {
    return index_.Lookup("").BlockOffset();
}

std::span<const uint8_t>
BlockTreeDirectoryView::TermsIndex() const noexcept {
    return bytes_.subspan(HeaderBytes(bytes_));
}
}  // namespace avocet::detail
