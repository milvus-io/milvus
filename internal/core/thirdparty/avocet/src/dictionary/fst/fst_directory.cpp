// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/fst/fst_directory.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "base/context.h"

namespace avocet::detail {
namespace {

using byte_codec::Read;

// Directory bounds reject impossible records before payload reads/admission.
void
Validate(const FstIndexDirectory& d, milvus::ErrorCode code) {
    if (d.document_count > (uint64_t{1} << 32) ||
        (!d.document_count && d.term_count) ||
        d.metadata_bytes > d.dictionary_bytes ||
        d.dictionary_bytes - d.metadata_bytes < 36 ||
        d.term_count > d.metadata_bytes / (d.position_bytes ? 3 : 2) ||
        (!d.term_count &&
         (d.metadata_bytes || d.posting_bytes || d.position_bytes.value_or(0))))
        ThrowError(code, "Avocet FST directory counts/extents are invalid");

    if ((d.key_type != ByteKeyType::Bytes && d.key_type != ByteKeyType::Utf8) ||
        (d.position_bytes &&
         (d.key_type != ByteKeyType::Utf8 || d.term_count > *d.position_bytes)))
        ThrowError(code,
                   "Avocet FST directory key/position capability is invalid");
}
}  // namespace

uint64_t
FstDirectoryEncodedSize(std::span<const uint8_t> bytes) {
    ValidateDirectoryHeader(bytes, 2, DictionaryKind::Fst);
    const auto key = static_cast<ByteKeyType>(Read(bytes, 13, 1));
    const bool positions = Read(bytes, 8, 4) == 2;
    if ((key != ByteKeyType::Bytes && key != ByteKeyType::Utf8) ||
        (positions && key != ByteKeyType::Utf8))
        ThrowError(milvus::Unsupported,
                   "Avocet FST key/position format is unsupported");

    const auto size = kFstDirectoryHeaderBytes + (positions ? 8 : 0);
    if (bytes.size() < size)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet FST directory header is truncated");
    return size;
}

std::vector<uint8_t>
EncodeFstDirectory(const FstIndexDirectory& d, milvus::OpContext* context) {
    CheckCancelled(context);
    Validate(d, milvus::UnexpectedError);

    try {
        std::vector<uint8_t> bytes;
        bytes.reserve(kFstDirectoryHeaderBytes + (d.position_bytes ? 8 : 0));
        AppendDirectoryPrefix(bytes,
                              d,
                              static_cast<uint8_t>(d.key_type),
                              d.position_bytes ? 2 : 1,
                              DictionaryKind::Fst);
        byte_codec::Append(bytes, d.metadata_bytes, 8);
        if (d.position_bytes)
            byte_codec::Append(bytes, *d.position_bytes, 8);

        CheckCancelled(context);
        return bytes;
    } catch (const std::bad_alloc&) {
        ThrowError(milvus::InsufficientResource,
                   "Avocet FST directory allocation failed");
    }
}

FstDirectoryView::FstDirectoryView(std::span<const uint8_t> bytes,
                                   milvus::OpContext* context)
    : bytes_(bytes) {
    CheckCancelled(context);
    if (FstDirectoryEncodedSize(bytes) != bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet FST directory has trailing bytes");

    Validate({DocumentCount(),
              TermCount(),
              DictionaryBytes(),
              PostingBytes(),
              MetadataBytes(),
              KeyType(),
              PositionBytes()},
             milvus::DataFormatBroken);
}

ByteKeyType
FstDirectoryView::KeyType() const noexcept {
    return static_cast<ByteKeyType>(Read(bytes_, 13, 1));
}

uint64_t
FstDirectoryView::DocumentCount() const noexcept {
    return Read(bytes_, 16, 8);
}

uint64_t
FstDirectoryView::TermCount() const noexcept {
    return Read(bytes_, 24, 8);
}

uint64_t
FstDirectoryView::DictionaryBytes() const noexcept {
    return Read(bytes_, 32, 8);
}

uint64_t
FstDirectoryView::PostingBytes() const noexcept {
    return Read(bytes_, 40, 8);
}

uint64_t
FstDirectoryView::MetadataBytes() const noexcept {
    return Read(bytes_, 48, 8);
}

std::optional<uint64_t>
FstDirectoryView::PositionBytes() const noexcept {
    return bytes_.size() == kFstDirectoryHeaderBytes
               ? std::nullopt
               : std::optional(Read(bytes_, 56, 8));
}
}  // namespace avocet::detail
