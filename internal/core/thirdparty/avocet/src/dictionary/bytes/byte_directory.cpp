// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/bytes/byte_directory.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "dictionary/bytes/byte_block.h"
#include "base/context.h"
#include "base/utf8.h"
#include <limits>

namespace avocet::detail {
namespace {
using byte_codec::Append;

using byte_codec::Read;

uint64_t
PayloadStart(size_t count, size_t header_bytes) {
    return header_bytes + 8 + uint64_t{count} * 24;
}

template <class BlockAt>
void
Validate(uint64_t documents,
         uint64_t terms,
         uint64_t dictionary_bytes,
         uint64_t posting_bytes,
         std::optional<uint64_t> position_bytes,
         size_t count,
         uint64_t key_bytes,
         BlockAt block_at,
         ByteKeyType key_type,
         bool compact_descriptors,
         bool fixed_width_keys,
         milvus::ErrorCode code,
         milvus::OpContext* context) {
    CheckCancelled(context);
    if (documents > (uint64_t{1} << 32) || count > UINT32_MAX ||
        terms < count || terms > uint64_t{count} * 512 ||
        (documents == 0 && terms != 0) ||
        (terms == 0 && (dictionary_bytes != 0 || posting_bytes != 0 ||
                        key_bytes != 0 || position_bytes.value_or(0) != 0)))
        ThrowError(code, "Avocet byte directory counts are invalid");
    if (position_bytes && *position_bytes < terms)
        ThrowError(code, "Avocet positions extent is too small for its terms");

    const auto extra = position_bytes ? uint64_t{16} : 0;
    const auto minimum = fixed_width_keys ? uint64_t{count} * 25 + terms * extra
                         : compact_descriptors
                             ? uint64_t{count} * 29 + terms * (4 + extra)
                             : uint64_t{count} * 14 + terms * (19 + extra);
    if (dictionary_bytes < minimum || key_bytes > dictionary_bytes - minimum)
        ThrowError(code,
                   "Avocet byte directory dictionary extent is too small");

    uint64_t end = 0;
    std::string_view previous;
    for (size_t i = 0; i < count; ++i) {
        if (i % 4096 == 0)
            CheckCancelled(context);
        const auto block = block_at(i);
        if (block.first_key.size() > UINT32_MAX || block.region.offset != end ||
            block.region.length < (fixed_width_keys ? 25 : 33) + extra +
                                      uint64_t{block.first_key.size()} ||
            block.region.length > kMaximumByteBlockBytes + extra * 512 ||
            end > dictionary_bytes ||
            block.region.length > dictionary_bytes - end ||
            (i != 0 && previous.compare(block.first_key) >= 0))
            ThrowError(
                code,
                "Avocet byte directory block order or reference is invalid");
        if (key_type == ByteKeyType::Utf8)
            ValidateUtf8(block.first_key, code, context);
        end += block.region.length;
        previous = block.first_key;
    }

    if (end != dictionary_bytes)
        ThrowError(code,
                   "Avocet byte directory does not cover dictionary bytes");
    CheckCancelled(context);
}
}  // namespace

size_t
ByteDirectoryHeaderSize(std::span<const uint8_t> bytes) {
    const auto kind = ValidateDirectoryHeader(bytes, 8, std::nullopt);
    const auto version = Read(bytes, 8, 4);
    const bool positioned =
        version == 2 || version == 4 || version == 6 || version == 8;
    if (!IsSortedDictionary(kind) ||
        (Read(bytes, 13, 1) != uint8_t(ByteKeyType::Bytes) &&
         Read(bytes, 13, 1) != uint8_t(ByteKeyType::Utf8)) ||
        (kind == DictionaryKind::SortedResident && positioned &&
         Read(bytes, 13, 1) != uint8_t(ByteKeyType::Utf8)))
        ThrowError(
            milvus::Unsupported,
            "Avocet byte directory kind, key type or positions is unsupported");

    const size_t size = kByteDirectoryHeaderBytes + (positioned ? 8 : 0);
    if (bytes.size() < size)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet byte directory fixed header is truncated");
    return size;
}

uint64_t
ByteDirectoryEncodedSize(std::span<const uint8_t> bytes) {
    const auto header_bytes = ByteDirectoryHeaderSize(bytes);
    const auto count = Read(bytes, 48, 4), payload = Read(bytes, 52, 8);
    const auto start = PayloadStart(count, header_bytes);
    if (payload > UINT64_MAX - start)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet byte directory extent overflows");
    return start + payload;
}

std::vector<uint8_t>
EncodeByteDirectory(const ByteIndexDirectory& d, milvus::OpContext* context) {
    CheckCancelled(context);
    if (!IsSortedDictionary(d.kind) ||
        (d.key_type != ByteKeyType::Bytes && d.key_type != ByteKeyType::Utf8) ||
        (d.kind == DictionaryKind::SortedResident && d.position_bytes &&
         d.key_type != ByteKeyType::Utf8))
        ThrowError(
            milvus::UnexpectedError,
            "Avocet byte directory kind, key type or positions is invalid");
    if (d.blocks.size() > UINT32_MAX)
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte directory has too many blocks");

    const auto prefix =
        PayloadStart(d.blocks.size(),
                     kByteDirectoryHeaderBytes + (d.position_bytes ? 8 : 0));
    uint64_t key_bytes = 0;
    for (size_t i = 0; i < d.blocks.size(); ++i) {
        if (i % 4096 == 0)
            CheckCancelled(context);
        const auto length = d.blocks[i].first_key.size();
        if (length > UINT32_MAX || length > UINT64_MAX - prefix - key_bytes)
            ThrowError(milvus::UnexpectedError,
                       "Avocet byte directory key extent is too large");
        key_bytes += length;
    }

    Validate(
        d.document_count,
        d.term_count,
        d.dictionary_bytes,
        d.posting_bytes,
        d.position_bytes,
        d.blocks.size(),
        key_bytes,
        [&](size_t i) { return d.blocks[i]; },
        d.key_type,
        d.compact_descriptors,
        d.fixed_width_keys || d.narrow_offsets,
        milvus::UnexpectedError,
        context);
    if (prefix + key_bytes > std::numeric_limits<size_t>::max())
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte directory exceeds address space");

    std::vector<uint8_t> bytes;
    bytes.reserve(static_cast<size_t>(prefix + key_bytes));
    AppendDirectoryPrefix(bytes,
                          d,
                          uint8_t(d.key_type),
                          (d.narrow_offsets        ? 7
                           : d.fixed_width_keys    ? 5
                           : d.compact_descriptors ? 3
                                                   : 1) +
                              (d.position_bytes ? 1 : 0),
                          d.kind);
    Append(bytes, d.blocks.size(), 4);
    Append(bytes, key_bytes, 8);
    if (d.position_bytes)
        Append(bytes, *d.position_bytes, 8);

    for (size_t i = 0; i < d.blocks.size(); ++i) {
        if (i % 4096 == 0)
            CheckCancelled(context);
        Append(bytes, d.blocks[i].region.offset, 8);
        Append(bytes, d.blocks[i].region.length, 8);
    }

    // Store key offsets separately from payload bytes so lookup can borrow the first keys directly.
    uint64_t offset = 0;
    Append(bytes, offset, 8);
    for (size_t i = 0; i < d.blocks.size(); ++i) {
        if (i % 4096 == 0)
            CheckCancelled(context);
        offset += d.blocks[i].first_key.size();
        Append(bytes, offset, 8);
    }

    for (const auto& block : d.blocks) {
        auto key = block.first_key;
        while (!key.empty()) {
            CheckCancelled(context);
            const auto count = std::min(key.size(), size_t{65536});
            bytes.insert(bytes.end(), key.begin(), key.begin() + count);
            key.remove_prefix(count);
        }
    }

    CheckCancelled(context);
    return bytes;
}

ByteDirectoryView::ByteDirectoryView(std::span<const uint8_t> bytes,
                                     milvus::OpContext* context)
    : bytes_(bytes), count_(0) {
    CheckCancelled(context);
    if (ByteDirectoryEncodedSize(bytes) != bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet byte directory length is invalid");

    count_ = Read(bytes, 48, 4);
    const auto key_bytes = Read(bytes, 52, 8);
    const auto offsets = HeaderBytes() + uint64_t{count_} * 16;
    uint64_t previous = Read(bytes, offsets, 8);
    if (previous != 0)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet byte directory first key offset is not zero");

    for (size_t i = 0; i < count_; ++i) {
        if (i % 4096 == 0)
            CheckCancelled(context);
        const auto end = Read(bytes, offsets + (i + 1) * 8, 8);
        if (end < previous || end > key_bytes || end - previous > UINT32_MAX)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet byte directory key offsets are invalid");
        previous = end;
    }

    if (previous != key_bytes)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet byte directory key offsets do not cover payload");

    Validate(
        DocumentCount(),
        TermCount(),
        DictionaryBytes(),
        PostingBytes(),
        PositionBytes(),
        count_,
        key_bytes,
        [&](size_t i) { return Block(i); },
        KeyType(),
        AllowsCompactDescriptors(),
        AllowsFixedWidthKeys(),
        milvus::DataFormatBroken,
        context);
}

ByteKeyType
ByteDirectoryView::KeyType() const noexcept {
    return static_cast<ByteKeyType>(Read(bytes_, 13, 1));
}

uint64_t
ByteDirectoryView::DocumentCount() const noexcept {
    return Read(bytes_, 16, 8);
}

uint64_t
ByteDirectoryView::TermCount() const noexcept {
    return Read(bytes_, 24, 8);
}

uint64_t
ByteDirectoryView::DictionaryBytes() const noexcept {
    return Read(bytes_, 32, 8);
}

uint64_t
ByteDirectoryView::PostingBytes() const noexcept {
    return Read(bytes_, 40, 8);
}

std::optional<uint64_t>
ByteDirectoryView::PositionBytes() const noexcept {
    return HeaderBytes() == kByteDirectoryHeaderBytes
               ? std::nullopt
               : std::optional(Read(bytes_, 60, 8));
}

size_t
ByteDirectoryView::HeaderBytes() const noexcept {
    const auto version = Read(bytes_, 8, 4);
    return kByteDirectoryHeaderBytes +
           (version == 2 || version == 4 || version == 6 || version == 8 ? 8
                                                                         : 0);
}

size_t
ByteDirectoryView::BlockCount() const noexcept {
    return count_;
}

std::string_view
ByteDirectoryView::FirstKey(size_t index) const {
    const auto offsets = HeaderBytes() + uint64_t{count_} * 16;
    const auto begin = Read(bytes_, offsets + index * 8, 8),
               end = Read(bytes_, offsets + (index + 1) * 8, 8);
    return {reinterpret_cast<const char*>(
                bytes_.data() + PayloadStart(count_, HeaderBytes()) + begin),
            static_cast<size_t>(end - begin)};
}

ByteDictionaryBlock
ByteDirectoryView::Block(size_t index) const {
    if (index >= count_)
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte directory block index is out of bounds");
    const auto offset = HeaderBytes() + index * 16;
    return {FirstKey(index),
            {Read(bytes_, offset, 8), Read(bytes_, offset + 8, 8)}};
}

std::optional<size_t>
ByteDirectoryView::FindBlock(std::string_view key) const {
    size_t begin = 0, end = count_;
    while (begin < end) {
        const auto mid = begin + (end - begin) / 2;
        if (FirstKey(mid).compare(key) <= 0)
            begin = mid + 1;
        else
            end = mid;
    }
    return begin == 0 ? std::nullopt : std::optional<size_t>(begin - 1);
}

size_t
ByteDirectoryView::SkipRejectedPrefix(size_t begin,
                                      std::string_view prefix) const {
    if (begin >= count_)
        return count_;
    if (prefix.empty() || begin + 1 == count_ ||
        !FirstKey(begin).starts_with(prefix) ||
        !FirstKey(begin + 1).starts_with(prefix))
        return begin;

    size_t lower = begin + 2, upper = count_;
    while (lower < upper) {
        const auto middle = lower + (upper - lower) / 2;
        if (FirstKey(middle).starts_with(prefix))
            lower = middle + 1;
        else
            upper = middle;
    }
    return lower - 1;
}
}  // namespace avocet::detail
