// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "avocet/extension/index_header.h"

#include <algorithm>
#include <array>
#include "base/byte_codec.h"
#include "base/error.h"
#include "folly/hash/Checksum.h"

namespace avocet::extension {
namespace {
constexpr std::array<uint8_t, 8> kMagic{'A', 'V', 'O', 'C', 'E', 'T', 'M', 'D'};
constexpr size_t kFixedBytes = 80;
using detail::byte_codec::Append;
using detail::byte_codec::Read;

// Shared semantic checks use the caller's error category without rewriting I/O.
void
Validate(const IndexHeader& header, milvus::ErrorCode code) {
    const auto& info = header.index;
    const auto valid_format = [](const ComponentFormat& format) {
        return !format.id.empty() && format.id.size() <= 255 &&
               format.version != 0;
    };
    if (info.envelope_version != 1 ||
        (info.read_policy != ReadPolicy::Pinned &&
         info.read_policy != ReadPolicy::OnDemand) ||
        info.document_count > (uint64_t{1} << 32) ||
        !valid_format(info.dictionary_format) ||
        !valid_format(info.posting_format) ||
        info.position_format.has_value() != header.position_bytes.has_value() ||
        (info.position_format && !valid_format(*info.position_format)))
        detail::ThrowError(code, "Avocet index envelope fields are invalid");
    const auto size =
        kFixedBytes + 4 + info.dictionary_format.id.size() +
        info.posting_format.id.size() +
        (info.position_format ? info.position_format->id.size() : 0);
    if (header.backend_metadata_bytes > UINT64_MAX - size)
        detail::ThrowError(code, "Avocet index directory extent overflows");
}
}  // namespace

bool
IsIndexHeader(std::span<const uint8_t> prefix) noexcept {
    return prefix.size() >= kMagic.size() &&
           std::equal(kMagic.begin(), kMagic.end(), prefix.begin());
}

size_t
IndexHeaderSize(std::span<const uint8_t> prefix) {
    if (prefix.size() < kIndexHeaderPrefixBytes || !IsIndexHeader(prefix))
        detail::ThrowError(milvus::DataFormatBroken,
                           "Avocet index envelope prefix is invalid");
    if (Read(prefix, 8, 4) != 1)
        detail::ThrowError(milvus::Unsupported,
                           "Avocet index envelope version is unsupported");
    const auto size = Read(prefix, 12, 4);
    if (size < kFixedBytes + 4 + 2 || size > kMaxIndexHeaderBytes)
        detail::ThrowError(milvus::DataFormatBroken,
                           "Avocet index envelope size is invalid");
    return size;
}

std::vector<uint8_t>
EncodeIndexHeader(const IndexHeader& header) {
    Validate(header, milvus::UnexpectedError);
    const auto& info = header.index;
    const auto position_length =
        info.position_format ? info.position_format->id.size() : 0;
    const auto size = kFixedBytes + 4 + info.dictionary_format.id.size() +
                      info.posting_format.id.size() + position_length;
    std::vector<uint8_t> bytes;
    bytes.reserve(size);
    bytes.insert(bytes.end(), kMagic.begin(), kMagic.end());
    Append(bytes, 1, 4);
    Append(bytes, size, 4);
    Append(bytes, info.read_policy == ReadPolicy::Pinned ? 0 : 1, 1);
    Append(bytes, info.position_format.has_value(), 1);
    Append(bytes, 0, 2);
    Append(bytes, info.document_count, 8);
    Append(bytes, header.dictionary_bytes, 8);
    Append(bytes, header.posting_bytes, 8);
    Append(bytes, header.position_bytes.value_or(0), 8);
    Append(bytes, header.backend_metadata_bytes, 8);
    Append(bytes, info.dictionary_format.version, 4);
    Append(bytes, info.posting_format.version, 4);
    Append(bytes, info.position_format ? info.position_format->version : 0, 4);
    Append(bytes, info.dictionary_format.id.size(), 2);
    Append(bytes, info.posting_format.id.size(), 2);
    Append(bytes, position_length, 2);
    Append(bytes, 0, 2);
    for (const auto* format :
         {&info.dictionary_format,
          &info.posting_format,
          info.position_format ? &*info.position_format : nullptr}) {
        if (format)
            bytes.insert(bytes.end(), format->id.begin(), format->id.end());
    }
    Append(bytes, ~folly::crc32c(bytes.data(), bytes.size()), 4);
    return bytes;
}

IndexHeader
DecodeIndexHeader(std::span<const uint8_t> bytes) {
    if (bytes.size() != IndexHeaderSize(bytes) ||
        Read(bytes, bytes.size() - 4, 4) !=
            ~folly::crc32c(bytes.data(), bytes.size() - 4))
        detail::ThrowError(milvus::DataFormatBroken,
                           "Avocet index envelope checksum or size is invalid");
    if (Read(bytes, 16, 1) > 1 || Read(bytes, 17, 1) > 1 ||
        Read(bytes, 18, 2) || Read(bytes, 78, 2))
        detail::ThrowError(milvus::Unsupported,
                           "Avocet index envelope flags are unsupported");
    const auto dictionary_length = Read(bytes, 72, 2);
    const auto posting_length = Read(bytes, 74, 2);
    const auto position_length = Read(bytes, 76, 2);
    if (dictionary_length > 255 || posting_length > 255 ||
        position_length > 255 ||
        kFixedBytes + 4 + dictionary_length + posting_length +
                position_length !=
            bytes.size())
        detail::ThrowError(milvus::DataFormatBroken,
                           "Avocet index envelope ID lengths are invalid");
    const bool positioned = Read(bytes, 17, 1);
    if (!positioned &&
        (position_length || Read(bytes, 68, 4) || Read(bytes, 44, 8)))
        detail::ThrowError(milvus::DataFormatBroken,
                           "Avocet index envelope has undeclared positions");
    const auto format = [&](size_t offset,
                            size_t length,
                            size_t version_offset) {
        return ComponentFormat{
            std::string(reinterpret_cast<const char*>(bytes.data() + offset),
                        length),
            static_cast<uint32_t>(Read(bytes, version_offset, 4))};
    };
    IndexHeader header{
        {Read(bytes, 16, 1) == 0 ? ReadPolicy::Pinned : ReadPolicy::OnDemand,
         Read(bytes, 20, 8),
         format(kFixedBytes, dictionary_length, 60),
         format(kFixedBytes + dictionary_length, posting_length, 64),
         {},
         1},
        Read(bytes, 28, 8),
        Read(bytes, 36, 8),
        {},
        Read(bytes, 52, 8)};
    if (positioned) {
        header.index.position_format =
            format(kFixedBytes + dictionary_length + posting_length,
                   position_length,
                   68);
        header.position_bytes = Read(bytes, 44, 8);
    }
    Validate(header, milvus::DataFormatBroken);
    return header;
}
}  // namespace avocet::extension
