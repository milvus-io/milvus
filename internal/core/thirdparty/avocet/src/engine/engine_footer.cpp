// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "base/byte_codec.h"
#include "base/error.h"
#include "engine/engine_footer.h"
#include <algorithm>

namespace avocet::detail {
namespace {

using byte_codec::Read;
constexpr std::array<uint8_t, 8> kMagic{'A', 'V', 'O', 'C', 'E', 'T', 'F', 'T'};

uint8_t
KeyTag(EngineKeyType key, milvus::ErrorCode code) {
    return std::visit(
        [&](auto type) {
            bool known;
            if constexpr (std::same_as<decltype(type), NumericKeyType>)
                known = KnownKeyType(type);
            else
                known = type == ByteKeyType::Bytes || type == ByteKeyType::Utf8;
            if (!known)
                ThrowError(code, "Avocet footer key type is unsupported");
            return static_cast<uint8_t>(type);
        },
        key);
}

uint8_t
Validate(const EngineFooter& footer, milvus::ErrorCode code) {
    const auto key = KeyTag(footer.key_type, code);
    if ((footer.read_policy != ReadPolicy::Pinned &&
         footer.read_policy != ReadPolicy::OnDemand) ||
        footer.format < DictionaryFormat::BoolSlots ||
        footer.format > DictionaryFormat::BlockTree)
        ThrowError(
            code,
            "Avocet footer loading mode or dictionary format is unsupported");

    if ((key == static_cast<uint8_t>(NumericKeyType::Bool)) !=
            (footer.format == DictionaryFormat::BoolSlots) ||
        (footer.format == DictionaryFormat::BlockTree &&
         footer.read_policy != ReadPolicy::Pinned) ||
        (footer.format == DictionaryFormat::SortedBlocks &&
         footer.read_policy != ReadPolicy::OnDemand) ||
        (footer.format == DictionaryFormat::SortedBlocks) !=
            (footer.dictionary_index_bytes != 0) ||
        (footer.position_bytes &&
         key != static_cast<uint8_t>(ByteKeyType::Utf8)))
        ThrowError(code,
                   "Avocet footer capability, key, mode and dictionary format "
                   "disagree");

    if (footer.document_count > (uint64_t{1} << 32) ||
        (!footer.document_count && footer.term_count) ||
        footer.term_count > footer.dictionary_bytes ||
        (footer.format == DictionaryFormat::BoolSlots &&
         footer.term_count > 2) ||
        (!footer.term_count &&
         (footer.posting_bytes || footer.position_bytes.value_or(0))))
        ThrowError(code,
                   "Avocet footer counts or component lengths are invalid");
    return key;
}

void
Put(std::span<uint8_t> bytes, size_t offset, uint64_t value, unsigned width) {
    for (unsigned i = 0; i < width; ++i)
        bytes[offset + i] = static_cast<uint8_t>(value >> (8 * i));
}
}  // namespace

std::array<uint8_t, kEngineFooterBytes>
EncodeEngineFooter(const EngineFooter& footer) {
    const auto key = Validate(footer, milvus::UnexpectedError);

    std::array<uint8_t, kEngineFooterBytes> bytes{};
    std::copy(kMagic.begin(), kMagic.end(), bytes.begin());
    Put(bytes, 8, 1, 4);  // Footer version.
    bytes[12] = key;
    bytes[13] = footer.read_policy == ReadPolicy::Pinned ? 1 : 2;
    bytes[14] = static_cast<uint8_t>(footer.format);
    bytes[15] = footer.position_bytes.has_value();
    Put(bytes, 16, 1, 4);  // Key comparison version.
    Put(bytes, 20, 1, 4);  // Dictionary encoding version within its format.
    Put(bytes, 24, footer.document_count, 8);
    Put(bytes, 32, footer.term_count, 8);
    Put(bytes, 40, footer.dictionary_bytes, 8);
    Put(bytes, 48, footer.dictionary_index_bytes, 8);
    Put(bytes, 56, footer.posting_bytes, 8);
    Put(bytes, 64, footer.position_bytes.value_or(0), 8);

    return bytes;
}

EngineFooter
DecodeEngineFooter(std::span<const uint8_t> bytes) {
    if (bytes.size() != kEngineFooterBytes ||
        !std::equal(kMagic.begin(), kMagic.end(), bytes.begin()))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet engine footer size or magic is invalid");
    if (Read(bytes, 8, 4) != 1 || Read(bytes, 16, 4) != 1 ||
        Read(bytes, 20, 4) != 1 || bytes[12] < 1 || bytes[12] > 9 ||
        bytes[13] < 1 || bytes[13] > 2 || bytes[14] < 1 || bytes[14] > 4 ||
        (bytes[15] & ~uint8_t{1}))
        ThrowError(milvus::Unsupported,
                   "Avocet footer version, key, mode, format or capability is "
                   "unsupported");

    const EngineKeyType key =
        bytes[12] <= 7 ? EngineKeyType{static_cast<NumericKeyType>(bytes[12])}
                       : EngineKeyType{static_cast<ByteKeyType>(bytes[12])};
    const auto positions = Read(bytes, 64, 8);
    if (!bytes[15] && positions)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet footer has position bytes without the capability");

    EngineFooter footer{
        key,
        bytes[13] == 1 ? ReadPolicy::Pinned : ReadPolicy::OnDemand,
        static_cast<DictionaryFormat>(bytes[14]),
        Read(bytes, 24, 8),
        Read(bytes, 32, 8),
        Read(bytes, 40, 8),
        Read(bytes, 48, 8),
        Read(bytes, 56, 8),
        bytes[15] ? std::optional(positions) : std::nullopt};
    Validate(footer, milvus::DataFormatBroken);
    return footer;
}
}  // namespace avocet::detail
