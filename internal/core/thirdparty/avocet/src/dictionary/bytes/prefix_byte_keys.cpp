// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <folly/lang/Bits.h>
#include "dictionary/bytes/prefix_byte_keys.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include <algorithm>
#include <array>

namespace avocet::detail {
namespace {

using byte_codec::Read;
constexpr size_t kPrefixHeaderBytes = 8;

// Inputs must already be validated; zero means a prefix would not save space.
size_t
SharedPrefix(std::span<const std::string_view> keys,
             uint32_t payload,
             bool narrow_offsets,
             bool fixed_width) {
    size_t prefix = 0;
    if (keys.size() > 1) {
        const auto first = keys.front(), last = keys.back();
        const auto limit = std::min(first.size(), last.size());
        while (prefix < limit && first[prefix] == last[prefix]) ++prefix;
    }
    if (prefix == 0)
        return 0;

    const bool variable =
        !fixed_width || std::any_of(keys.begin(), keys.end(), [&](auto key) {
            return key.size() != keys.front().size();
        });

    // A shared prefix may also shrink the offset table from 32 to 16 bits.
    const auto offset_savings =
        narrow_offsets && variable && payload > UINT16_MAX &&
                payload - uint64_t{keys.size()} * prefix <= UINT16_MAX
            ? 2 * (keys.size() + 1)
            : 0;
    if (uint64_t{keys.size() - 1} * prefix + offset_savings <=
        kPrefixHeaderBytes)
        return 0;
    return prefix;
}

// The caller supplies a nonempty validated interval and a monotone predicate.
template <typename Predicate>
size_t
PrefixBound(size_t begin, size_t end, const Predicate& within) {
    if (!within(begin))
        return begin;
    ++begin;
    while (begin < end) {
        const auto middle = begin + (end - begin) / 2;
        if (within(middle))
            begin = middle + 1;
        else
            end = middle;
    }
    return begin;
}

// Prefix fits Word; the validated fixed stride covers the entire word.
template <typename Word>
size_t
FixedPrefixBound(const uint8_t* data,
                 size_t stride,
                 size_t begin,
                 size_t end,
                 std::string_view prefix) {
    Word needle = 0;
    for (unsigned char byte : prefix) needle = (needle << 8) | byte;
    const auto shift = 8 * (sizeof(Word) - prefix.size());
    return PrefixBound(begin, end, [&](size_t ordinal) {
        return (folly::Endian::big(
                    folly::loadUnaligned<Word>(data + ordinal * stride)) >>
                shift) <= needle;
    });
}

// Prefix fits Word; validated offsets still permit keys shorter than that word.
template <typename Word, typename Offset = uint32_t>
size_t
VariablePrefixBound(const uint8_t* offsets,
                    const uint8_t* payload,
                    size_t begin,
                    size_t end,
                    std::string_view prefix) {
    Word needle = 0;
    for (unsigned char byte : prefix) needle = (needle << 8) | byte;
    const auto shift = 8 * (sizeof(Word) - prefix.size());
    return PrefixBound(begin, end, [&](size_t ordinal) {
        const auto first = folly::Endian::little(
            folly::loadUnaligned<Offset>(offsets + sizeof(Offset) * ordinal));
        const auto last = folly::Endian::little(folly::loadUnaligned<Offset>(
            offsets + sizeof(Offset) * (ordinal + 1)));
        const auto length = last - first;
        if (length >= sizeof(Word))
            return (folly::Endian::big(
                        folly::loadUnaligned<Word>(payload + first)) >>
                    shift) <= needle;
        return std::string_view(reinterpret_cast<const char*>(payload + first),
                                std::min<size_t>(length, prefix.size()))
                   .compare(prefix) <= 0;
    });
}
}  // namespace

uint64_t
PrefixByteKeysBuildSize(std::span<const std::string_view> keys,
                        bool fixed_width,
                        bool narrow_offsets) {
    const auto payload = ByteKeysPayloadSize(keys);
    const auto prefix =
        SharedPrefix(keys, payload, narrow_offsets, fixed_width);
    const auto stride = keys.empty() ? size_t{0} : keys.front().size();
    const bool fixed =
        fixed_width &&
        std::all_of(keys.begin(), keys.end(), [stride](auto key) {
            return key.size() == stride;
        });
    const auto width =
        narrow_offsets && payload - uint64_t{keys.size()} * prefix <= UINT16_MAX
            ? 2
            : 4;

    const uint64_t raw_size =
        uint64_t{8} + payload + (fixed ? 0 : width * (keys.size() + 1));
    return prefix == 0
               ? raw_size
               : raw_size - (keys.size() - 1) * prefix + kPrefixHeaderBytes;
}

std::vector<uint8_t>
EncodePrefixByteKeys(std::span<const std::string_view> keys,
                     bool fixed_width,
                     bool narrow_offsets) {
    // Reject impossible extents before inspecting long prefix bytes.
    const auto payload = ByteKeysPayloadSize(keys);
    const auto prefix =
        SharedPrefix(keys, payload, narrow_offsets, fixed_width);
    if (prefix == 0)
        return EncodeByteKeys(keys, fixed_width, narrow_offsets);

    std::array<std::string_view, 512> suffixes;
    for (size_t i = 0; i < keys.size(); ++i)
        suffixes[i] = keys[i].substr(prefix);
    auto bytes = EncodeByteKeys(
        std::span(suffixes).first(keys.size()), fixed_width, narrow_offsets);

    const auto header = kPrefixHeaderBytes + prefix;
    if (header > bytes.max_size() - bytes.size())
        ThrowError(milvus::UnexpectedError,
                   "Avocet prefix column exceeds address space");

    bytes.insert(bytes.begin(), header, uint8_t{0});
    bytes[0] = 2;
    for (unsigned i = 0; i < 4; ++i)
        bytes[4 + i] = static_cast<uint8_t>(prefix >> (8 * i));
    std::copy_n(
        keys.front().begin(), prefix, bytes.begin() + kPrefixHeaderBytes);
    return bytes;
}

PrefixByteKeyBlockView::Parts
PrefixByteKeyBlockView::Parse(std::span<const uint8_t> bytes) {
    if (bytes.empty())
        ThrowError(milvus::DataFormatBroken, "Avocet prefix column is empty");
    if (bytes[0] == 1 || bytes[0] == 3 || bytes[0] == 4)
        return {{}, bytes};
    if (bytes[0] != 2)
        ThrowError(milvus::Unsupported,
                   "Avocet prefix column version is unsupported");
    if (bytes.size() < kPrefixHeaderBytes)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet prefix header is truncated");
    if (Read(bytes, 1, 3) != 0)
        ThrowError(milvus::Unsupported,
                   "Avocet prefix column flags are unsupported");

    const auto prefix = Read(bytes, 4, 4);
    if (prefix == 0 || prefix > bytes.size() - kPrefixHeaderBytes)
        ThrowError(milvus::DataFormatBroken, "Avocet prefix extent is invalid");
    return {{reinterpret_cast<const char*>(bytes.data() + kPrefixHeaderBytes),
             static_cast<size_t>(prefix)},
            bytes.subspan(kPrefixHeaderBytes + prefix)};
}

uint64_t
PrefixByteKeysEncodedSize(std::span<const uint8_t> bytes) {
    const auto parts = PrefixByteKeyBlockView::Parse(bytes);
    return uint64_t{bytes.size() - parts.suffixes.size()} +
           ByteKeysEncodedSize(parts.suffixes);
}

PrefixByteKeyBlockView::PrefixByteKeyBlockView(std::span<const uint8_t> bytes)
    : PrefixByteKeyBlockView(Parse(bytes)) {
}

PrefixByteKeyBlockView::PrefixByteKeyBlockView(Parts parts)
    : prefix_(parts.prefix), suffixes_(parts.suffixes) {
    if (!prefix_.empty() &&
        (KeyCount() < 2 ||
         uint64_t{prefix_.size()} * KeyCount() +
                 Read(parts.suffixes, 4, 4) *
                     (HasFixedWidthSuffixes() ? KeyCount() : 1) >
             UINT32_MAX))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet prefix key domain is invalid");
}

PrefixByteKeyBlockView
PrefixByteKeyBlockView::BorrowValidated(std::span<const uint8_t> bytes) {
    const auto parts = Parse(bytes);
    return {parts,
            size_t{parts.suffixes[2]} | (size_t{parts.suffixes[3]} << 8)};
}

int
PrefixByteKeyBlockView::CompareKeyAt(size_t ordinal,
                                     std::string_view key) const {
    const auto suffix = SuffixAt(ordinal);
    const auto order = prefix_.compare(key.substr(0, prefix_.size()));
    return order != 0 ? order : suffix.compare(key.substr(prefix_.size()));
}

size_t
PrefixByteKeyBlockView::LowerBound(std::string_view key) const {
    const auto order = prefix_.compare(key.substr(0, prefix_.size()));
    if (order != 0)
        return order < 0 ? KeyCount() : 0;
    return suffixes_.LowerBound(key.substr(prefix_.size()));
}

size_t
PrefixByteKeyBlockView::UpperBound(std::string_view key) const {
    const auto order = prefix_.compare(key.substr(0, prefix_.size()));
    if (order != 0)
        return order < 0 ? KeyCount() : 0;
    return suffixes_.UpperBound(key.substr(prefix_.size()));
}

size_t
PrefixByteKeyBlockView::UpperBoundPrefix(std::string_view prefix,
                                         size_t begin) const {
    size_t end = KeyCount();
    if (begin >= end)
        return end;

    const auto common = std::min(prefix_.size(), prefix.size());
    const auto order =
        prefix_.substr(0, common).compare(prefix.substr(0, common));
    if (order != 0)
        return order < 0 ? end : begin;
    if (prefix.size() <= prefix_.size())
        return KeyCount();

    const auto suffix = prefix.substr(prefix_.size());
    const bool fixed = HasFixedWidthSuffixes();
    const auto stride = fixed ? Read(suffixes_.bytes_, 4, 4) : 0;
    const auto* body = suffixes_.bytes_.data() + 8;
    if (fixed && suffix.size() <= 8) {
        // Read complete words only inside a validated suffix; short queries need no padding.
        if (suffix.size() <= 4 && stride >= 4)
            return FixedPrefixBound<uint32_t>(body, stride, begin, end, suffix);
        if (stride >= 8)
            return FixedPrefixBound<uint64_t>(body, stride, begin, end, suffix);
    }

    const bool narrow = HasNarrowOffsets();
    const auto* payload = fixed ? body : body + (narrow ? 2 : 4) * (end + 1);
    if (!fixed && suffix.size() <= 8) {
        if (narrow) {
            if (suffix.size() <= 4)
                return VariablePrefixBound<uint32_t, uint16_t>(
                    body, payload, begin, end, suffix);
            return VariablePrefixBound<uint64_t, uint16_t>(
                body, payload, begin, end, suffix);
        }
        if (suffix.size() <= 4)
            return VariablePrefixBound<uint32_t>(
                body, payload, begin, end, suffix);
        return VariablePrefixBound<uint64_t>(body, payload, begin, end, suffix);
    }

    const auto within = [&](size_t ordinal) {
        if (fixed)
            return std::string_view(reinterpret_cast<const char*>(
                                        payload + ordinal * stride),
                                    std::min<size_t>(stride, suffix.size()))
                       .compare(suffix) <= 0;

        // Offsets and payload were validated together before this bounded search.
        const auto first =
            narrow ? folly::Endian::little(
                         folly::loadUnaligned<uint16_t>(body + 2 * ordinal))
                   : folly::Endian::little(
                         folly::loadUnaligned<uint32_t>(body + 4 * ordinal));
        const auto last =
            narrow
                ? folly::Endian::little(
                      folly::loadUnaligned<uint16_t>(body + 2 * (ordinal + 1)))
                : folly::Endian::little(
                      folly::loadUnaligned<uint32_t>(body + 4 * (ordinal + 1)));
        return std::string_view(reinterpret_cast<const char*>(payload + first),
                                std::min<size_t>(last - first, suffix.size()))
                   .compare(suffix) <= 0;
    };
    return PrefixBound(begin, end, within);
}

std::optional<size_t>
PrefixByteKeyBlockView::Find(std::string_view key) const {
    if (!key.starts_with(prefix_))
        return std::nullopt;
    return suffixes_.Find(key.substr(prefix_.size()));
}
}  // namespace avocet::detail
