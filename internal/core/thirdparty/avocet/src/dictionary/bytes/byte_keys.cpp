// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/bytes/byte_keys.h"
#include "base/error.h"

#include <algorithm>
#include <limits>
#include "common/EasyAssert.h"

namespace avocet::detail {
namespace {
constexpr size_t kHeaderBytes = 8;
constexpr size_t kMaxKeys = 512;

// Callers validate the header/table extent before reading fixed-width fields.
uint32_t
Read32(std::span<const uint8_t> bytes, size_t offset) {
    uint32_t value = 0;
    for (unsigned i = 0; i < 4; ++i)
        value |= uint32_t{bytes[offset + i]} << (8 * i);
    return value;
}

void
Append32(std::vector<uint8_t>& bytes, uint32_t value) {
    for (unsigned i = 0; i < 4; ++i)
        bytes.push_back(static_cast<uint8_t>(value >> (8 * i)));
}

size_t
PayloadOffset(size_t count, size_t width = 4) {
    return kHeaderBytes + width * (count + 1);
}

uint32_t
ReadOffset(std::span<const uint8_t> bytes, size_t ordinal, size_t width) {
    const auto at = kHeaderBytes + width * ordinal;
    return width == 2 ? uint32_t{bytes[at]} | (uint32_t{bytes[at + 1]} << 8)
                      : Read32(bytes, at);
}
}  // namespace

uint32_t
ByteKeysPayloadSize(std::span<const std::string_view> keys) {
    if (keys.size() > kMaxKeys)
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte-key block has too many keys");

    uint32_t payload = 0;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (keys[i].size() > UINT32_MAX - payload)
            ThrowError(milvus::UnexpectedError,
                       "Avocet byte-key payload exceeds uint32 extent");
        if (i != 0 && keys[i - 1].compare(keys[i]) >= 0)
            ThrowError(milvus::UnexpectedError,
                       "Avocet byte keys must be strictly ordered");
        payload += static_cast<uint32_t>(keys[i].size());
    }
    return payload;
}

std::vector<uint8_t>
EncodeByteKeys(std::span<const std::string_view> keys,
               bool fixed_width,
               bool narrow_offsets) {
    const auto payload = ByteKeysPayloadSize(keys);
    const auto stride = keys.empty() ? size_t{0} : keys.front().size();
    const bool fixed =
        fixed_width &&
        std::all_of(keys.begin(), keys.end(), [stride](auto key) {
            return key.size() == stride;
        });

    // Fixed-width keys omit the offset table; variable-width keys use the narrowest enabled offsets.
    const size_t width = narrow_offsets && payload <= UINT16_MAX ? 2 : 4;
    const uint64_t size =
        uint64_t{fixed ? kHeaderBytes : PayloadOffset(keys.size(), width)} +
        payload;
    if (size > std::numeric_limits<size_t>::max())
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte-key block exceeds address space");

    std::vector<uint8_t> bytes;
    bytes.reserve(static_cast<size_t>(size));
    bytes.push_back(fixed ? 3 : width == 2 ? 4 : 1);  // Column codec version.
    bytes.push_back(0);                               // Reserved flags.
    bytes.push_back(static_cast<uint8_t>(keys.size()));
    bytes.push_back(static_cast<uint8_t>(keys.size() >> 8));
    Append32(bytes, fixed ? static_cast<uint32_t>(stride) : payload);

    if (!fixed) {
        uint32_t end = 0;
        const auto append_offset = [&](uint32_t value) {
            for (size_t i = 0; i < width; ++i)
                bytes.push_back(static_cast<uint8_t>(value >> (8 * i)));
        };
        append_offset(end);
        for (auto key : keys) {
            end += static_cast<uint32_t>(key.size());
            append_offset(end);
        }
    }

    for (auto key : keys)
        if (!key.empty())
            bytes.insert(bytes.end(), key.begin(), key.end());
    return bytes;
}

uint64_t
ByteKeysEncodedSize(std::span<const uint8_t> bytes) {
    if (bytes.size() < kHeaderBytes)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet byte-key header is truncated");
    if ((bytes[0] != 1 && bytes[0] != 3 && bytes[0] != 4) || bytes[1] != 0)
        ThrowError(milvus::Unsupported,
                   "Avocet byte-key version or flags are unsupported");

    const auto count = size_t{bytes[2]} | (size_t{bytes[3]} << 8);
    if (count > kMaxKeys)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet byte-key count is invalid");
    if (bytes[0] == 3) {
        const auto stride = Read32(bytes, 4);
        const auto payload = uint64_t{count} * stride;
        if ((count == 0 && stride != 0) || payload > UINT32_MAX)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet fixed byte-key payload is invalid");
        return kHeaderBytes + payload;
    }

    const auto payload = Read32(bytes, 4);
    if (bytes[0] == 4 && payload > UINT16_MAX)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet narrow byte-key payload exceeds uint16 offsets");
    return uint64_t{PayloadOffset(count, bytes[0] == 4 ? 2 : 4)} + payload;
}

ByteKeyBlockView::ByteKeyBlockView(std::span<const uint8_t> bytes)
    : bytes_(bytes), count_(0) {
    if (ByteKeysEncodedSize(bytes) != bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet byte-key extent is invalid");

    count_ = size_t{bytes[2]} | (size_t{bytes[3]} << 8);
    if (bytes[0] != 3) {
        const auto width = bytes[0] == 4 ? 2 : 4;
        const auto payload = Read32(bytes, 4);
        if (ReadOffset(bytes, 0, width) != 0)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet byte-key first offset is not zero");

        uint32_t previous = 0;
        for (size_t i = 1; i <= count_; ++i) {
            const auto end = ReadOffset(bytes, i, width);
            if (end < previous || end > payload)
                ThrowError(milvus::DataFormatBroken,
                           "Avocet byte-key offsets are invalid");
            previous = end;
        }
        if (previous != payload)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet byte-key offsets do not cover payload");
    }

    for (size_t i = 1; i < count_; ++i)
        if (KeyAt(i - 1).compare(KeyAt(i)) >= 0)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet byte keys are not strictly ordered");
}

size_t
ByteKeyBlockView::KeyCount() const noexcept {
    return count_;
}

std::string_view
ByteKeyBlockView::KeyAt(size_t ordinal) const {
    if (ordinal >= count_)
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte-key ordinal is out of range");

    if (bytes_[0] == 3) {
        const auto stride = Read32(bytes_, 4);
        return {reinterpret_cast<const char*>(bytes_.data() + kHeaderBytes +
                                              ordinal * stride),
                stride};
    }

    const auto width = bytes_[0] == 4 ? 2 : 4;
    const auto begin = ReadOffset(bytes_, ordinal, width);
    const auto end = ReadOffset(bytes_, ordinal + 1, width);
    return {reinterpret_cast<const char*>(bytes_.data() +
                                          PayloadOffset(count_, width) + begin),
            end - begin};
}

size_t
ByteKeyBlockView::LowerBound(std::string_view key) const {
    size_t first = 0, last = count_;
    while (first < last) {
        const auto mid = first + (last - first) / 2;
        if (KeyAt(mid).compare(key) < 0)
            first = mid + 1;
        else
            last = mid;
    }
    return first;
}

size_t
ByteKeyBlockView::UpperBound(std::string_view key) const {
    const auto lower = LowerBound(key);
    return lower + (lower < count_ && KeyAt(lower) == key);
}

std::optional<size_t>
ByteKeyBlockView::Find(std::string_view key) const {
    const auto lower = LowerBound(key);
    if (lower < count_ && KeyAt(lower) == key)
        return lower;
    return std::nullopt;
}
}  // namespace avocet::detail
