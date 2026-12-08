// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "posting/posting_descriptors.h"
#include "posting/term_descriptor_codec.h"
#include "base/byte_codec.h"
#include "base/error.h"

#include <algorithm>
#include <bit>

namespace avocet::detail {
namespace {
using byte_codec::Append;

using byte_codec::Read;
constexpr size_t kColumns = 5;
constexpr size_t kHeaderBytes = kColumns * 9;
constexpr size_t kMaxTerms = 512;
using Values = std::array<uint64_t, kColumns>;

// ValidateTerm must precede this conversion so the unsigned differences cannot wrap.
template <class Key>
Values
Fields(const KeyTermDescriptor<Key>& term) noexcept {
    return {term.document_frequency - 1,
            term.min_docid,
            uint64_t{term.max_docid} - term.min_docid,
            term.posting.offset,
            term.posting.length};
}

uint8_t
Width(uint64_t delta) noexcept {
    return static_cast<uint8_t>((std::bit_width(delta) + 7) / 8);
}

// Check narrowing and additions before constructing the existing descriptor type.
template <class Key>
KeyTermDescriptor<Key>
Descriptor(const Values& values, Key key) {
    if (values[0] > UINT32_MAX || values[1] > UINT32_MAX ||
        values[2] > UINT32_MAX - values[1])
        ThrowError(milvus::DataFormatBroken,
                   "Avocet posting descriptor exceeds the document domain");
    return {key,
            values[0] + 1,
            static_cast<uint32_t>(values[1]),
            static_cast<uint32_t>(values[1] + values[2]),
            {values[3], values[4]}};
}

template <class Term>
std::vector<uint8_t>
Encode(std::span<const Term> terms,
       uint64_t documents,
       uint64_t posting_bytes) {
    if (terms.empty() || terms.size() > kMaxTerms)
        ThrowError(milvus::UnexpectedError,
                   "Avocet posting descriptor count is invalid");

    // Share a base and delta width per column; fixed-size rows remain directly addressable.
    Values bases, maximum{};
    bases.fill(UINT64_MAX);

    for (const auto& term : terms) {
        ValidateTerm(term, documents, posting_bytes, milvus::UnexpectedError);
        const auto values = Fields(term);
        for (size_t column = 0; column < kColumns; ++column) {
            bases[column] = std::min(bases[column], values[column]);
            maximum[column] = std::max(maximum[column], values[column]);
        }
    }

    std::array<uint8_t, kColumns> widths;
    size_t row_bytes = 0;
    for (size_t column = 0; column < kColumns; ++column) {
        widths[column] = Width(maximum[column] - bases[column]);
        row_bytes += widths[column];
    }

    std::vector<uint8_t> bytes;
    bytes.reserve(kHeaderBytes + terms.size() * row_bytes);
    for (size_t column = 0; column < kColumns; ++column) {
        Append(bytes, bases[column], 8);
        Append(bytes, widths[column], 1);
    }

    for (const auto& term : terms) {
        const auto values = Fields(term);
        for (size_t column = 0; column < kColumns; ++column)
            Append(bytes, values[column] - bases[column], widths[column]);
    }

    return bytes;
}
}  // namespace

std::vector<uint8_t>
EncodePostingDescriptors(std::span<const TermDescriptor> terms,
                         uint64_t documents,
                         uint64_t posting_bytes) {
    return Encode(terms, documents, posting_bytes);
}

std::vector<uint8_t>
EncodePostingDescriptors(std::span<const ByteTermDescriptor> terms,
                         uint64_t documents,
                         uint64_t posting_bytes) {
    return Encode(terms, documents, posting_bytes);
}

PostingDescriptorView::PostingDescriptorView(std::span<const uint8_t> bytes,
                                             size_t count)
    : bytes_(bytes), count_(count) {
    if (count == 0 || count > kMaxTerms || bytes.size() < kHeaderBytes)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet posting descriptor header is invalid");

    for (size_t i = 0; i < kColumns; ++i) {
        auto& column = columns_[i];
        column.base = Read(bytes, i * 9, 8);
        column.width = bytes[i * 9 + 8];
        if (column.width > 8)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet posting descriptor width is invalid");
        column.offset = static_cast<uint8_t>(row_bytes_);
        row_bytes_ += column.width;
    }

    if (bytes.size() != kHeaderBytes + count * row_bytes_)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet posting descriptor length disagrees with count");
}

PostingDescriptorView::PostingDescriptorView(std::span<const uint8_t> bytes,
                                             size_t count,
                                             uint64_t documents,
                                             uint64_t posting_bytes)
    : PostingDescriptorView(bytes, count) {
    Values minimum, maximum{};
    minimum.fill(UINT64_MAX);
    for (size_t i = 0; i < count; ++i) {
        const auto values = ValuesAt(i);
        ValidateTerm(Descriptor(values, 0),
                     documents,
                     posting_bytes,
                     milvus::DataFormatBroken);
        for (size_t column = 0; column < kColumns; ++column) {
            const auto delta = values[column] - columns_[column].base;
            minimum[column] = std::min(minimum[column], delta);
            maximum[column] = std::max(maximum[column], delta);
        }
    }

    for (size_t column = 0; column < kColumns; ++column)
        if (minimum[column] != 0 ||
            Width(maximum[column]) != columns_[column].width)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet posting descriptor encoding is not canonical");
}

// The validated fixed row extent makes this independent of preceding descriptors.
std::array<uint64_t, 5>
PostingDescriptorView::ValuesAt(size_t ordinal) const {
    if (ordinal >= count_)
        ThrowError(milvus::UnexpectedError,
                   "Avocet posting descriptor ordinal is outside its block");

    Values values;
    const auto row = kHeaderBytes + ordinal * row_bytes_;

    for (size_t i = 0; i < kColumns; ++i) {
        const auto& column = columns_[i];
        const auto delta = Read(bytes_, row + column.offset, column.width);
        if (delta > UINT64_MAX - column.base)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet posting descriptor delta overflows");
        values[i] = column.base + delta;
    }

    return values;
}

TermDescriptor
PostingDescriptorView::At(size_t ordinal, int64_t key) const {
    return Descriptor(ValuesAt(ordinal), key);
}

KeyTermDescriptor<std::string_view>
PostingDescriptorView::At(size_t ordinal, std::string_view key) const {
    return Descriptor(ValuesAt(ordinal), key);
}
}  // namespace avocet::detail
