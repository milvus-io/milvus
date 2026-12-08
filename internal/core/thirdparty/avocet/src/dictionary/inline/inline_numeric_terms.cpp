// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/inline/inline_numeric_terms.h"
#include "posting/term_descriptor_codec.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "base/context.h"
#include <bit>
#include <limits>

namespace avocet::detail {
namespace {
using byte_codec::Append;

using byte_codec::Read;

size_t
Width(NumericKeyType type) {
    switch (type) {
        case NumericKeyType::Bool:
            return 0;
        case NumericKeyType::Int8:
            return 1;
        case NumericKeyType::Int16:
            return 2;
        case NumericKeyType::Int32:
        case NumericKeyType::Float32:
            return 4;
        default:
            return 8;
    }
}

uint32_t
FloatBits(int64_t key) {
    return std::bit_cast<uint32_t>(
        static_cast<float>(OrderedInt64ToFloat64(key)));
}

int64_t
FloatKey(uint32_t bits) {
    return ToOrderKey(std::bit_cast<float>(bits));
}

void
ValidateDomain(uint64_t count,
               uint64_t documents,
               uint64_t postings,
               NumericKeyType type,
               milvus::ErrorCode code) {
    if (documents > (uint64_t{1} << 32) || (!documents && count) ||
        (!count && postings) || (type == NumericKeyType::Bool && count > 2))
        ThrowError(code, "Avocet inline numeric domain is invalid");
}
}  // namespace

uint64_t
MeasureInlineNumericTerms(std::span<const TermDescriptor> terms,
                          uint64_t documents,
                          uint64_t posting_bytes,
                          NumericKeyType type,
                          milvus::OpContext* context) {
    CheckCancelled(context);
    if (!KnownKeyType(type))
        ThrowError(milvus::UnexpectedError,
                   "Avocet inline numeric build type is invalid");
    ValidateDomain(
        terms.size(), documents, posting_bytes, type, milvus::UnexpectedError);

    // At most eight key bytes and 33 descriptor bytes per term, plus the bool mask.
    if (terms.size() > (UINT64_MAX - 1) / 41)
        ThrowError(milvus::InsufficientResource,
                   "Avocet inline numeric size overflows");
    uint64_t size =
        type == NumericKeyType::Bool ? 1 : terms.size() * Width(type);
    for (size_t i = 0; i < terms.size(); ++i) {
        CheckCancelled(context);
        const auto& term = terms[i];
        if (!KeyInDomain(term.key, type) ||
            (i && terms[i - 1].key >= term.key) ||
            (type == NumericKeyType::Float32 &&
             FloatKey(FloatBits(term.key)) != term.key))
            ThrowError(milvus::UnexpectedError,
                       "Avocet inline numeric keys are invalid or unordered");
        ValidateTerm(term, documents, posting_bytes, milvus::UnexpectedError);
        size += DescriptorBytes(term.document_frequency);
    }
    CheckCancelled(context);
    return size;
}

std::vector<uint8_t>
EncodeInlineNumericTerms(std::span<const TermDescriptor> terms,
                         uint64_t documents,
                         uint64_t posting_bytes,
                         NumericKeyType type,
                         milvus::OpContext* context) {
    const auto size = MeasureInlineNumericTerms(
        terms, documents, posting_bytes, type, context);
    std::vector<uint8_t> bytes;
    if (size > bytes.max_size())
        ThrowError(milvus::InsufficientResource,
                   "Avocet inline numeric payload exceeds buffer capacity");

    bytes.reserve(static_cast<size_t>(size));
    if (type == NumericKeyType::Bool) {
        uint8_t mask = 0;
        for (const auto& term : terms) mask |= uint8_t{1} << term.key;
        bytes.push_back(mask);
    } else {
        for (const auto& term : terms) {
            CheckCancelled(context);
            const uint64_t value = type == NumericKeyType::Float32
                                       ? FloatBits(term.key)
                                       : std::bit_cast<uint64_t>(term.key);
            Append(bytes, value, Width(type));
        }
    }

    for (const auto& term : terms) {
        CheckCancelled(context);
        AppendDescriptor(bytes, term);
    }

    CheckCancelled(context);
    return bytes;
}

InlineNumericTermsView::InlineNumericTermsView(std::span<const uint8_t> bytes,
                                               uint64_t terms,
                                               uint64_t documents,
                                               uint64_t posting_bytes,
                                               NumericKeyType type,
                                               milvus::OpContext* context)
    : bytes_(bytes), terms_(static_cast<size_t>(terms)), type_(type) {
    CheckCancelled(context);
    if (!KnownKeyType(type))
        ThrowError(milvus::Unsupported,
                   "Avocet inline numeric key type is unsupported");
    ValidateDomain(
        terms, documents, posting_bytes, type, milvus::DataFormatBroken);
    if (terms > bytes.size() / 13)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet inline numeric term count exceeds payload");
    if (type == NumericKeyType::Bool) {
        const auto mask = Read(bytes, 0, 1);
        if (mask > 3 || std::popcount(mask) != terms)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet inline boolean presence mask is invalid");
    }

    size_t descriptor = KeyBytes();
    if (descriptor > bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet inline numeric key column is truncated");

    int64_t previous = 0;
    for (size_t i = 0; i < terms_; ++i) {
        CheckCancelled(context);
        if (type == NumericKeyType::Float32) {
            const auto bits = static_cast<uint32_t>(Read(bytes, i * 4, 4));
            const auto magnitude = bits & 0x7fffffff;

            // Reject signaling NaNs before conversion can raise a floating-point exception.
            if (bits == 0x80000000 ||
                (magnitude > 0x7f800000 && !(bits & 0x00400000)))
                ThrowError(milvus::DataFormatBroken,
                           "Avocet inline float32 key is not canonical");
        }

        const auto key = Key(i);
        if (!KeyInDomain(key, type) || (i && key <= previous) ||
            (type == NumericKeyType::Float32 &&
             FloatBits(key) != Read(bytes, i * 4, 4)))
            ThrowError(milvus::DataFormatBroken,
                       "Avocet inline numeric keys are invalid or unordered");
        ValidateTerm(ParseDescriptor(bytes, descriptor, key),
                     documents,
                     posting_bytes,
                     milvus::DataFormatBroken);
        previous = key;
    }

    if (descriptor != bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet inline numeric payload has trailing bytes");
    CheckCancelled(context);
}

size_t
InlineNumericTermsView::KeyBytes() const {
    return type_ == NumericKeyType::Bool ? 1 : terms_ * Width(type_);
}

int64_t
InlineNumericTermsView::Key(size_t index) const {
    if (type_ == NumericKeyType::Bool)
        return bytes_[0] == 2 ? 1 : static_cast<int64_t>(index);
    const auto width = Width(type_);
    auto value = Read(bytes_, index * width, width);
    if (type_ == NumericKeyType::Float32)
        return FloatKey(static_cast<uint32_t>(value));
    if (width < 8 && (value & (uint64_t{1} << (width * 8 - 1))))
        value |= UINT64_MAX << (width * 8);
    return std::bit_cast<int64_t>(value);
}

std::optional<TermDescriptor>
InlineNumericTermsView::Find(int64_t key) const {
    size_t first = 0, last = terms_;
    if (type_ == NumericKeyType::Bool) {
        if (key < 0 || key > 1 || !(bytes_[0] & (uint8_t{1} << key)))
            return std::nullopt;
        first = key == 1 && (bytes_[0] & 1) ? 1 : 0;
    } else {
        while (first < last) {
            const auto middle = first + (last - first) / 2;
            if (Key(middle) < key)
                first = middle + 1;
            else
                last = middle;
        }
        if (first == terms_ || Key(first) != key)
            return std::nullopt;
    }

    size_t descriptor = KeyBytes();
    for (size_t i = 0; i < first; ++i)
        (void)ParseDescriptor(bytes_, descriptor, int64_t{0});
    return ParseDescriptor(bytes_, descriptor, key);
}

InlineNumericTermsView::Cursor::Cursor(const InlineNumericTermsView* view)
    : view_(view), descriptor_(view->KeyBytes()) {
}

std::optional<TermDescriptor>
InlineNumericTermsView::Cursor::Next() {
    if (next_ == view_->terms_)
        return std::nullopt;
    return ParseDescriptor(view_->bytes_, descriptor_, view_->Key(next_++));
}
}  // namespace avocet::detail
