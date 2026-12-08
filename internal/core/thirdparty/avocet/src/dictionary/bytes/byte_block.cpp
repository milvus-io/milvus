// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/bytes/byte_block.h"
#include "posting/term_descriptor_codec.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "posting/byte_term_descriptor.h"
#include "base/utf8.h"
#include "base/context.h"

#include <algorithm>
#include <array>
#include <limits>

namespace avocet::detail {
namespace {
using byte_codec::Append;

using byte_codec::Read;
constexpr size_t kMaxTerms = 512;
constexpr uint16_t kCompactDescriptors = UINT16_MAX;
static_assert(kMaxTerms * 49 <= UINT16_MAX);

std::span<const uint8_t>
CompactRows(std::span<const uint8_t> descriptors,
            size_t count,
            bool positioned) {
    const auto tail = positioned ? count * 16 : 0;
    if (descriptors.size() < 2 + tail)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet compact byte descriptors are truncated");
    return descriptors.subspan(2, descriptors.size() - 2 - tail);
}

std::span<const uint8_t>
KeyColumn(std::span<const uint8_t> bytes) {
    const auto size = PrefixByteKeysEncodedSize(bytes);
    if (size > bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet byte block has a truncated key column");
    return bytes.first(static_cast<size_t>(size));
}

ByteTermDescriptor
DescriptorAt(const PrefixByteKeyBlockView& keys,
             std::span<const uint8_t> descriptors,
             size_t ordinal,
             bool with_positions,
             std::string_view key,
             const std::optional<PostingDescriptorView>& compact) {
    if (compact) {
        ByteTermDescriptor term{compact->At(ordinal, key), std::nullopt};
        if (with_positions) {
            const auto offset =
                descriptors.size() - 16 * keys.KeyCount() + 16 * ordinal;
            term.positions = Region{Read(descriptors, offset, 8),
                                    Read(descriptors, offset + 8, 8)};
        }
        return term;
    }

    size_t cursor = Read(descriptors, ordinal * 2, 2);
    return ParseByteDescriptor(descriptors.subspan(2 * (keys.KeyCount() + 1)),
                               cursor,
                               key,
                               with_positions);
}

// Reconstruct only the current key; raw columns keep borrowing their own bytes.
std::string_view
KeyAt(const PrefixByteKeyBlockView& keys,
      size_t ordinal,
      std::pmr::string& scratch) {
    const auto suffix = keys.SuffixAt(ordinal);
    if (keys.Prefix().empty())
        return suffix;

    scratch.reserve(keys.Prefix().size() + suffix.size());
    scratch.assign(keys.Prefix());
    scratch.append(suffix);
    return scratch;
}
}  // namespace

std::vector<uint8_t>
EncodeByteBlock(std::span<const ByteTermDescriptor> terms,
                uint64_t documents,
                uint64_t posting_bytes,
                std::optional<uint64_t> position_bytes,
                bool compact_descriptors,
                bool fixed_width_keys,
                bool narrow_offsets) {
    if (terms.empty() || terms.size() > kMaxTerms)
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte block term count is invalid");

    std::array<std::string_view, kMaxTerms> keys;
    const size_t extra = position_bytes ? 16 : 0;
    size_t descriptor_bytes = 0;
    for (size_t i = 0; i < terms.size(); ++i) {
        ValidateByteTerm(terms[i],
                         documents,
                         posting_bytes,
                         position_bytes,
                         milvus::UnexpectedError);
        descriptor_bytes +=
            DescriptorBytes(terms[i].document_frequency) + extra;
        keys[i] = terms[i].key;
    }

    // shortcut: the key column may relocate once; add append encoding with bounded builds.
    auto bytes = EncodePrefixByteKeys(
        std::span(keys).first(terms.size()), fixed_width_keys, narrow_offsets);
    auto tail_bytes = 2 * (terms.size() + 1) + descriptor_bytes;
    const auto compact =
        compact_descriptors
            ? EncodePostingDescriptors(terms, documents, posting_bytes)
            : std::vector<uint8_t>{};
    const bool use_compact =
        compact_descriptors &&
        2 + compact.size() + extra * terms.size() < tail_bytes;
    if (use_compact)
        tail_bytes = 2 + compact.size() + extra * terms.size();
    if (bytes.size() > std::numeric_limits<size_t>::max() - tail_bytes)
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte block exceeds address space");

    bytes.reserve(bytes.size() + tail_bytes);
    if (use_compact) {
        Append(bytes, kCompactDescriptors, 2);
        bytes.insert(bytes.end(), compact.begin(), compact.end());
        if (position_bytes)
            for (const auto& term : terms) {
                Append(bytes, term.positions->offset, 8);
                Append(bytes, term.positions->length, 8);
            }
        return bytes;
    }

    size_t offset = 0;
    Append(bytes, offset, 2);
    for (const auto& term : terms) {
        offset += DescriptorBytes(term.document_frequency) + extra;
        Append(bytes, offset, 2);
    }

    for (const auto& term : terms) {
        AppendDescriptor(bytes, term);
        if (term.positions) {
            Append(bytes, term.positions->offset, 8);
            Append(bytes, term.positions->length, 8);
        }
    }
    return bytes;
}

ByteBlockView::ByteBlockView(std::span<const uint8_t> bytes,
                             uint64_t documents,
                             uint64_t posting_bytes,
                             std::optional<uint64_t> position_bytes,
                             bool allow_compact,
                             bool allow_fixed_keys,
                             bool allow_narrow_offsets)
    : keys_(KeyColumn(bytes)),
      descriptors_(bytes.subspan(PrefixByteKeysEncodedSize(bytes))),
      with_positions_(position_bytes.has_value()) {
    if (keys_.HasNarrowOffsets() && !allow_narrow_offsets)
        ThrowError(
            milvus::DataFormatBroken,
            "Avocet narrow byte offsets require a newer directory version");
    if (keys_.HasFixedWidthSuffixes() && !allow_fixed_keys)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet fixed byte keys require a newer directory version");

    const auto count = keys_.KeyCount();
    if (Read(descriptors_, 0, 2) == kCompactDescriptors) {
        if (!allow_compact)
            ThrowError(
                milvus::DataFormatBroken,
                "Avocet compact byte block requires a newer directory version");
        compact_.emplace(CompactRows(descriptors_, count, with_positions_),
                         count,
                         documents,
                         posting_bytes);
        if (with_positions_)
            for (size_t i = 0; i < count; ++i)
                ValidateByteTerm(
                    DescriptorAt(keys_, descriptors_, i, true, {}, compact_),
                    documents,
                    posting_bytes,
                    position_bytes,
                    milvus::DataFormatBroken);
        return;
    }

    const auto table_bytes = 2 * (count + 1);
    const size_t extra = with_positions_ ? 16 : 0;
    if (count == 0 ||
        descriptors_.size() < table_bytes + count * (13 + extra) ||
        descriptors_.size() > table_bytes + count * (33 + extra) ||
        Read(descriptors_, 0, 2) != 0)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet byte block descriptor extent is invalid");

    const auto records = descriptors_.subspan(table_bytes);
    size_t cursor = 0;
    for (size_t i = 0; i < count; ++i) {
        ValidateByteTerm(
            ParseByteDescriptor(records, cursor, {}, with_positions_),
            documents,
            posting_bytes,
            position_bytes,
            milvus::DataFormatBroken);
        if (Read(descriptors_, 2 * (i + 1), 2) != cursor)
            ThrowError(
                milvus::DataFormatBroken,
                "Avocet byte block descriptor offsets disagree with records");
    }

    if (cursor != records.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet byte block has trailing descriptor bytes");
}

ByteBlockView::ByteBlockView(std::span<const uint8_t> validated_bytes,
                             bool with_positions)
    : keys_(
          PrefixByteKeyBlockView::BorrowValidated(KeyColumn(validated_bytes))),
      descriptors_(
          validated_bytes.subspan(PrefixByteKeysEncodedSize(validated_bytes))),
      with_positions_(with_positions) {
    if (Read(descriptors_, 0, 2) == kCompactDescriptors)
        compact_ = PostingDescriptorView(
            CompactRows(descriptors_, keys_.KeyCount(), with_positions_),
            keys_.KeyCount());
}

void
ByteBlockView::ValidateUtf8(milvus::OpContext* context,
                            std::pmr::string& scratch) const {
    const auto prefix = keys_.Prefix();
    size_t complete = prefix.size();

    // The byte prefix may split a scalar; leave its last (at most four) bytes with each suffix.
    if (complete && static_cast<uint8_t>(prefix.back()) >= 0x80) {
        --complete;
        while (complete && prefix.size() - complete < 4 &&
               (static_cast<uint8_t>(prefix[complete]) & 0xc0) == 0x80)
            --complete;
    }
    avocet::detail::ValidateUtf8(
        prefix.substr(0, complete), milvus::DataFormatBroken, context);

    const auto tail = prefix.substr(complete);
    for (size_t i = 0; i < keys_.KeyCount(); ++i) {
        CheckCancelled(context);
        auto remaining = keys_.SuffixAt(i);
        if (!tail.empty()) {
            scratch.reserve(tail.size() + remaining.size());
            scratch.assign(tail);
            scratch.append(remaining);
            remaining = scratch;
        }
        avocet::detail::ValidateUtf8(
            remaining, milvus::DataFormatBroken, context);
    }
}

size_t
ByteBlockView::TermCount() const noexcept {
    return keys_.KeyCount();
}

int
ByteBlockView::CompareFirstKey(std::string_view key) const {
    return keys_.CompareKeyAt(0, key);
}

int
ByteBlockView::CompareLastKey(std::string_view key) const {
    return keys_.CompareKeyAt(keys_.KeyCount() - 1, key);
}

std::optional<ByteTermDescriptor>
ByteBlockView::Find(std::string_view key) const {
    if (const auto ordinal = keys_.Find(key))
        return DescriptorAt(
            keys_, descriptors_, *ordinal, with_positions_, key, compact_);
    return std::nullopt;
}

ByteBlockView::RangeCursor
ByteBlockView::Select(const avocet::Range<std::string_view>& range) const {
    size_t first = 0, last = keys_.KeyCount();
    if (range.lower)
        first = range.lower->inclusive ? keys_.LowerBound(range.lower->value)
                                       : keys_.UpperBound(range.lower->value);
    if (range.upper)
        last = range.upper->inclusive ? keys_.UpperBound(range.upper->value)
                                      : keys_.LowerBound(range.upper->value);

    return {keys_,
            descriptors_,
            std::min(first, last),
            last,
            with_positions_,
            compact_};
}

std::optional<ByteTermDescriptor>
ByteBlockView::RangeCursor::Next(std::pmr::string& scratch,
                                 const KeyFilter& predicate,
                                 milvus::OpContext* context) {
    rejected_prefix_ = {};
    CheckCancelled(context);
    while (next_ != end_) {
        const auto ordinal = next_++;
        const auto key = KeyAt(keys_, ordinal, scratch);
        const auto result = predicate ? predicate(key) : KeyFilterResult{true};
        CheckCancelled(context);
        if (result.matched)
            return DescriptorAt(
                keys_, descriptors_, ordinal, with_positions_, key, compact_);

        if (result.rejected_prefix_bytes) {
            const auto prefix = key.substr(0, result.rejected_prefix_bytes);
            next_ = std::min(end_, keys_.UpperBoundPrefix(prefix, next_));
            if (next_ == end_)
                rejected_prefix_ = prefix;
        }
    }
    return std::nullopt;
}

std::optional<ByteTermDescriptor>
ByteBlockView::RangeCursor::NextPosting() {
    if (next_ == end_)
        return std::nullopt;
    return DescriptorAt(
        keys_, descriptors_, next_++, with_positions_, {}, compact_);
}
}  // namespace avocet::detail
